"""Real PCSM 1.1.0 tests (pcsm runs in Docker containers, PSMDB 8.0 source/target on 27191/27192).

Dashboard expected at 127.0.0.1:8099 watching a=http://localhost:2299 and b=http://localhost:2300.
"""
import json, subprocess, sys, time, urllib.request, urllib.error
import threading, os

C = "http://127.0.0.1:8099"
OUT = sys.argv[1]
IMG = "percona/percona-clustersync-mongodb:1.1.0"
SRC, TGT = "mongodb://localhost:27191", "mongodb://localhost:27192"
R = []
CAP = {}
MINMEM = [10**9]


# Source/target containers from TEST-PROCEDURE.md Part B; override with env if yours differ.
SRC_CT = os.environ.get("SRC_CT", "pcsm-demo-src")
TGT_CT = os.environ.get("TGT_CT", "pcsm-demo-tgt")
# Optional safety stop: set MIN_MEM_KB (e.g. 4250000) to stop the lab when free RAM falls below it.
MIN_MEM_KB = int(os.environ.get("MIN_MEM_KB", "0"))


def memwatch():
    while MIN_MEM_KB:
        kb = int([l for l in open("/proc/meminfo") if l.startswith("MemAvailable")][0].split()[1])
        MINMEM[0] = min(MINMEM[0], kb)
        if kb < MIN_MEM_KB:
            print("!!! MemAvailable %d kB - stopping my lab containers" % kb, flush=True)
            for c in ("pcsm11-a", "pcsm11-b", SRC_CT, TGT_CT):
                subprocess.run(["docker", "stop", "-t", "2", c], capture_output=True)
            os._exit(3)
        time.sleep(0.5)


threading.Thread(target=memwatch, daemon=True).start()


def cap(name, t="a"):
    CAP[name] = S(t); json.dump(CAP, open(OUT + "/captures-main.json", "w"), indent=1)


def chk(name, cond, info=""):
    R.append(bool(cond)); print(("PASS" if cond else "FAIL"), name, "" if cond else repr(info)[:450], flush=True)


def post(t, action, body=None):
    r = urllib.request.Request("%s/api/t/%s/%s" % (C, t, action), json.dumps(body or {}).encode(), method="POST",
                               headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=120) as x: return json.load(x)
    except urllib.error.HTTPError as e: return json.load(e)


def ov(t="a"):
    return [o for o in json.load(urllib.request.urlopen(C + "/api/overview")) if o["name"] == t][0]


def S(t="a"):
    return ov(t)["status"] or {}


def wait(pred, timeout=180, step=0.5, t="a"):
    p0 = pred; pred = lambda o: p0(dict(o, status=o["status"] or {}))
    t0 = time.time()
    while time.time() - t0 < timeout:
        o = ov(t)
        if pred(o): return o
        time.sleep(step)
    return ov(t)


def mongo(port, js):
    c = SRC_CT if port == 27191 else TGT_CT
    return subprocess.run(["docker", "exec", c, "mongosh", "--quiet", "--port", str(port), "--eval", js],
                          capture_output=True, text=True).stdout.strip()


def pcsm(name, port, *extra):
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--name", name, "--label", "purpose=pcsm-dashboard-1.1-test", "--network", "host",
                    "-e", "PCSM_RECOVERY_CHECKPOINT_INTERVAL=1s", IMG, "pcsm", "--source", SRC, "--target", TGT,
                    "--port", str(port), "--ha-lease-ttl", "10s", *extra], capture_output=True, check=True)


def kill(name):
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def reset():
    kill("pcsm11-a"); kill("pcsm11-b"); time.sleep(1)
    mongo(27192, 'for(const d of db.adminCommand({listDatabases:1}).databases.map(x=>x.name))if(!["admin","local","config"].includes(d))db.getSiblingDB(d).dropDatabase()')
    r = subprocess.run(["docker", "run", "--rm", "--network", "host", "--entrypoint", "pcsm", IMG, "reset", "--target", TGT], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr[-300:]


BTN = "JSON.stringify(Object.fromEntries(['bStart','bPause','bResume','bResumeF','bFin'].map(i=>[i,!document.getElementById(i).disabled])))"


def ui(b, tab="a", wait_s=2.5):
    b.goto(C, wait_s)
    b.js("document.querySelector('.tab[data-n=\"%s\"]').click()" % tab); time.sleep(0.8)
    return json.loads(b.js(BTN)), b.js("document.getElementById('view').innerText")


COUNTS = 'for(const d of ["app","sales","tmp"]){const x=db.getSiblingDB(d);print(d+"="+x.getCollectionNames().filter(c=>!["churn"].includes(c)).sort().map(c=>c+":"+x[c].countDocuments()).join(","))}'
SLOW = {"cloneNumParallelCollections": 1, "cloneNumReadWorkers": 1, "cloneNumInsertWorkers": 1}

def clone_started(o): return (o["status"].get("initialSync") or {}).get("clonedSizeBytes", 0) > 0
def synced(o): return o["status"].get("state") == "running" and (o["status"].get("initialSync") or {}).get("completed")

# T1 idle + bad option
reset(); pcsm("pcsm11-a", 2299); o = wait(lambda o: o["reachable"], 30)
chk("T1 idle + metrics", S().get("state") == "idle" and "events_applied_total" in o["metrics"], o); cap("idle")
r = post("a", "start", {"targetWriteConcern": "w2"})
chk("T1 invalid targetWriteConcern rejected by PCSM", r.get("ok") is False and "write concern" in r.get("error", ""), r)

# T2 clone in progress; finalize refused; pauseOnInitialSync
r = post("a", "start", dict(SLOW, excludeNamespaces=["tmp.*"], pauseOnInitialSync=True, targetWriteConcern="majority"))
chk("T2 start with 1.1 options", r.get("ok"), r)
wait(clone_started, 60, 0.05); cloning = not (S().get("initialSync") or {}).get("cloneCompleted"); cap("cloning")
r = post("a", "finalize"); print("    finalize during clone:", r, flush=True)
chk("T2 caught mid-clone", cloning, S())
chk("T2 finalize during clone refused", r.get("ok") is False, r)
time.sleep(2)
h = json.load(urllib.request.urlopen(C + "/api/t/a/history"))
chk("T2 clone throughput recorded (for ETA)", any((x.get("cloneRate") or 0) > 0 for x in h))
mongo(27191, 'for(let i=0;i<1000;i++)db.getSiblingDB("sales").live.insertOne({i})')
wait(lambda o: o["status"].get("state") != "running", 300)
s_ = S(); cap("paused_after_pois"); print("    after pauseOnInitialSync:", s_.get("state"), s_.get("initialSync"), flush=True)
chk("T2 pauseOnInitialSync -> paused", s_.get("state") == "paused", s_)

# T3 resume, live writes, pause/pausing, finalize from running
chk("T3 resume", post("a", "resume", {}).get("ok"))
mongo(27191, 'for(let i=0;i<1000;i++)db.getSiblingDB("app").live.insertOne({i})')
wait(lambda o: synced(o) and o["status"].get("eventsApplied", 0) >= 2000, 120); cap("running_synced")
chk("T3 synced + live writes applied", synced(ov()) and S().get("eventsApplied", 0) >= 2000, S())
seen = []; r = post("a", "pause")
for _ in range(60):
    st = S().get("state")
    if not seen or seen[-1] != st:
        seen.append(st)
        if st == "pausing": cap("pausing")
    if st == "paused": break
    time.sleep(0.05)
print("    states after pause:", seen, flush=True)
chk("T3 pause -> paused", r.get("ok") and seen[-1] == "paused", (r, seen)); cap("paused_synced")
r = post("a", "pause"); chk("T3 pause while paused refused", r.get("ok") is False, r)
chk("T3 resume again", post("a", "resume", {}).get("ok")); time.sleep(2)
seen = []; r = post("a", "finalize")
for _ in range(240):
    st = S().get("state")
    if not seen or seen[-1] != st:
        seen.append(st)
        if st == "finalizing": cap("finalizing")
    if st == "finalized": break
    time.sleep(0.25)
print("    finalize from running, states:", seen, flush=True)
chk("T3 finalize from running -> finalized", r.get("ok") and S().get("state") == "finalized" and S()["finalization"]["completed"], (r, S()))
cap("finalized")
src, tgt = mongo(27191, COUNTS), mongo(27192, COUNTS)
chk("T3 target == source (tmp excluded)", src.split("tmp=")[0] == tgt.split("tmp=")[0] and tgt.endswith("tmp="), (src, tgt))
chk("T3 unique index on target", "true" == mongo(27192, 'print(db.getSiblingDB("app").c0.getIndexes().some(x=>x.unique===true))'))
r = post("a", "finalize"); print("    finalize again:", r, flush=True)
chk("T3 second finalize does not break anything", S().get("state") == "finalized", (r, S()))

# T4 manual pause DURING clone (1.1 accepts it)
reset(); pcsm("pcsm11-a", 2299); wait(lambda o: o["reachable"], 30)
post("a", "start", SLOW); wait(clone_started, 60, 0.1)
r = post("a", "pause"); print("    pause during clone:", r, flush=True)
seen = []
for _ in range(400):
    st = S().get("state"); is_ = S().get("initialSync") or {}
    k = (st, is_.get("cloneCompleted"), is_.get("completed"))
    if not seen or seen[-1] != k: seen.append(k)
    if st in ("paused", "failed"): break
    time.sleep(0.1)
print("    (state, cloneCompleted, completed) after pause-in-clone:", seen, flush=True)
chk("T4 pause during clone accepted -> paused after clone", r.get("ok") and seen[-1][0] == "paused", (r, seen))
cap("paused_before_sync_complete")
r = post("a", "finalize"); print("    finalize while paused before sync complete:", r, flush=True)
chk("T4 finalize refused before initial sync completes", r.get("ok") is False, r)
chk("T4 resume", post("a", "resume", {}).get("ok"))
wait(synced, 120); chk("T4 initial sync completes after resume", synced(ov()), S())

# T5 oplog loss
reset(); pcsm("pcsm11-a", 2299); wait(lambda o: o["reachable"], 30)
chk("T5 start sales.*", post("a", "start", {"includeNamespaces": ["sales.*"]}).get("ok")); wait(synced, 120)
mongo(27191, 'db.getSiblingDB("sales").live.insertOne({m:1})'); time.sleep(2)
chk("T5 pause", post("a", "pause").get("ok")); wait(lambda o: o["status"].get("state") == "paused", 30)
pts = int(mongo(27191, 'print(db.getSiblingDB("local").oplog.rs.find().sort({$natural:-1}).limit(1).next().ts.t)'))
first = 0
for _ in range(40):
    mongo(27191, 'const big="y".repeat(1024*1024);const c=db.getSiblingDB("sales").churn;for(let i=0;i<100;i++){c.insertOne({_id:i,big});c.deleteOne({_id:i})}')
    first = int(mongo(27191, 'print(db.getSiblingDB("local").oplog.rs.find().sort({$natural:1}).limit(1).next().ts.t)') or 0)
    if first > pts: break
chk("T5 oplog rolled past pause point", first > pts, (first, pts))
print("    resume:", post("a", "resume", {}), flush=True)
wait(lambda o: o["status"].get("state") == "failed", 60); cap("failed_oplog_lost")
chk("T5 -> failed", S().get("state") == "failed", S()); print("    error:", S().get("error"), flush=True)
r = post("a", "resume", {"fromFailure": True}); time.sleep(3)
print("    resume fromFailure:", r, "->", S().get("state"), flush=True)
r = post("a", "start", {}); print("    start while failed:", r, flush=True)
chk("T5 start refused when failed after clone", r.get("ok") is False, r)
r = post("a", "finalize"); print("    finalize while failed:", r, flush=True)
chk("T5 finalize refused when failed", r.get("ok") is False, r)

# T6 pcsm restarted mid-clone
reset(); pcsm("pcsm11-a", 2299); wait(lambda o: o["reachable"], 30)
post("a", "start", SLOW)
wait(lambda o: (o["status"].get("initialSync") or {}).get("clonedSizeBytes", 0) > 25e6, 30, 0.1)
chk("T6 cloning at restart", not (S().get("initialSync") or {}).get("cloneCompleted"), S())
subprocess.run(["docker", "restart", "-t", "0", "pcsm11-a"], capture_output=True)
seen = []
for _ in range(90):
    o = ov(); st = (o["status"] or {}).get("state") if o["reachable"] else "unreachable"
    if not seen or seen[-1] != st:
        seen.append(st)
        if st == "standby": cap("standby_after_restart")
    if len(seen) > 1 and st in ("failed", "running", "idle"): break
    time.sleep(1)
print("    states after restart:", seen, "|", S().get("error") or S().get("info"), flush=True)
cap("after_midclone_restart")
if S().get("state") == "failed":
    chk("T6 failed clone -> Start re-clones", post("a", "start", {}).get("ok"))
wait(synced, 300)
chk("T6 initial sync completes (resume or re-clone)", synced(ov()), S())
src, tgt = mongo(27191, COUNTS), mongo(27192, COUNTS)
chk("T6 target == source", src == tgt, (src, tgt))

if os.environ.get('SKIP_HA'):
    print('TOTAL', sum(R), '/', len(R)); sys.exit(0)
# T7 two instances: standby + failover
pcsm("pcsm11-b", 2300); wait(lambda o: o["reachable"], 30, t="b"); time.sleep(2)
sa, sb = S("a"), S("b"); cap("ha_active", "a"); cap("ha_standby", "b")
print("    a:", sa.get("state"), sa.get("role"), "| b:", sb.get("state"), sb.get("role"), sb.get("info"), flush=True)
chk("T7 a ACTIVE, b STANDBY", sa.get("role") == "ACTIVE" and sb.get("state") == "standby", (sa, sb))
r = post("b", "pause"); print("    pause sent to standby:", r, flush=True)
chk("T7 command to standby refused not_active", r.get("ok") is False and r.get("error") == "not_active", r)
mongo(27191, 'for(let i=0;i<500;i++)db.getSiblingDB("sales").ha.insertOne({i})')
time.sleep(3); kill("pcsm11-a"); t0 = time.time()
wait(lambda o: o["reachable"] and o["status"].get("state") not in ("standby", None), 90, 0.5, "b")
print("    b after a killed (%.0fs): %s %s %s" % (time.time() - t0, S("b").get("state"), S("b").get("role"), S("b").get("error") or S("b").get("info")), flush=True)
cap("ha_after_failover", "b")
chk("T7 b took over", S("b").get("state") not in ("standby", None), S("b"))
wait(lambda o: o["status"].get("state") == "running", 120, 1, "b")
mongo(27191, 'for(let i=500;i<1000;i++)db.getSiblingDB("sales").ha.insertOne({i})'); time.sleep(6)
n = mongo(27192, 'print(db.getSiblingDB("sales").ha.countDocuments())')
chk("T7 replication continues on b (1000 docs)", n == "1000", (n, S("b")))
r = post("b", "finalize"); wait(lambda o: o["status"].get("state") == "finalized", 120, 1, "b")
chk("T7 finalize on new ACTIVE", S("b").get("state") == "finalized", (r, S("b")))
if MIN_MEM_KB:
    print("    min MemAvailable during run: %.2f GiB" % (MINMEM[0] / 1048576))
    chk("free RAM stayed above MIN_MEM_KB", MINMEM[0] > MIN_MEM_KB, MINMEM[0])
print("TOTAL", sum(R), "/", len(R))
