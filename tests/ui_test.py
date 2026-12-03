import json, sys, time, urllib.request
from cdp import Browser

DASHBOARD = "http://127.0.0.1:8101/"
MOCK = "http://127.0.0.1:2401"
OUT = sys.argv[1]
R = []


def chk(name, cond, info=""):
    R.append(cond); print(("PASS" if cond else "FAIL"), name, "" if cond else repr(info)[:300])


def setm(**kw):
    urllib.request.urlopen(urllib.request.Request(MOCK + "/_set", json.dumps(kw).encode(), method="POST"))


def calls():
    return [c for c in json.load(urllib.request.urlopen(urllib.request.Request(MOCK + "/_calls", b"{}", method="POST"))) if c[0] != "/_calls"]


def st(state, **kw):
    d = {"ok": True, "state": state, "lagTimeSeconds": 1, "eventsRead": 10, "eventsApplied": 10}
    d.update(kw); return d


b = Browser()
BTN = "JSON.stringify(Object.fromEntries(['bStart','bPause','bResume','bResumeF','bFin'].map(i=>[i,!document.getElementById(i).disabled])))"


def show(status, wait=1.6):
    setm(status=status, mode="normal"); time.sleep(wait)
    b.goto(DASHBOARD, 2.0)
    return json.loads(b.js(BTN)), b.js("document.getElementById('view').innerText")


CL = {"estimatedCloneSizeBytes": 1000, "clonedSizeBytes": 400, "completed": False, "cloneCompleted": False}
CASES = [
    ("idle", st("idle"), dict(bStart=1, bPause=0, bResume=0, bResumeF=0, bFin=0), "nothing is replicating"),
    ("cloning", st("running", info="Initial Sync", initialSync=CL), dict(bStart=0, bPause=0, bResume=0, bResumeF=0, bFin=0), "Initial clone in progress"),
    ("synced lag1", st("running", initialSync=dict(CL, clonedSizeBytes=1000, cloneCompleted=True, completed=True)),
     dict(bStart=0, bPause=1, bResume=0, bResumeF=0, bFin=1), "Ready to cut over"),
    ("synced lag high", st("running", lagTimeSeconds=600, initialSync=dict(CL, cloneCompleted=True, completed=True)),
     dict(bStart=0, bPause=1, bResume=0, bResumeF=0, bFin=1), "lag is 10m"),
    ("paused", st("paused", initialSync=dict(CL, clonedSizeBytes=1000, cloneCompleted=True, completed=True)), dict(bStart=0, bPause=0, bResume=1, bResumeF=0, bFin=1), "Paused."),
    ("pausing (1.1)", st("pausing", initialSync=dict(CL, clonedSizeBytes=1000, cloneCompleted=True, completed=True)), dict(bStart=0, bPause=0, bResume=0, bResumeF=0, bFin=0), "Pausing: PCSM is draining"),
    ("paused before sync done", st("paused", initialSync=CL), dict(bStart=0, bPause=0, bResume=1, bResumeF=0, bFin=0), "Paused."),
    ("failed in repl", st("failed", info="Failed", error="change stream: oplog history lost", initialSync=dict(CL, cloneCompleted=True)),
     dict(bStart=0, bPause=0, bResume=0, bResumeF=1, bFin=0), "Resume from failure"),
    ("failed: clone restarted", st("failed", info="Failed", error="initial clone interrupted by failover and is not resumable", initialSync=CL),
     dict(bStart=1, bPause=0, bResume=0, bResumeF=0, bFin=0), "clone did not finish"),
    # real PCSM marks the clone finished even when it failed (cloneCompleted true, error "clone: ...")
    ("failed: clone error", st("failed", info="Failed", error="clone: target down", initialSync=dict(CL, cloneCompleted=True)),
     dict(bStart=0, bPause=0, bResume=0, bResumeF=0, bFin=0), "pcsm reset"),
    # repl.Start failed right after the clone: Start "already running", Resume fromFailure "not paused"
    ("failed: change replication did not start", st("failed", info="Failed", error="start change replication: target version: timeout", initialSync=dict(CL, cloneCompleted=True)),
     dict(bStart=0, bPause=0, bResume=0, bResumeF=0, bFin=0), "pcsm reset"),
    ("clone done, catching up", st("running", initialSync=dict(CL, clonedSizeBytes=1000, cloneCompleted=True)),
     dict(bStart=0, bPause=1, bResume=0, bResumeF=0, bFin=0), "applying the changes made during the clone"),
    ("finalizing", st("finalizing", finalization={"completed": False, "startedAt": "2026-12-03T01:00:00Z"}),
     dict(bStart=0, bPause=0, bResume=0, bResumeF=0, bFin=0), "FINALIZING"),
    ("finalizing interrupted (1.1)", st("finalizing", initialSync=dict(CL, cloneCompleted=True, completed=True)),
     dict(bStart=0, bPause=0, bResume=0, bResumeF=0, bFin=1), "Finalization was interrupted"),
    ("finalized", st("finalized", finalization={"completed": True, "startedAt": "2026-12-03T01:00:00Z", "completedAt": "2026-12-03T01:00:01Z",
        "unsuccessfulIndexes": [{"namespace": "app.c0", "indexName": "u_1", "type": "failed", "keys": {"u": 1}, "reason": "duplicate key"}]}),
     dict(bStart=1, bPause=0, bResume=0, bResumeF=0, bFin=0), "brand-new full clone"),
]
for name, s, want, text in CASES:
    got, txt = show(s)
    want = {k: bool(v) for k, v in want.items()}
    chk("buttons: " + name, got == want, {"got": got, "want": want})
    chk("hint/text: " + name, text.lower() in txt.lower(), txt[:400])
b.shot(OUT + "/ui-finalized.png")
txt = b.js("document.getElementById('view').innerText")
chk("unsuccessful index table", "duplicate key" in txt and "app.c0" in txt and '{"u":1}' in txt, txt)

# clone progress %, bar
show(st("running", initialSync=CL))
chk("clone 40%", "40.0%" in b.js("document.getElementById('view').innerText"))
chk("bar width 40%", b.js("document.querySelector('.bar>i').style.width") == "40%")

# HA envelope
_, txt = show(st("running", role="ACTIVE", me={"instanceId": "pcsm-a"}, group={"name": "g", "term": 3, "members": [{"instanceId": "a"}, {"instanceId": "b"}]}))
chk("HA card", "ACTIVE" in txt and "pcsm-a" in txt and "2 members" in txt, txt[:500])

# XSS: hostile strings from PCSM must render as text
_, txt = show(st("failed", error='<img src=x onerror="window.__x=1">', info="<b>bold</b>"))
chk("escapes HTML", b.js("window.__x") is None and b.js("document.querySelectorAll('#view img').length") == 0 and "<b>bold</b>" in txt)
chk("failure shows the error, not just 'Failed'", 'onerror="window.__x=1"' in txt.split("Raw /status")[0], txt[:400])
# XSS through non-string fields (members as an object with a string length, string numbers)
_, txt = show(st("running", role="ACTIVE", group={"term": 1, "members": {"length": '<img src=x onerror="window.__y=1">'}},
                 lagTimeSeconds="<i>x</i>", initialSync={"clonedSizeBytes": "<img src=x>", "estimatedCloneSizeBytes": 5, "completed": "yes"},
                 finalization={"unsuccessfulIndexes": {"length": "<img src=x>"}}))
chk("hostile types: no injected markup", b.js("window.__y") is None and b.js("document.querySelectorAll('#view img').length") == 0)
chk("hostile types: page still renders", "0 members" in txt and "raw /status" in txt.lower(), txt[-300:])
# objects with a "toString" key (String(x) throws on them) must not break rendering
_, txt = show(st("failed", error={"toString": 1}, info={"toString": 1}, role={"toString": 1}, group={"members": [{"toString": 1}]}, initialSync={"cloneCompleted": True}))
chk("toString objects from PCSM -> page renders", "dashboard offline" not in b.js("document.getElementById('poll').innerText") and "toString" in txt, txt[:300])
# NaN from PCSM must not break the page (Python json would pass it through as invalid JSON)
_, txt = show(st("running", lagTimeSeconds=float("nan")))
chk("NaN from PCSM -> dashboard does not go offline", "dashboard offline" not in b.js("document.getElementById('poll').innerText"), txt[:300])

# unreachable tab
setm(mode="hang"); time.sleep(7); b.goto(DASHBOARD, 2.0)
txt = b.js("document.getElementById('tabs').innerText")
chk("unreachable tab shows down", "down" in txt, txt)
v = b.js("document.getElementById('view').innerText")
chk("unreachable shows last known", "last known" in v, v[:300])
chk("unreachable: no stale hints", "Ready to cut over" not in v and "Initial clone" not in v.split("Cannot reach")[1], v[:400])
chk("unreachable hint + buttons off", "Cannot reach PCSM" in v and json.loads(b.js(BTN)) == dict.fromkeys(["bStart", "bPause", "bResume", "bResumeF", "bFin"], False), v[:300])
setm(mode="normal"); time.sleep(8)

# ---- actions through real clicks ----
n0 = len(calls())
show(st("running", initialSync=dict(CL, cloneCompleted=True, completed=True)))
b.js("document.getElementById('bPause').click()"); time.sleep(1.5)
chk("click Pause -> POST /pause", calls()[n0:][-1:] and calls()[n0:][-1][0] == "/pause", calls()[n0:])
chk("toast ok", "pause: ok" in b.js("document.getElementById('toast').innerText"))

show(st("failed", initialSync=dict(CL, cloneCompleted=True)))
n0 = len(calls()); b.js("document.getElementById('bResumeF').click()"); time.sleep(1.5)
chk("Resume from failure body", calls()[n0:] == [["/resume", '{"fromFailure": true}']], calls()[n0:])

show(st("paused", initialSync=dict(CL, clonedSizeBytes=1000, cloneCompleted=True, completed=True)))
n0 = len(calls()); b.js("document.getElementById('bResume').click()"); time.sleep(1.5)
chk("Resume body {}", calls()[n0:] == [["/resume", "{}"]], calls()[n0:])

# finalize: wrong name typed -> nothing; right name -> POST
show(st("running", initialSync=dict(CL, clonedSizeBytes=1000, cloneCompleted=True, completed=True)))
n0 = len(calls())
b.js("window.prompt=()=> 'nope'"); b.js("document.getElementById('bFin').click()"); time.sleep(1)
chk("finalize wrong confirm -> no call", calls()[n0:] == [], calls()[n0:])
b.js("window.__pm=null;window.prompt=(m)=>{window.__pm=m;return 'm'}"); b.js("document.getElementById('bFin').click()"); time.sleep(1.5)
chk("finalize right confirm -> POST", calls()[n0:] == [["/finalize", "{}"]], calls()[n0:])
chk("finalize prompt mentions lag", "lag" in (b.js("window.__pm") or ""))

# start form: fill, survive a background refresh, submit
show(st("idle"))
b.js("document.getElementById('bStart').click()")
b.js("""(()=>{document.getElementById('inc').value='app.*\\nsales.orders';document.getElementById('exc').value='app.tmp';
document.getElementById('pois').checked=true;
document.querySelector('[data-k=cloneNumReadWorkers]').value='4';document.querySelector('[data-k=cloneSegmentSize]').value='500MB';
document.querySelector('[data-k=targetWriteConcern]').value='1';document.querySelector('[data-k=cloneSkipPresplit]').checked=true;
document.activeElement.blur();})()""")
time.sleep(7)  # > one 5 s UI refresh while nothing is focused
vis = b.js("document.getElementById('startForm')&&document.getElementById('startForm').style.display")
val = b.js("document.getElementById('inc')&&document.getElementById('inc').value")
chk("start form survives refresh", vis == "block" and val == "app.*\nsales.orders", {"display": vis, "inc": val})
b.js("window.__cm=null;window.confirm=(m)=>{window.__cm=m;return true}")
n0 = len(calls())
b.js("(()=>{const f=document.getElementById('startForm');if(f.style.display!=='block'){document.getElementById('bStart').click();"
     "document.getElementById('inc').value='app.*\\nsales.orders';document.getElementById('exc').value='app.tmp';document.getElementById('pois').checked=true;"
     "document.querySelector('[data-k=cloneNumReadWorkers]').value='4';document.querySelector('[data-k=cloneSegmentSize]').value='500MB';}"
     "document.getElementById('goStart').click()})()")
time.sleep(1.5)
c = calls()[n0:]
want = {"includeNamespaces": ["app.*", "sales.orders"], "excludeNamespaces": ["app.tmp"], "pauseOnInitialSync": True,
        "cloneNumReadWorkers": 4, "cloneSegmentSize": "500MB", "targetWriteConcern": "1", "cloneSkipPresplit": True}
chk("start body exact", len(c) == 1 and c[0][0] == "/start" and json.loads(c[0][1]) == want, c)
chk("start confirm no re-clone warning when idle", "RE-CLONE" not in (b.js("window.__cm") or "x"))

# invalid int blocks submit
show(st("idle")); b.js("document.getElementById('bStart').click()")
n0 = len(calls())
b.js("document.querySelector('[data-k=replNumWorkers]').value='-3';document.getElementById('goStart').click()"); time.sleep(1)
chk("invalid int -> no call + toast", calls()[n0:] == [] and "positive integer" in b.js("document.getElementById('toast').innerText"))

# bad write concern blocks submit
show(st("idle")); b.js("document.getElementById('bStart').click()")
n0 = len(calls())
b.js("document.querySelector('[data-k=targetWriteConcern]').value='w2';document.getElementById('goStart').click()"); time.sleep(1)
chk("bad targetWriteConcern -> no call + toast", calls()[n0:] == [] and "majority or a positive number" in b.js("document.getElementById('toast').innerText"))

# start from finalized warns re-clone
show(st("finalized")); b.js("document.getElementById('bStart').click()")
b.js("window.__cm=null;window.confirm=(m)=>{window.__cm=m;return false}"); b.js("document.getElementById('goStart').click()"); time.sleep(0.5)
chk("re-clone warning from finalized", "FULL RE-CLONE" in (b.js("window.__cm") or ""), b.js("window.__cm"))

# PCSM error -> red toast
setm(mode="http400"); show(st("running")); setm(mode="http400")
b.js("document.getElementById('bPause').click()"); time.sleep(1.5)
chk("error toast", "pause failed: Bad Request" in b.js("document.getElementById('toast').innerText"), b.js("document.getElementById('toast').innerText"))
setm(mode="normal")

# resume accepted but PCSM fails again -> warning toast
show(st("failed", error="oplog history is lost", initialSync=dict(CL, cloneCompleted=True)))
b.js("document.getElementById('bResumeF').click()"); time.sleep(4.5)
chk("resume-then-failed warning", "PCSM failed again: oplog history is lost" in b.js("document.getElementById('toast').innerText"), b.js("document.getElementById('toast').innerText"))

# HA standby (409 not_active)
setm(mode="standby"); time.sleep(2); b.goto(DASHBOARD, 2.0)
v = b.js("document.getElementById('view').innerText")
chk("standby state + hint", "STANDBY" in v and "Commands are accepted only by the ACTIVE instance" in v, v[:500])
chk("standby: State card shows PCSM's message, not not_active", "not_active" not in b.js("[...document.querySelectorAll('.card')].find(c=>c.querySelector('h3')?.textContent==='State').textContent"), b.js("[...document.querySelectorAll('.card')].find(c=>c.querySelector('h3')?.textContent==='State').textContent"))
chk("standby: all buttons off", json.loads(b.js(BTN)) == dict.fromkeys(["bStart", "bPause", "bResume", "bResumeF", "bFin"], False))
setm(mode="normal"); show(st("running")); setm(mode="standby", status=st("running"))
b.js("document.getElementById('bPause').click()"); time.sleep(1.5)
chk("standby action toast shows message", "not_active - This instance is STANDBY" in b.js("document.getElementById('toast').innerText"), b.js("document.getElementById('toast').innerText"))
setm(mode="normal")


# ---- token lock bar (dashboard on 8102 requires token "s3cret") ----
setm(mode="normal", status=st("idle"))
for _ in range(40):  # the 8102 dashboard polls every 5 s: wait until it has seen "idle"
    if json.load(urllib.request.urlopen("http://127.0.0.1:8102/api/overview"))[0].get("status", {}).get("state") == "idle": break
    time.sleep(0.5)
b.goto("http://127.0.0.1:8102/", 2.2)
bar = b.js("document.getElementById('auth').innerText")
chk("lock bar visible + explains token source", "Controls are locked" in bar and "PCSM_DASHBOARD_TOKEN" in bar and "--generate-token" in bar, bar)
chk("locked: Start disabled", json.loads(b.js(BTN))["bStart"] is False)
chk("locked: note in Controls", "Controls are locked" in b.js("document.getElementById('view').innerText"))
b.js("document.getElementById('tokIn').value='nope';document.getElementById('bUnlock').click()"); time.sleep(2)
chk("wrong token -> toast, still locked", "wrong token" in b.js("document.getElementById('toast').innerText") and json.loads(b.js(BTN))["bStart"] is False)
b.js("document.getElementById('tokIn').value='s3cret';document.getElementById('tokIn').dispatchEvent(new KeyboardEvent('keydown',{key:'Enter'}))"); time.sleep(1)
chk("right token (Enter) -> unlocked", "Controls unlocked" in b.js("document.getElementById('auth').innerText") and json.loads(b.js(BTN))["bStart"] is True)
time.sleep(6)  # survives a background refresh
chk("stays unlocked after refresh", json.loads(b.js(BTN))["bStart"] is True)
n0 = len(calls()); b.js("window.confirm=()=>true"); b.js("document.getElementById('bStart').click()"); b.js("document.getElementById('goStart').click()"); time.sleep(1.5)
chk("unlocked action sends token and reaches PCSM", [c[0] for c in calls()[n0:]] == ["/start"], calls()[n0:])
b.js("document.getElementById('bLock').click()"); time.sleep(0.5)
chk("Lock -> locked again", "Controls are locked" in b.js("document.getElementById('auth').innerText") and json.loads(b.js(BTN))["bStart"] is False)
b.goto("http://127.0.0.1:8101/", 2.0)
chk("no-token dashboard: no lock bar", b.js("getComputedStyle(document.getElementById('auth')).display") == "none")

# action log rendered
chk("action log rows", b.js("document.querySelectorAll('#view table tr').length") > 3)
b.shot(OUT + "/ui-last.png")
# the wrong-token check above makes the browser log one expected 401 from /api/auth-check
errs = [e for e in b.errors() if not (e.get("params", {}).get("entry", {}).get("url", "").endswith("/api/auth-check")
                                      and "401" in e["params"]["entry"].get("text", ""))]
chk("no JS errors in page", not errs, errs[:3])
b.close()
print("TOTAL", sum(R), "/", len(R))
