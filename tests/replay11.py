"""Replay /status bodies captured from real PCSM 1.1.0 into the mock PCSM and check the UI in Chrome.

Needs the mock on 2401 and a dashboard on 8101 (run.sh starts both)."""
import json, sys, time, urllib.request
from cdp import Browser
import os
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = sys.argv[1] if len(sys.argv) > 1 else __import__("tempfile").mkdtemp()
# /status bodies captured from real PCSM 1.1.0 (tests/real11.py, real11_ha.py); hostname scrubbed
caps = json.load(open(os.path.join(HERE, "fixtures", "pcsm-1.1.0-status.json")))
# two failure bodies with the exact messages real 1.1.0 returned in T5/T6
caps["failed_oplog_lost"] = {"ok": False, "error": "change replication: oplog history is lost", "state": "failed", "info": "Failed",
    "lagTimeSeconds": 0, "eventsRead": 1, "eventsApplied": 1, "initialSync": {"estimatedCloneSizeBytes": 32340000, "clonedSizeBytes": 32340000, "completed": True, "cloneCompleted": True}}
caps["failed_clone_restart"] = {"ok": False, "error": "initial clone interrupted by failover and is not resumable; start a new run to re-clone from scratch",
    "state": "failed", "info": "Failed", "lagTimeSeconds": 0, "eventsRead": 0, "eventsApplied": 0, "initialSync": {"estimatedCloneSizeBytes": 161700000, "clonedSizeBytes": 26000000, "completed": False, "cloneCompleted": False}}
R = []
def chk(n, c, i=""): R.append(bool(c)); print(("PASS" if c else "FAIL"), n, "" if c else repr(i)[:300], flush=True)
def setm(**kw): urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:2401/_set", json.dumps(kw).encode(), method="POST"))
B = lambda **k: dict(dict.fromkeys(["bStart", "bPause", "bResume", "bResumeF", "bFin"], False), **k)
EXP = {
 "idle": (B(bStart=True), "nothing is replicating"),
 "cloning": (B(), "Initial clone in progress"),
 "paused_after_pois": (B(bResume=True, bFin=True), "Paused."),
 "running_synced": (B(bPause=True, bFin=True), "Ready to cut over"),
 "paused_synced": (B(bResume=True, bFin=True), "Paused."),
 "finalizing": (B(), "FINALIZING"),
 "finalized": (B(bStart=True), "brand-new full clone"),
 "failed_oplog_lost": (B(bResumeF=True), "pcsm reset"),
 "failed_clone_restart": (B(bStart=True), "clone did not finish"),
 "ha_active": (B(bPause=True, bFin=True), "2 members"),
 "ha_standby": (B(), "Commands are accepted only by the ACTIVE instance"),
}
b = Browser(9360)
for name, (want, text) in EXP.items():
    if name not in caps: chk("captured " + name, False, "missing"); continue
    s = caps[name]
    if s.get("state") == "standby":
        body = {k: v for k, v in s.items() if k not in ("state", "info")}; setm(mode="raw409", status=body)
    else:
        setm(mode="normal", status=s)
    time.sleep(1.6); b.goto("http://127.0.0.1:8101/", 2.2)
    got = json.loads(b.js("JSON.stringify(Object.fromEntries(['bStart','bPause','bResume','bResumeF','bFin'].map(i=>[i,!document.getElementById(i).disabled])))"))
    txt = b.js("document.getElementById('view').innerText")
    chk("real-1.1 %-22s buttons" % name, got == want, {"got": got, "want": want, "state": s.get("state")})
    chk("real-1.1 %-22s text" % name, text.lower() in txt.lower(), txt[:300])
    b.shot("%s/replay-%s.png" % (OUT, name))
chk("no JS errors", not b.errors(), b.errors()[:2]); b.close()
print("TOTAL", sum(R), "/", len(R))
