# PCSM Dashboard – reproduce and verify it yourself

Everything runs on one Linux machine with Docker and Python 3.8+. Use two terminals:
- **T1** runs the dashboard (it stays in the foreground).
- **T2** runs everything else.

Run every command from the repository root (the folder that contains `pcsm_dashboard.py`).

Each step says what you should see. If a result differs, stop and note the step number.

---

## Part A – Automated tests (about 3 minutes, no lab needed)

**A1.** T2:
```bash
(cd tests && ./run.sh 2>/dev/null | grep -E '^(FAIL|TOTAL)')
```
Expect exactly:
```
TOTAL 77 / 77
TOTAL 74 / 74
TOTAL 23 / 23
```
Any `FAIL` line names the failing check. These suites use a mock PCSM and headless Chrome (`google-chrome` must be installed). The third line replays status replies captured from real PCSM 1.1.0.

---

## Part B – Build the lab (about 1 minute, uses about 1 GB RAM)

**B1. Check free memory.** T2:
```bash
grep MemAvailable /proc/meminfo
```
You want at least 2 GB free for the lab, plus about 1 GB if you also run Part A (headless Chrome).

**B2. Remove any old lab.**
```bash
docker rm -f pcsm-demo-pcsm pcsm-demo-src pcsm-demo-tgt 2>/dev/null
```

**B3. Start source and target PSMDB 8.0 (in RAM, nothing written to disk).**
```bash
for r in src:27191 tgt:27192; do n=${r%%:*}; p=${r##*:}
  docker run -d --name pcsm-demo-$n --network host --tmpfs /data/db:size=1000m,mode=1777 \
    percona/percona-server-mongodb:8.0 --replSet demo$n --port $p --bind_ip 127.0.0.1 \
    --wiredTigerCacheSizeGB 0.25 --setParameter indexBuildMinAvailableDiskSpaceMB=0
done
sleep 6
for r in src:27191 tgt:27192; do n=${r%%:*}; p=${r##*:}
  docker exec pcsm-demo-$n mongosh --quiet --port $p --eval "rs.initiate({_id:'demo$n',members:[{_id:0,host:'localhost:$p'}]}).ok"
done
```
Expect: two container IDs, then `1` and `1`.

**B4. Load test data on the source.** Wait about 5 seconds after B3, then:
```bash
docker exec pcsm-demo-src mongosh --quiet --port 27191 --eval 'const pad="x".repeat(500);
for(const [dbn,colls,n] of [["app",4,50000],["sales",2,30000]]){const d=db.getSiblingDB(dbn);
 for(let c=0;c<colls;c++)for(let b=0;b<n;b+=10000){const docs=[];for(let i=b;i<b+10000;i++)docs.push({i,pad});d.getCollection("c"+c).insertMany(docs)}}
db.getSiblingDB("app").c0.createIndex({i:1},{unique:true}); print("seeded")'
```
Expect: `seeded`.

**B5. Start PCSM 1.1 on the default port 2242.**
```bash
docker run -d --name pcsm-demo-pcsm --network host percona/percona-clustersync-mongodb:1.1.0 \
  pcsm --source mongodb://localhost:27191 --target mongodb://localhost:27192 --port 2242
sleep 4; curl -s localhost:2242/status
```
Expect: `{"ok":true,"state":"idle","lagTimeSeconds":0,"eventsRead":0,"eventsApplied":0}`
(Type `/status` exactly, with no trailing period, or you get `404 page not found`.)

---

## Part C – Hands-on functional test

**C1. Read-only dashboard.** T1:
```bash
python3 pcsm_dashboard.py --pcsm demo=http://localhost:2242 --read-only
```
Open **http://127.0.0.1:8080**. Expect:
- the `demo` tab with a grey dot, and **IDLE**; the lifecycle stepper (Idle → Clone → Catch-up → In sync → Finalizing → Finalized) highlights **Idle**
- the hint "Idle: nothing is replicating"
- every button greyed out, plus the note "Dashboard started with --read-only"

T2:
```bash
curl -s -X POST localhost:8080/api/t/demo/pause
```
Expect: `{"ok": false, "error": "dashboard is read-only"}`

**C2. Dashboard with controls and a token.** In T1, press **Ctrl+C** (not Ctrl+Z), then:
```bash
PCSM_DASHBOARD_TOKEN=test123 python3 pcsm_dashboard.py --pcsm demo=http://localhost:2242
```
Expect the startup line `Control actions need the token set via PCSM_DASHBOARD_TOKEN`.

Reload the page. Under the tab there is a bar: a lock icon and **Controls are locked. Enter the dashboard token: [____] [Unlock]**, with a line explaining where the token comes from. Every control button is disabled, with the note "Controls are locked".
- Type `wrong` and click **Unlock**. Expect the red message `wrong token`, and the bar stays locked.
- Type `test123` and press Enter. Expect `token accepted: controls unlocked`, the bar turns green (an open-lock icon and **Controls unlocked**, with a **Lock** button), and **Start…** is enabled.
- Optional: click **Lock**. The controls lock again.

**C3. Start with a filter and slow clone settings.**
1. Click **Start…**.
2. Set **Exclude namespaces** to `sales.*`.
3. Open **Tuning** and set read workers `1` and insert workers `1`.
4. Click **Start replication**. The confirm dialog shows the JSON; click OK.

Expect:
- the toast `start: ok`
- **RUNNING**, and the Initial clone card shows %, MB/s and an ETA
- **Pause** and **Finalize** greyed out during the clone, and the stepper on **Clone**

**C4. Wait for the initial sync.** Expect, within about a minute:
- Initial clone at **100%** with "sync complete"
- the green hint "Initial sync completed … Ready to cut over"
- **Pause** and **Finalize** enabled

**C5. Live writes.** T2:
```bash
docker exec pcsm-demo-src mongosh --quiet --port 27191 --eval 'for(let i=0;i<2000;i++)db.getSiblingDB("app").live.insertOne({i})'
```
Expect: events read/applied rises by about 2000, and the "Events applied / s" chart shows a spike.

**C6. Pause, write, resume.**
1. Click **Pause**. Expect **PAUSED**, with only Resume and Finalize enabled.
2. T2:
   ```bash
   docker exec pcsm-demo-src mongosh --quiet --port 27191 --eval 'for(let i=0;i<500;i++)db.getSiblingDB("app").paused.insertOne({i})'
   ```
3. Click **Resume**. Expect **RUNNING**, and events applied rises by 500.

**C7. Finalize (cut over).**
1. Click **Finalize…** and type `wrong`. Expect the red message `Finalize cancelled: you typed "wrong", the label is "demo"`. (`demo` is the label from `--pcsm demo=...`, not a MongoDB name.)
2. Click **Finalize…** again and type `demo`.

Expect: RUNNING → PAUSING → FINALIZING → **FINALIZED** (the intermediate states can pass between two polls), a Finalization section, and the hint "Point the application at the target".

**C8. Verify the data.** T2:
```bash
for p in 27191 27192; do echo "== port $p"; docker exec pcsm-demo-$([ $p = 27191 ] && echo src || echo tgt) mongosh --quiet --port $p --eval '
for(const d of ["app","sales"]){const x=db.getSiblingDB(d);print(d, JSON.stringify(x.getCollectionNames().sort().map(c=>c+":"+x[c].countDocuments())))}
try{print("unique idx:", db.getSiblingDB("app").c0.getIndexes().some(i=>i.unique===true))}catch(e){print("unique idx: (app.c0 not there yet)")}'; done
```
Expect:
- `app` identical on both ports: c0–c3 `50000`, `live:2000`, `paused:500`
- `sales` **empty on port 27192** (it was excluded)
- `unique idx: true` on both

**C9. Dashboard actions.** Expect the panel at the bottom of the page to list start, pause, resume and finalize, with `ok`. T2:
```bash
ls -l pcsm-dashboard-audit.jsonl
```
The file is in the directory T1 was started from (the repository root). Expect permissions `-rw-------` (0600).

**C10. PCSM goes down and comes back.** T2:
```bash
docker stop pcsm-demo-pcsm
```
Expect within a few seconds:
- a red dot and **UNREACHABLE**
- the hint "Cannot reach PCSM"
- "last known: finalized"
- every button disabled

Then:
```bash
docker start pcsm-demo-pcsm
```
Expect: the page recovers by itself (FINALIZED).

---

## Part D – Security checks (dashboard from C2 still running, token `test123`)

All in T2.

**D1. DNS rebinding (foreign Host header).**
```bash
curl -s -o /dev/null -w '%{http_code}\n' -H 'Host: evil.example:8080' localhost:8080/api/config
```
Expect: `421`

**D2. Wrong token (the same check the Unlock button uses).**
```bash
curl -s -X POST -H 'X-Dashboard-Token: wrong' localhost:8080/api/auth-check; echo
curl -s -X POST -H 'X-Dashboard-Token: test123' localhost:8080/api/auth-check; echo
```
Expect `bad or missing dashboard token`, then `{"ok": true}`. And for an action:
```bash
curl -s -X POST -H 'X-Dashboard-Token: wrong' localhost:8080/api/t/demo/pause
```
Expect: `{"ok": false, "error": "bad or missing dashboard token"}`

**D3. Cross-site request (even with the right token).**
```bash
curl -s -X POST -H 'X-Dashboard-Token: test123' -H 'Origin: http://evil.example' localhost:8080/api/t/demo/pause
```
Expect: `{"ok": false, "error": "cross-origin request refused"}`

**D4. Bad body.**
```bash
curl -s -X POST -H 'X-Dashboard-Token: test123' -H 'Content-Type: application/json' -d '["x"]' localhost:8080/api/t/demo/start
```
Expect: `{"ok": false, "error": "request body must be a JSON object"}`

**D5. Anti-framing headers.**
```bash
curl -s -D - -o /dev/null localhost:8080/ | grep -iE 'x-frame|content-security'
```
Expect: `X-Frame-Options: DENY` and a `Content-Security-Policy` containing `frame-ancestors 'none'`.

**D6. Unsafe network bind is refused.**
```bash
python3 pcsm_dashboard.py --listen 0.0.0.0:8099
```
Expect: `refusing to listen on 0.0.0.0:8099 with controls enabled and no --token ...` and the command exits.

**D7. Nothing above changed PCSM.**
```bash
curl -s localhost:2242/status | head -c 80; echo
```
Expect: the state is still `finalized`.

---

## Part E – Clean up

Press Ctrl+C in T1, then:
```bash
docker rm -f pcsm-demo-pcsm pcsm-demo-src pcsm-demo-tgt
rm -f pcsm-dashboard-audit.jsonl
```

---

### If something goes wrong
| Symptom | Cause / fix |
|---|---|
| `404 page not found` from curl | There is a typo in the URL (often a trailing `.`). |
| A lab container suddenly exits | Usually low memory (check `docker inspect <name> --format '{{.State.OOMKilled}}'` and `dmesg`). Free some RAM and redo Part B. |
| The page shows `421` / "unknown Host header" | You opened the dashboard by a name other than localhost or 127.0.0.1. Add `--allow-host <that-name>`. |
| `address already in use` | Something else is on 8080 or 2242. Use `--listen 127.0.0.1:8090` or PCSM `--port`. |
