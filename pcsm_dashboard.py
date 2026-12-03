#!/usr/bin/env python3
"""PCSM Dashboard - a small web UI to monitor and control Percona ClusterSync for MongoDB.

Single file, Python 3.8+ standard library only.

    python3 pcsm_dashboard.py --pcsm prod=http://10.0.0.5:2242 --pcsm dr=http://10.0.0.6:2242
    open http://127.0.0.1:8080

It polls each PCSM HTTP API (/status and /metrics) in the background, keeps a
rolling history for charts, and forwards start / pause / resume / finalize
requests. Every control action is written to an audit log.
"""
import argparse
import base64
import collections
import hashlib
import hmac
import secrets
import json
import math
import os
import re
import socket
import stat
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HISTORY_POINTS = 1440  # at 5 s per poll = 2 hours
ACTIONS = ("start", "pause", "resume", "finalize")
MAX_BODY = 64 * 1024  # start options are tiny; refuse anything bigger
MAX_REPLY = 4 << 20   # cap on any PCSM reply the dashboard reads
METRIC_PREFIX = "percona_clustersync_mongodb_"
METRIC_KEYS = (
    "events_read_total", "events_applied_total",
    "copy_read_size_bytes_total", "copy_insert_size_bytes_total",
    "copy_read_document_total", "copy_insert_document_total",
    "repl_event_queue_size", "lag_time_seconds", "estimated_total_size_bytes",
    "ha_active", "ha_term",
)


def _bad_const(c):
    raise ValueError("non-standard JSON constant %s" % c)


def _finite_float(x):
    f = float(x)
    if f != f or f in (float("inf"), float("-inf")):
        raise ValueError("non-finite number %s" % x)
    return f


def loads(raw):
    """json.loads that accepts only standard JSON (no NaN/Infinity, bounded nesting)."""
    try:
        return json.loads(raw, parse_constant=_bad_const, parse_float=_finite_float)
    except RecursionError:
        raise ValueError("JSON nested too deeply")


def dumps(obj):
    return json.dumps(obj, allow_nan=False)


def read_capped(r):
    raw = r.read(MAX_REPLY + 1)
    if len(raw) > MAX_REPLY:
        raise ValueError("reply larger than %d bytes" % MAX_REPLY)
    return raw.decode(errors="replace")


MAX_DEPTH = 32     # deeper PCSM/client data is cut off
MAX_STR = 2000     # longer strings are truncated
MAX_ITEMS = 1000   # longer lists / objects are truncated


def bounded(x, depth=0):
    """Copy of untrusted JSON data that is always safe to store and re-serialise:
    bounded depth, string length and item counts, finite numbers only."""
    if depth >= MAX_DEPTH:
        return "…"
    if isinstance(x, str):
        return x if len(x) <= MAX_STR else x[:MAX_STR] + "…"
    if isinstance(x, bool) or x is None or isinstance(x, int):
        return x
    if isinstance(x, float):
        return x if math.isfinite(x) else None
    if isinstance(x, dict):
        return {str(k)[:200]: bounded(v, depth + 1) for k, v in list(x.items())[:MAX_ITEMS]}
    if isinstance(x, list):
        return [bounded(v, depth + 1) for v in x[:MAX_ITEMS]]
    return str(x)[:MAX_STR]


def text(x, n=500):
    """Untrusted value -> short plain string."""
    s = x if isinstance(x, str) else dumps(bounded(x))
    return s if len(s) <= n else s[:n] + "…"


def num(x):
    """A finite number from PCSM JSON, else None (bool is not a number here)."""
    return x if isinstance(x, (int, float)) and not isinstance(x, bool) else None


class Target:
    def __init__(self, name, url):
        self.name = name
        self.url = url.rstrip("/")
        self.lock = threading.Lock()
        self.busy = threading.Lock()  # one poll in flight per target
        self.status = None          # last /status JSON
        self.metrics = {}           # parsed subset of /metrics
        self.reachable = False
        self.error = ""
        self.last_poll = 0.0
        self.history = collections.deque(maxlen=HISTORY_POINTS)
        self.prev = None            # (t, eventsApplied, eventsRead, clonedBytes)

    def snapshot(self):
        with self.lock:
            return {
                "name": self.name, "url": self.url, "reachable": self.reachable,
                "error": self.error, "lastPoll": self.last_poll,
                "status": self.status, "metrics": self.metrics,
            }


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None  # a PCSM never redirects; do not let a hostile one point the dashboard elsewhere


_opener = urllib.request.build_opener(_NoRedirect)


def http_json(url, method="GET", body=None, timeout=10):
    data = dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with _opener.open(req, timeout=timeout) as r:
            raw = read_capped(r)
            code = r.status
    except urllib.error.HTTPError as e:
        raw, code = read_capped(e), e.code
    try:
        return code, bounded(loads(raw))
    except ValueError:
        return code, {"ok": False, "error": raw.strip() or ("HTTP %d" % code)}


def parse_metrics(text):
    out = {}
    for line in text.splitlines():
        if not line.startswith(METRIC_PREFIX):
            continue
        m = re.match(r"^" + METRIC_PREFIX + r"([a-z_]+)(\{[^}]*\})?\s+(\S+)", line)
        if m and m.group(1) in METRIC_KEYS and not m.group(2):
            try:
                v = float(m.group(3))
                if math.isfinite(v):
                    out[m.group(1)] = v
            except ValueError:
                pass
    return out


def poll(target):
    if not target.busy.acquire(blocking=False):
        return  # previous poll still waiting on a slow PCSM
    try:
        _poll(target)
    finally:
        target.busy.release()


def _poll(target):
    try:
        code, st = http_json(target.url + "/status", timeout=5)
        if code == 409 and isinstance(st, dict) and st.get("error") == "not_active":
            # PCSM 1.0+ HA: a STANDBY instance answers 409 and serves no replication status.
            st = dict(st, state="standby", info=st.get("message") or "instance is STANDBY")
        if not isinstance(st, dict) or not isinstance(st.get("state"), str):
            raise ValueError("unexpected /status reply (HTTP %d): %s"
                             % (code, text(st.get("error") if isinstance(st, dict) else st, 200)))
        try:
            with _opener.open(target.url + "/metrics", timeout=5) as r:
                mt = parse_metrics(read_capped(r))
        except Exception:
            mt = {}
        ok, err = True, ""
    except Exception as e:  # connection refused, timeout, DNS, not a PCSM ...
        st, mt, ok, err = None, {}, False, str(getattr(e, "reason", e))
    now = time.time()

    with target.lock:
        target.reachable, target.error, target.last_poll = ok, err, now
        if not ok:
            target.prev = None
            return
        target.status, target.metrics = st, mt
        isync = st.get("initialSync")
        isync = isync if isinstance(isync, dict) else {}
        applied = num(st.get("eventsApplied")) or 0
        read = num(st.get("eventsRead")) or 0
        cloned = num(isync.get("clonedSizeBytes")) or 0
        rate_apply = rate_read = rate_clone = None
        if target.prev:
            pt, pa, pr, pc = target.prev
            dt = max(now - pt, 0.001)
            if applied >= pa:
                rate_apply = (applied - pa) / dt
            if read >= pr:
                rate_read = (read - pr) / dt
            if cloned >= pc:
                rate_clone = (cloned - pc) / dt
        target.prev = (now, applied, read, cloned)
        target.history.append({
            "t": now, "state": str(st.get("state")),
            "lag": num(st.get("lagTimeSeconds")),
            "applyRate": rate_apply, "readRate": rate_read, "cloneRate": rate_clone,
            "cloned": cloned, "estimated": num(isync.get("estimatedCloneSizeBytes")),
            "queue": mt.get("repl_event_queue_size"),
        })


def poller(targets, interval):
    while True:
        for t in targets.values():
            threading.Thread(target=poll, args=(t,), daemon=True).start()
        time.sleep(interval)


class Audit:
    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        self.recent = collections.deque(maxlen=200)
        if path and os.path.lexists(path):
            st = os.lstat(path)
            if not stat.S_ISREG(st.st_mode):
                sys.exit("audit log %s is not a regular file (symlink, FIFO, directory...); "
                         "refusing to use it (pick another file with --audit-log)" % path)
            if hasattr(os, "getuid") and st.st_uid != os.getuid():
                sys.exit("audit log %s is owned by another user; refusing to use it "
                         "(pick another file with --audit-log)" % path)
            if st.st_mode & 0o077:
                os.chmod(path, 0o600)
            with open(path, encoding="utf-8", errors="replace") as f:
                for line in collections.deque(f, maxlen=200):  # streams the file, keeps the tail
                    try:
                        e = loads(line[:MAX_BODY * 2])
                    except ValueError:
                        continue
                    if isinstance(e, dict):
                        self.recent.append(bounded(e))

    def add(self, entry):
        entry = bounded(entry)
        line = dumps(entry) + "\n"  # cannot fail: bounded() leaves only plain, finite, shallow data
        with self.lock:
            self.recent.append(entry)
            if self.path:
                try:
                    fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
                    with os.fdopen(fd, "a") as f:
                        f.write(line)
                except OSError as e:  # e.g. disk full: keep serving, the entry stays in memory
                    print("WARNING: cannot write audit log %s: %s" % (self.path, e), file=sys.stderr)

    def items(self):
        with self.lock:
            return list(self.recent)


FAIL_MAX, FAIL_WINDOW = 10, 60.0
MAX_CLIENTS = 64


class Server(ThreadingHTTPServer):
    """ThreadingHTTPServer with a cap on concurrent connections."""
    daemon_threads = True
    slots = threading.BoundedSemaphore(MAX_CLIENTS)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)  # too many open connections: drop this one
            return
        super().process_request(request, client_address)

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()


def make_handler(targets, audit, token, read_only, allowed_hosts):
    failures, fail_lock = collections.deque(), threading.Lock()
    class H(BaseHTTPRequestHandler):
        server_version = "pcsm-dashboard"
        timeout = 15  # drop clients that stall mid-request

        def log_message(self, fmt, *a):
            pass

        def send(self, code, obj, ctype="application/json"):
            try:
                body = obj if isinstance(obj, bytes) else dumps(obj).encode()
            except (ValueError, RecursionError) as e:  # never expected: all stored data is bounded()
                print("ERROR: cannot encode reply for %r: %s" % (self.path[:100], e), file=sys.stderr, flush=True)
                code, body = 500, b'{"ok": false, "error": "internal error"}'
                ctype = "application/json"
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Content-Security-Policy", CSP)
            self.send_header("Referrer-Policy", "no-referrer")
            self.end_headers()
            self.wfile.write(body)

        def host_ok(self):
            # DNS-rebinding defence: only answer to the names this dashboard is reached by.
            host = (self.headers.get("Host") or "").strip().lower()
            if host.startswith("["):
                name = host[1:host.find("]")] if "]" in host else host
            else:
                name = host.rsplit(":", 1)[0] if host.count(":") == 1 else host
            if name in allowed_hosts:
                return True
            self.send(421, {"ok": False, "error": "unknown Host header %r; start the dashboard with --allow-host %s"
                            % (host[:80], name[:80] or "<name>")})
            return False

        def do_GET(self):
            if not self.host_ok():
                return
            p = urllib.parse.unquote(self.path.split("?")[0])
            if p == "/":
                return self.send(200, PAGE.encode(), "text/html; charset=utf-8")
            if p == "/api/config":
                return self.send(200, {
                    "targets": list(targets), "readOnly": read_only,
                    "tokenRequired": bool(token)})
            if p == "/api/overview":
                return self.send(200, [t.snapshot() for t in targets.values()])
            if p == "/api/audit":
                return self.send(200, audit.items())
            m = re.match(r"^/api/t/([^/]+)/history$", p)
            if m and m.group(1) in targets:
                t = targets[m.group(1)]
                with t.lock:
                    hist = list(t.history)
                return self.send(200, hist)
            self.send(404, {"error": "not found"})

        def do_POST(self):
            if not self.host_ok():
                return
            path = urllib.parse.unquote(self.path.split("?")[0])
            check = path == "/api/auth-check"
            m = re.match(r"^/api/t/([^/]+)/(%s)$" % "|".join(ACTIONS), path)
            if not check and (not m or m.group(1) not in targets):
                return self.send(404, {"error": "not found"})
            if read_only:
                return self.send(403, {"ok": False, "error": "dashboard is read-only"})
            if token:
                with fail_lock:  # global limit: at most FAIL_MAX wrong tokens per FAIL_WINDOW seconds
                    now = time.time()
                    while failures and failures[0] < now - FAIL_WINDOW:
                        failures.popleft()
                    limited = len(failures) >= FAIL_MAX
                if limited:
                    return self.send(429, {"ok": False, "error": "too many wrong tokens; try again in a minute"})
                if not hmac.compare_digest(self.headers.get("X-Dashboard-Token", "").encode(), token.encode()):
                    with fail_lock:
                        failures.append(time.time())
                    print("%s bad or missing dashboard token from %s for %r"
                          % (time.strftime("%Y-%m-%d %H:%M:%S"), self.client_address[0], self.path[:100]),
                          file=sys.stderr, flush=True)
                    time.sleep(1)
                    return self.send(401, {"ok": False, "error": "bad or missing dashboard token"})
            # Same-origin check: refuse cross-site form posts.
            origin = self.headers.get("Origin")
            host = self.headers.get("Host") or ""
            if origin is not None and origin not in ("http://" + host, "https://" + host):
                return self.send(403, {"ok": False, "error": "cross-origin request refused"})
            if self.headers.get("Sec-Fetch-Site") not in (None, "same-origin", "none"):
                return self.send(403, {"ok": False, "error": "cross-site request refused"})
            if check:  # lets the page confirm a token without doing anything
                return self.send(200, {"ok": True})
            if self.headers.get("Transfer-Encoding"):
                return self.send(411, {"ok": False, "error": "send the body with Content-Length, not chunked"})
            try:
                n = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                n = -1
            if n < 0 or n > MAX_BODY:
                return self.send(413 if n > MAX_BODY else 400, {"ok": False, "error": "bad or too large request body"})
            try:
                body = loads(self.rfile.read(n) or b"{}") if n else {}
            except ValueError:
                return self.send(400, {"ok": False, "error": "invalid JSON"})
            if not isinstance(body, dict):
                return self.send(400, {"ok": False, "error": "request body must be a JSON object"})
            if bounded(body) != body:
                return self.send(400, {"ok": False, "error": "request body too deep or too large"})
            t, action = targets[m.group(1)], m.group(2)
            try:
                code, res = http_json(t.url + "/" + action, "POST", body or {}, timeout=60)
            except Exception as e:
                code, res = 502, {"ok": False, "error": "PCSM unreachable: %s" % getattr(e, "reason", e)}
            if not isinstance(res, dict):
                code, res = 502, {"ok": False, "error": "unexpected reply from PCSM: %s" % str(res)[:200]}
            audit.add({
                "t": time.time(), "target": t.name, "action": action, "body": body,
                "client": self.client_address[0], "ok": bool(res.get("ok")),
                "error": text(res.get("error", "")),
            })
            threading.Thread(target=poll, args=(t,), daemon=True).start()
            self.send(200 if code < 500 else 502, res)

    return H


PAGE = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>PCSM Dashboard</title><link rel="icon" href="data:,">
<style>
:root{--bg:#0f1419;--panel:#171d24;--line:#26303b;--fg:#e6edf3;--mut:#8b98a5;--acc:#4ea1ff;
--ok:#3fb950;--warn:#d29922;--bad:#f85149;--pause:#a371f7}
@media (prefers-color-scheme:light){:root{--bg:#f6f8fa;--panel:#fff;--line:#d8dee4;--fg:#1f2328;--mut:#59636e;--acc:#0969da}}
*{box-sizing:border-box}body{margin:0;font:14px/1.45 system-ui,-apple-system,Segoe UI,sans-serif;background:var(--bg);color:var(--fg)}
header{display:flex;align-items:center;gap:16px;padding:12px 20px;border-bottom:1px solid var(--line);background:var(--panel)}
header h1{font-size:16px;margin:0}header .sp{flex:1}header small{color:var(--mut)}
main{padding:16px 20px;max-width:1400px;margin:auto}
.tabs{display:flex;gap:6px;flex-wrap:wrap;margin-bottom:14px}
.tab{padding:6px 12px;border:1px solid var(--line);border-radius:6px;background:var(--panel);cursor:pointer;display:flex;gap:8px;align-items:center;color:var(--fg)}
.tab.on{border-color:var(--acc);box-shadow:inset 0 -2px 0 var(--acc)}
.dot{width:9px;height:9px;border-radius:50%;background:var(--mut);display:inline-block}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:12px 14px}
.card h3{margin:0 0 4px;font-size:12px;font-weight:500;color:var(--mut);text-transform:uppercase;letter-spacing:.04em}
.big{font-size:24px;font-weight:600;font-variant-numeric:tabular-nums}
.sub{color:var(--mut);font-size:12px}
.row{display:grid;grid-template-columns:2fr 1fr;gap:12px;margin-top:12px}
@media (max-width:1000px){.row{grid-template-columns:1fr}}
.badge{display:inline-block;padding:2px 10px;border-radius:12px;font-weight:600;font-size:13px;text-transform:uppercase}
.bar{height:10px;background:var(--line);border-radius:5px;overflow:hidden;margin:8px 0 4px}.bar>i{display:block;height:100%;background:var(--acc)}
.charts{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:10px;margin-top:12px}
svg{width:100%;height:120px;display:block}
.btns{display:flex;flex-wrap:wrap;gap:8px}
button{font:inherit;padding:7px 14px;border-radius:6px;border:1px solid var(--line);background:var(--bg);color:var(--fg);cursor:pointer}
button:hover:not(:disabled){border-color:var(--acc)}button:disabled{opacity:.4;cursor:not-allowed}
button.pri{background:var(--acc);border-color:var(--acc);color:#fff}button.dang{border-color:var(--bad);color:var(--bad)}
label{display:block;font-size:12px;color:var(--mut);margin:8px 0 2px}
input,textarea{width:100%;font:inherit;padding:6px 8px;border-radius:6px;border:1px solid var(--line);background:var(--bg);color:var(--fg)}
textarea{min-height:52px;font-family:ui-monospace,monospace;font-size:12px}
.two{display:grid;grid-template-columns:1fr 1fr;gap:8px}
details summary{cursor:pointer;color:var(--acc);margin-top:10px}
table{width:100%;border-collapse:collapse;font-size:12px}td,th{text-align:left;padding:4px 6px;border-bottom:1px solid var(--line)}
th{color:var(--mut);font-weight:500}
pre{background:var(--bg);border:1px solid var(--line);border-radius:6px;padding:10px;overflow:auto;max-height:340px;font-size:12px}
.auth{display:flex;align-items:center;gap:10px;flex-wrap:wrap;padding:10px 14px;margin-bottom:12px;border-radius:8px;border:1px solid var(--warn);background:var(--panel)}
.auth.ok{border-color:var(--ok)}.auth input{width:220px}.auth .sub{flex-basis:100%}
.hint{border-left:3px solid var(--acc);padding:6px 10px;margin-top:10px;background:var(--bg);border-radius:0 6px 6px 0;font-size:13px}
.hint.warn{border-color:var(--warn)}.hint.bad{border-color:var(--bad)}.hint.ok{border-color:var(--ok)}
.toast{position:fixed;right:16px;bottom:16px;padding:10px 14px;border-radius:6px;background:var(--panel);border:1px solid var(--line);max-width:460px;display:none}
.mono{font-family:ui-monospace,monospace;font-size:12px}
</style></head><body>
<header><h1>PCSM Dashboard</h1><small id="sub">Percona ClusterSync for MongoDB</small><span class="sp"></span>
<small id="poll"></small>
</header>
<main>
<div class="tabs" id="tabs"></div>
<div class="auth" id="auth" style="display:none"></div>
<div id="view"></div>
</main>
<div class="toast" id="toast"></div>
<script>
const $=s=>document.querySelector(s);
// str(): never throws, whatever the server sent (e.g. an object with a "toString" key)
const str=x=>{if(x==null)return"";if(typeof x!=="object")return String(x);try{return JSON.stringify(x)}catch(e){return"?"}};
const esc=s=>str(s).replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const COL=Object.assign(Object.create(null),{running:"var(--ok)",paused:"var(--pause)",failed:"var(--bad)",idle:"var(--mut)",finalizing:"var(--warn)",finalized:"var(--acc)",standby:"var(--warn)",pausing:"var(--pause)"});
let cfg={},cur=null,over=[],hist=[],auditRows=[],tok="",unlocked=false;
function locked(){return cfg.tokenRequired&&!unlocked}
function authBar(){const e=$("#auth");if(!cfg.tokenRequired||cfg.readOnly){e.style.display="none";return}e.style.display="flex";
 if(unlocked){e.className="auth ok";e.innerHTML=`<b>&#128275; Controls unlocked</b><span class="sub" style="flex-basis:auto">The token is kept only in this browser tab.</span><button id="bLock">Lock</button>`;
  $("#bLock").onclick=()=>{tok="";unlocked=false;authBar();render()};return}
 e.className="auth";e.innerHTML=`<b>&#128274; Controls are locked.</b> Enter the dashboard token:
  <input id="tokIn" type="password" autocomplete="off" placeholder="dashboard token"><button class="pri" id="bUnlock">Unlock</button>
  <span class="sub">The token is the value chosen by whoever started this dashboard (<span class="mono">--token</span> or <span class="mono">PCSM_DASHBOARD_TOKEN</span>, or printed once by <span class="mono">--generate-token</span>). Monitoring works without it.</span>`;
 const go=async()=>{const v=$("#tokIn").value;if(!v){toast("enter the token first",1);return}
  let r;try{r=await fetch("/api/auth-check",{method:"POST",headers:{"X-Dashboard-Token":v}})}catch(e){toast("dashboard not reachable: "+e,1);return}
  if(r.ok){tok=v;unlocked=true;toast("token accepted: controls unlocked");authBar();render()}else{let m="wrong token";if(r.status!==401){try{m=str((await r.json()).error)||m}catch(e){}}toast(m,1);$("#tokIn").select()}};
 $("#bUnlock").onclick=go;$("#tokIn").onkeydown=ev=>{if(ev.key==="Enter")go()}}
const N=x=>typeof x==="number"&&isFinite(x)?x:null;
const A=x=>Array.isArray(x)?x:[];
const O=x=>x&&typeof x==="object"&&!Array.isArray(x)?x:null;
// Fields the page computes with are coerced to the expected type; the raw reply is shown only escaped.
function clean(raw){const st=Object.assign({},O(raw)||{});
 for(const k of["lagTimeSeconds","eventsRead","eventsApplied"])st[k]=N(st[k]);
 const is=O(st.initialSync);st.initialSync=is?Object.assign({},is,{estimatedCloneSizeBytes:N(is.estimatedCloneSizeBytes),clonedSizeBytes:N(is.clonedSizeBytes),completed:is.completed===true,cloneCompleted:is.cloneCompleted===true}):undefined;
 const f=O(st.finalization);st.finalization=f?Object.assign({},f,{unsuccessfulIndexes:A(f.unsuccessfulIndexes).filter(O),completed:f.completed===true}):undefined;
 const g=O(st.group);st.group=g?Object.assign({},g,{members:A(g.members)}):undefined;
 st.me=O(st.me)||undefined;st.lastReplicatedOpTime=O(st.lastReplicatedOpTime)||undefined;
 for(const k of["state","info","error","role","message"])if(st[k]!=null)st[k]=str(st[k]);return st}
function fmtB(b){b=N(b);if(b==null)return"–";const u=["B","KB","MB","GB","TB"];let i=0;while(b>=1024&&i<4){b/=1024;i++}return b.toFixed(i?1:0)+" "+u[i]}
function fmtN(n){n=N(n);return n==null?"–":n.toLocaleString()}
function fmtDur(s){if(s==null||!isFinite(s))return"–";s=Math.round(s);if(s<60)return s+"s";if(s<3600)return Math.floor(s/60)+"m "+s%60+"s";
 if(s<86400)return Math.floor(s/3600)+"h "+Math.floor(s%3600/60)+"m";return Math.floor(s/86400)+"d "+Math.floor(s%86400/3600)+"h"}
function ago(t){return t?fmtDur(Date.now()/1000-t)+" ago":"never"}
function toast(msg,bad){const e=$("#toast");e.textContent=msg;e.style.display="block";e.style.borderColor=bad?"var(--bad)":"var(--ok)";clearTimeout(e._t);e._t=setTimeout(()=>e.style.display="none",6000)}
async function j(u,o){const r=await fetch(u,o);return r.json()}

function spark(pts,key,color,fmt){
 const W=600,H=120,P=4,v=pts.map(p=>p[key]).filter(x=>x!=null);
 if(v.length<2)return`<svg viewBox="0 0 ${W} ${H}"><text x="${W/2}" y="${H/2}" fill="var(--mut)" text-anchor="middle" font-size="13">collecting data…</text></svg>`;
 const t0=pts[0].t,t1=pts[pts.length-1].t,mx=Math.max(...v,1e-9);
 const xy=pts.filter(p=>p[key]!=null).map(p=>[P+(W-2*P)*(p.t-t0)/Math.max(t1-t0,1),H-P-(H-2*P-14)*p[key]/mx]);
 const d=xy.map((q,i)=>(i?"L":"M")+q[0].toFixed(1)+" "+q[1].toFixed(1)).join("");
 return`<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none"><path d="${d}L${xy[xy.length-1][0]} ${H-P}L${xy[0][0]} ${H-P}Z" fill="${color}" opacity=".12"/>
 <path d="${d}" fill="none" stroke="${color}" stroke-width="1.8" vector-effect="non-scaling-stroke"/>
 <text x="${W-P}" y="13" fill="var(--mut)" text-anchor="end" font-size="11">max ${fmt(mx)}</text></svg>`}

function tabs(){$("#tabs").innerHTML=over.map(o=>{const s=o.reachable?(o.status?.state||"?"):"down";
 return`<div class="tab ${o.name===cur?"on":""}" data-n="${esc(o.name)}"><span class="dot" style="background:${o.reachable?COL[s]||"var(--mut)":"var(--bad)"}"></span>${esc(o.name)} <small class="sub">${esc(s)}</small></div>`}).join("");
 document.querySelectorAll(".tab").forEach(e=>e.onclick=async()=>{if(e.dataset.n===cur)return;lastForm=saveForm();cur=e.dataset.n;hist=[];render();await loadHist();render()})}

const RESET=`stop pcsm, run <span class="mono">pcsm reset --target &lt;target-uri&gt;</span>, start pcsm, then <b>Start</b> (full re-clone)`;
function cloneErr(st){return st.state==="failed"&&!!st.initialSync?.cloneCompleted&&/^((start )?clone|start change replication)\b/.test(String(st.error||""))}
function hints(o,st,is){const h=[];
 if(!o.reachable)return`<div class="hint bad">Cannot reach PCSM at ${esc(o.url)}: ${esc(o.error)}. Check that pcsm is running and that --port / bind address allow this host.</div>`;
 if(st.state==="failed"&&cloneErr(st))h.push(["bad",`${/^start change/.test(String(st.error))?"Change replication could not start after the clone":"Initial clone failed"}: <b>${esc(st.error)}</b>. PCSM cannot resume or restart this (Start is refused, Resume from failure is refused). Fix the cause, then ${RESET}.`]);
 else if(st.state==="failed")h.push(["bad",`Replication failed: <b>${esc(st.error||st.info||"see pcsm logs")}</b>. ${is&&is.cloneCompleted?`Fix the cause, then try <i>Resume from failure</i>. If the change stream history is lost (source oplog rolled over), resume cannot work and Start is refused: ${RESET}.`:`The clone did not finish, so it cannot be resumed: fix the cause and <b>Start</b> again (target collections are dropped and re-cloned).`}`]);
 if(st.state==="standby")h.push(["warn",`<b>${st.role==="ACTIVE"?"HA instance not ready yet":"HA standby"}.</b> PCSM says: ${esc(str(st.info).replace(/\.\s*$/,""))}. Commands are accepted only by the ACTIVE instance. If no active instance is known, check that every pcsm can reach the <b>target</b> cluster (the HA lease and heartbeat are stored there).`]);
 if(st.state==="idle")h.push(["",`Idle: nothing is replicating. Use <b>Start</b> below. Target collections with the same names as source collections in scope are dropped and re-created by the clone.`]);
 if(st.state==="running"&&is&&!is.cloneCompleted)h.push(["",`Initial clone in progress. Watch the source oplog window: it must be longer than the clone time, or the change stream cannot resume after the clone.`]);
 if(st.state==="running"&&is?.cloneCompleted&&!is.completed)h.push(["",`Clone finished; PCSM is applying the changes made during the clone. Finalize becomes available when the initial sync completes.`]);
 if(st.state==="finalizing"&&!st.finalization)h.push(["warn",`Finalization was interrupted (failover or restart). On PCSM 1.1+ press <b>Finalize</b> again to resume it. <b>On PCSM 1.0 do not press Finalize</b>: it blocks pcsm until pcsm is restarted (1.0 cannot resume an interrupted finalize).`]);
 if(st.state==="running"&&is?.completed){const lag=st.lagTimeSeconds??0;
  if(lag<=5)h.push(["ok",`Initial sync completed and lag is ${esc(lag)}s. Ready to cut over when you choose: stop writes on the source, wait until events read = applied and lag stays at 0–1s (PCSM reports 1s at rest), then <b>Finalize</b>.`]);
  else h.push(["warn",`Initial sync completed, but lag is ${fmtDur(lag)}. Wait for it to drop before cutting over.`])}
 if(st.state==="pausing")h.push(["",`Pausing: PCSM is draining in-flight changes (PCSM 1.1+). Controls unlock when it reaches <b>paused</b>.`]);
 if(st.state==="paused")h.push(["",`Paused. Changes on the source are not applied, so lag grows; the source oplog must still cover them when you resume.${is&&!is.completed?" The initial sync has not completed yet, so Finalize stays unavailable until you resume and it completes.":""}`]);
 if(st.state==="finalized")h.push(["ok",`Finalized. Point the application at the target. Pressing <b>Start</b> again begins a brand-new full clone.`]);
 const bad=st.finalization?.unsuccessfulIndexes||[];if(bad.length)h.push(["warn",`${esc(bad.length)} index(es) did not finalize cleanly; see the table below and rebuild them on the target.`]);
 return h.map(x=>`<div class="hint ${x[0]}">${x[1]}</div>`).join("")}

let lastForm=null;
function saveForm(){if(lastForm){const x=lastForm;lastForm=null;return x}const f=$("#startForm");if(!f)return null;const v={};
 f.querySelectorAll("input,textarea").forEach(e=>v[e.id||e.dataset.k]=e.type==="checkbox"?e.checked:e.value);
 const d=f.querySelector("details");return{open:f.style.display!=="none",det:!!(d&&d.open),target:cur,v}}
let formReset=false;
function restoreForm(sv,allowed){if(formReset){formReset=false;return}if(!sv||sv.target!==cur||!allowed)return;const f=$("#startForm");if(!f)return;if(sv.open)f.style.display="block";
 f.querySelectorAll("input,textarea").forEach(e=>{const k=e.id||e.dataset.k;if(k in sv.v){if(e.type==="checkbox")e.checked=sv.v[k];else e.value=sv.v[k]}})}
function render(){tabs();const o=over.find(x=>x.name===cur);if(!o){$("#view").innerHTML="";return}
 const sv=saveForm();
 const st=clean(o.status),is=st.initialSync,s=o.reachable?st.state:"unreachable",last=hist[hist.length-1]||{};
 const pct=is?.estimatedCloneSizeBytes?Math.min(100,100*is.clonedSizeBytes/is.estimatedCloneSizeBytes):(is?.cloneCompleted?100:0);
 const cr=avg(hist.slice(-12),"cloneRate"),eta=is&&!is.cloneCompleted&&cr>0&&is.estimatedCloneSizeBytes?(is.estimatedCloneSizeBytes-is.clonedSizeBytes)/cr:null;
 const env=o.reachable&&st.role?`<div class="card"><h3>HA role</h3><div class="big">${esc(st.role)}</div><div class="sub">instance ${esc(st.me?.instanceId)} · term ${esc(st.group?.term)} · ${esc((st.group?.members||[]).length)} members</div></div>`:"";
 const cloneFailed=s==="failed"&&!(is&&is.cloneCompleted);
 const can={start:s==="idle"||s==="finalized"||cloneFailed,pause:s==="running"&&!(is&&!is.cloneCompleted),resume:s==="paused",
  resumeF:s==="failed"&&!!(is&&is.cloneCompleted)&&!cloneErr(st),finalize:((s==="running"||s==="paused")&&!!(is&&is.completed))||(s==="finalizing"&&!st.finalization)};
 if(cfg.readOnly||locked())for(const k in can)can[k]=false;
 $("#view").innerHTML=`
 <div class="grid">
  <div class="card"><h3>State</h3><span class="badge" style="background:${COL[s]||"var(--bad)"};color:#fff">${esc(s)}</span>
   <div class="sub" style="margin-top:6px">${o.reachable?esc(s==="standby"?st.info:(st.error||st.info||"")):"last known: "+esc(st.state||"–")}</div><div class="sub">${esc(o.url)} · polled ${ago(o.lastPoll)}</div></div>
  <div class="card"><h3>Replication lag</h3><div class="big">${fmtDur(st.lagTimeSeconds)}</div><div class="sub">last op ${esc(st.lastReplicatedOpTime?.isoDate||"–")}</div></div>
  <div class="card"><h3>Events read / applied</h3><div class="big">${fmtN(st.eventsApplied)}</div><div class="sub">read ${fmtN(st.eventsRead)} · pending ${fmtN((st.eventsRead??0)-(st.eventsApplied??0))}</div></div>
  <div class="card"><h3>Apply rate</h3><div class="big">${last.applyRate!=null?fmtN(Math.round(avg(hist.slice(-6),"applyRate")))+"/s":"–"}</div><div class="sub">read ${last.readRate!=null?fmtN(Math.round(avg(hist.slice(-6),"readRate")))+"/s":"–"} · queue ${fmtN(o.metrics?.repl_event_queue_size)}</div></div>
  <div class="card"><h3>Initial clone</h3><div class="big">${is?pct.toFixed(1)+"%":"–"}</div>
   <div class="bar"><i style="width:${pct}%"></i></div><div class="sub">${is?fmtB(is.clonedSizeBytes)+" of ~"+fmtB(is.estimatedCloneSizeBytes):""} ${cr>0&&!is?.cloneCompleted?"· "+fmtB(cr)+"/s · ETA "+fmtDur(eta):""}
   ${is?(is.completed?" · sync complete":is.cloneCompleted?" · clone done, catching up":""):""}</div></div>
  ${env}
 </div>
 ${hints(o,st,is)}
 <div class="charts">
  <div class="card"><h3>Lag (s)</h3>${spark(hist,"lag","var(--warn)",fmtDur)}</div>
  <div class="card"><h3>Events applied / s</h3>${spark(hist,"applyRate","var(--ok)",x=>fmtN(Math.round(x)))}</div>
  <div class="card"><h3>Clone throughput</h3>${spark(hist,"cloneRate","var(--acc)",x=>fmtB(x)+"/s")}</div>
 </div>
 <div class="row">
  <div class="card"><h3>Controls</h3>
   <div class="btns">
    <button class="pri" id="bStart" ${can.start?"":"disabled"}>Start…</button>
    <button id="bPause" ${can.pause?"":"disabled"}>Pause</button>
    <button id="bResume" ${can.resume?"":"disabled"}>Resume</button>
    <button id="bResumeF" ${can.resumeF?"":"disabled"}>Resume from failure</button>
    <button class="dang" id="bFin" ${can.finalize?"":"disabled"}>Finalize…</button>
   </div>
   ${cfg.readOnly?`<div class="hint">Dashboard started with --read-only: controls are disabled.</div>`:locked()?`<div class="hint warn">Controls are locked: enter the dashboard token in the bar above.</div>`:""}
   <div id="startForm" style="display:none">${startForm()}</div>
   ${finTable(st)}
  </div>
  <div class="card"><h3>Raw /status</h3><pre>${esc(JSON.stringify(o.status||{},null,2))}</pre></div>
 </div>
 <div class="card" style="margin-top:12px"><h3>Action log</h3>${auditTable()}</div>`;
 $("#bStart").onclick=()=>{const f=$("#startForm");f.style.display=f.style.display==="none"?"block":"none"};
 $("#bPause").onclick=()=>act("pause");
 $("#bResume").onclick=()=>act("resume",{});
 $("#bResumeF").onclick=()=>act("resume",{fromFailure:true});
 $("#bFin").onclick=()=>{const lag=st.lagTimeSeconds??0;
  const pu=over.find(x=>x.name===cur)?.url||"";
  const ans=prompt(`Finalize replication on PCSM "${cur}" (${pu})?\n\nThis ends replication. Replicating again later means a new full clone.\nStop application writes on the source first. Current lag: ${lag}s.\n\n${s==="paused"||s==="finalizing"?"PCSM 1.0 only: if pcsm restarted since it paused, press Cancel, then Resume, then Finalize. Finalize after a restart blocks PCSM 1.0 until it is restarted.\n\n":""}To confirm, type this PCSM's dashboard label: ${cur}\n(the label is the name before "=" in --pcsm ${cur}=...; it is not a MongoDB cluster name)`);
  if(ans===null)return;if(ans.trim()===cur)act("finalize");else toast(`Finalize cancelled: you typed "${ans}", the label is "${cur}"`,1)};
 const go=$("#goStart");if(go)go.onclick=doStart;
 restoreForm(sv,can.start);const det=document.querySelector("#startForm details");if(det&&sv&&sv.det&&can.start&&sv.target===cur)det.open=true}
function avg(a,k){const v=a.map(x=>x[k]).filter(x=>x!=null);return v.length?v.reduce((p,c)=>p+c,0)/v.length:0}

const TUNE=[["cloneNumParallelCollections","int","Clone: parallel collections"],["cloneNumReadWorkers","int","Clone: read workers (total)"],
 ["cloneNumInsertWorkers","int","Clone: insert workers (total)"],["cloneSegmentSize","str","Clone: segment size (e.g. 500MB)"],
 ["cloneReadBatchSize","str","Clone: read batch size (min 16MiB)"],["replNumWorkers","int","Repl: workers"],
 ["replChangeStreamBatchSize","int","Repl: change stream batch size"],["replBulkOpsSize","int","Repl: max ops per bulk"],
 ["replWorkerFlushInterval","str","Repl: worker flush interval (e.g. 500ms)"],
 ["targetWriteConcern","wc","Target write concern: majority or a number (PCSM 1.1+)"],["cloneSkipPresplit","bool","Skip chunk pre-split on sharded target (PCSM 1.1+)"]];
function startForm(){return`<div class="two"><div><label>Include namespaces (one per line, db.coll or db.*)</label><textarea id="inc"></textarea></div>
 <div><label>Exclude namespaces</label><textarea id="exc"></textarea></div></div>
 <label><input type="checkbox" id="pois" style="width:auto"> Pause after initial sync</label>
 <details><summary>Tuning (PCSM 0.8+; empty = server default)</summary><div class="two">${TUNE.map(t=>t[1]==="bool"?`<div><label><input type="checkbox" style="width:auto" data-k="${t[0]}" data-t="bool"> ${t[2]}</label></div>`:`<div><label>${t[2]}</label><input data-k="${t[0]}" data-t="${t[1]}"></div>`).join("")}</div>
 <div class="sub" style="margin-top:6px">PCSM 0.7 accepts these fields but silently ignores them (they take effect from 0.8); the last two need 1.1 (1.0 and older accept them but silently ignore them). Options apply only to this run.</div></details>
 <div style="margin-top:10px"><button class="pri" id="goStart">Start replication</button></div>`}
function doStart(){const lines=id=>$(id).value.split(/[\n,]/).map(x=>x.trim()).filter(Boolean);
 const b={};const inc=lines("#inc"),exc=lines("#exc");if(inc.length)b.includeNamespaces=inc;if(exc.length)b.excludeNamespaces=exc;
 if($("#pois").checked)b.pauseOnInitialSync=true;
 for(const e of document.querySelectorAll("[data-k]")){if(e.dataset.t==="bool"){if(e.checked)b[e.dataset.k]=true;continue}const v=e.value.trim();if(!v)continue;
  if(e.dataset.t==="wc"&&!(v==="majority"||/^[1-9][0-9]{0,8}$/.test(v))){toast("targetWriteConcern must be majority or a positive number",1);return}
  if(e.dataset.t==="int"){const n=/^[1-9][0-9]*$/.test(v)?Number(v):0;if(!(n>0&&n<=2147483647)){toast(e.dataset.k+" must be a positive integer",1);return}b[e.dataset.k]=n}else b[e.dataset.k]=v}
 if(confirm(`Start replication on ${cur}${over.find(x=>x.name===cur)?.status?.state!=="idle"?" (FULL RE-CLONE)":""}?\n\nTarget collections in scope that exist with the same names are DROPPED and re-cloned.\n\nRequest:\n\n${JSON.stringify(b,null,2)}`))act("start",b)}
function finTable(st){const f=st.finalization;if(!f)return"";const u=f.unsuccessfulIndexes||[];
 return`<h3 style="margin-top:14px">Finalization</h3><div class="sub">started ${esc(f.startedAt||"–")} · completed ${esc(f.completedAt||(f.completed?"yes":"in progress"))}</div>
 ${u.length?`<table><tr><th>Namespace</th><th>Index</th><th>Type</th><th>Keys</th><th>Reason</th></tr>${u.map(i=>`<tr><td>${esc(i.namespace)}</td><td>${esc(i.indexName)}</td><td>${esc(i.type)}</td><td class="mono">${esc(JSON.stringify(i.keys))}</td><td>${esc(i.reason)}</td></tr>`).join("")}</table>`:""}`}
function auditTable(){const r=auditRows.filter(a=>a.target===cur).slice(-15).reverse();if(!r.length)return`<div class="sub">No actions yet.</div>`;
 return`<table><tr><th>When</th><th>Action</th><th>From</th><th>Result</th><th>Body</th></tr>${r.map(a=>`<tr><td>${N(a.t)!=null?new Date(a.t*1000).toLocaleString():"–"}</td><td>${esc(a.action)}</td><td>${esc(a.client)}</td>
 <td style="color:${a.ok?"var(--ok)":"var(--bad)"}">${a.ok?"ok":esc(a.error||"failed")}</td><td class="mono">${esc(JSON.stringify(a.body))}</td></tr>`).join("")}</table>`}

async function act(action,body){const tgt=cur;try{const r=await fetch(`/api/t/${encodeURIComponent(tgt)}/${action}`,{method:"POST",
 headers:{"Content-Type":"application/json","X-Dashboard-Token":tok},body:JSON.stringify(body||{})});
 const res=await r.json();if(r.status===401){tok="";unlocked=false;authBar()}if(res.ok){toast(`${action}: ok`);if(action==="start")formReset=true;
 if(action==="resume")setTimeout(async()=>{const o=(await j("/api/overview")).find(x=>x.name===tgt);
  if(o&&o.status&&o.status.state==="failed")toast(`${tgt}: resume was accepted, but PCSM failed again: ${str(o.status.error||o.status.info)}`,1)},2500)}else toast(`${action} failed: ${str(res.error||r.status)}${res.message?" - "+str(res.message):""}`,1)}catch(e){toast(String(e),1)}
 setTimeout(refresh,700)}

async function loadHist(){const c=cur;if(!c)return;const h=await j(`/api/t/${encodeURIComponent(c)}/history`);if(c===cur)hist=h}
async function refresh(){try{over=await j("/api/overview");auditRows=await j("/api/audit");if(!cur&&over.length)cur=over[0].name;await loadHist();
 $("#poll").textContent="updated "+new Date().toLocaleTimeString();
 if(!document.activeElement||!["INPUT","TEXTAREA"].includes(document.activeElement.tagName)||$("#startForm")?.style.display==="none")render();else tabs()}
 catch(e){$("#poll").textContent="dashboard offline"}}
(async function boot(){try{cfg=await j("/api/config")}catch(e){$("#poll").textContent="dashboard offline, retrying";setTimeout(boot,5000);return}authBar();refresh();setInterval(refresh,5000)})();
</script></body></html>"""

_script = re.search(r"<script>(.*?)</script>", PAGE, re.S).group(1)
CSP = ("default-src 'none'; script-src 'sha256-%s'; style-src 'unsafe-inline'; connect-src 'self'; "
       "img-src data:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
       % base64.b64encode(hashlib.sha256(_script.encode()).digest()).decode())


def main():
    ap = argparse.ArgumentParser(description="Web dashboard for Percona ClusterSync for MongoDB", allow_abbrev=False)
    ap.add_argument("--pcsm", action="append", metavar="NAME=URL",
                    help="PCSM HTTP API to watch, e.g. prod=http://10.0.0.5:2242 (repeatable). "
                         "Default: local=http://localhost:2242")
    ap.add_argument("--listen", default="127.0.0.1:8080", help="address:port for the dashboard (default 127.0.0.1:8080)")
    ap.add_argument("--interval", type=float, default=5.0, help="poll interval in seconds (default 5)")
    ap.add_argument("--token", default=os.environ.get("PCSM_DASHBOARD_TOKEN", ""),
                    help="require this token for control actions (or env PCSM_DASHBOARD_TOKEN)")
    ap.add_argument("--generate-token", action="store_true",
                    help="create a random token for control actions and print it once at startup")
    ap.add_argument("--read-only", action="store_true", help="monitor only, refuse all control actions")
    ap.add_argument("--allow-host", action="append", default=[], metavar="NAME",
                    help="extra host name/IP the browser uses to reach the dashboard (repeatable); "
                         "localhost, 127.0.0.1, ::1 and the --listen address are always allowed")
    ap.add_argument("--insecure-no-token", action="store_true",
                    help="allow controls on a non-loopback --listen address without --token (not recommended)")
    ap.add_argument("--audit-log", default="pcsm-dashboard-audit.jsonl", help="file for the action log ('' to disable)")
    a = ap.parse_args()

    token_src = "--token" if any(x == "--token" or x.startswith("--token=") for x in sys.argv) else (
        "PCSM_DASHBOARD_TOKEN" if a.token else "")
    if a.generate_token:
        if a.token:
            sys.exit("use either --generate-token or --token / PCSM_DASHBOARD_TOKEN, not both")
        a.token, token_src = secrets.token_urlsafe(18), "generated"
    if a.token and not re.match(r"^[\x21-\x7e]+$", a.token):
        sys.exit("the token must be printable ASCII without spaces")
    targets = collections.OrderedDict()
    for spec in a.pcsm or ["local=http://localhost:2242"]:
        name, sep, url = spec.partition("=")
        if not sep:
            name, url = re.sub(r"^https?://", "", spec), spec
        if not re.match(r"^[A-Za-z0-9._:-]+$", name):
            sys.exit("bad target name: %r" % name)
        if not url.startswith(("http://", "https://")):
            url = "http://" + url
        try:
            u = urllib.parse.urlsplit(url)
            ok = (u.scheme in ("http", "https") and u.hostname and "@" not in u.netloc
                  and not re.search(r"\s", url) and "://" not in url[len(u.scheme) + 3:])
            u.port  # raises ValueError for a bad port
        except ValueError:
            ok = False
        if not ok:
            sys.exit("bad PCSM URL in --pcsm %s (expected http://host:port; PCSM has no login, so no user:password@)" % spec)
        if name in targets:
            sys.exit("duplicate --pcsm name: %s" % name)
        targets[name] = Target(name, url)

    if not 0.5 <= a.interval <= 3600:  # also rejects nan and inf
        sys.exit("--interval must be between 0.5 and 3600 seconds")
    host, _, port = a.listen.rpartition(":")
    host = host.strip("[]")
    if not host or not port.isdigit() or not 0 < int(port) < 65536:
        sys.exit("--listen must be ADDRESS:PORT, e.g. 127.0.0.1:8080 or 0.0.0.0:8080 (got %r)" % a.listen)
    loopback = host in ("127.0.0.1", "localhost", "::1")
    if not loopback and not a.token and not a.read_only:
        if not a.insecure_no_token:
            sys.exit("refusing to listen on %s with controls enabled and no --token: anyone who can reach "
                     "this port could pause or finalize replication. Use --token, --read-only, or "
                     "--insecure-no-token." % a.listen)
        print("WARNING: controls enabled on %s without a token." % a.listen, file=sys.stderr)
    if a.token and len(a.token) < 16:
        print("WARNING: the token is shorter than 16 characters; prefer --generate-token.", file=sys.stderr)
    if not loopback and a.token:
        print("NOTE: the dashboard has no TLS; the token crosses the network in clear text. "
              "Prefer an SSH tunnel or a TLS reverse proxy.", file=sys.stderr)
    allowed = {"localhost", "127.0.0.1", "::1"} | ({host.lower()} if host and host not in ("0.0.0.0", "::") else set())
    allowed |= {(h.lower()[1:h.find("]")] if h.startswith("[") and "]" in h else
                 h.lower().rsplit(":", 1)[0] if h.count(":") == 1 else h.lower().strip("[]")) for h in a.allow_host}

    try:
        audit = Audit(a.audit_log)
    except OSError as e:
        sys.exit("cannot use audit log %s: %s" % (a.audit_log, e.strerror or e))
    threading.Thread(target=poller, args=(targets, a.interval), daemon=True).start()
    if ":" in host:
        Server.address_family = socket.AF_INET6
    try:
        srv = Server((host, int(port)),
                                  make_handler(targets, audit, a.token, a.read_only, allowed))
    except OSError as e:
        sys.exit("cannot listen on %s: %s. Is another dashboard still running (check for a job suspended "
                 "with Ctrl+Z: run 'jobs')? Or pick another port with --listen 127.0.0.1:<port>." % (a.listen, e.strerror))
    if a.read_only:
        print("Mode: read-only (control actions disabled)", flush=True)
    elif a.token and token_src == "generated":
        print("Control token (shown once, share only with operators): %s" % a.token, flush=True)
    elif a.token:
        print("Control actions need the token set via %s" % token_src, flush=True)
    else:
        print("Control actions are open to anyone who can open this page (no token set)", flush=True)
    print("PCSM Dashboard on http://%s  watching: %s" % (a.listen, ", ".join(
        "%s=%s" % (t.name, t.url) for t in targets.values())), flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
