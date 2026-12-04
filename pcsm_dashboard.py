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
import signal
import json
import math
import os
import re
import socket
import stat
import subprocess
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
        self.log = None             # LogSource, when --pcsm-log is given

    def snapshot(self):
        with self.lock:
            return {
                "name": self.name, "url": self.url, "reachable": self.reachable,
                "error": self.error, "lastPoll": self.last_poll,
                "status": self.status, "metrics": self.metrics,
                "logSource": self.log.spec if self.log else None,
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


LOG_LINES = 2000        # PCSM log lines kept per target
LOG_LINE_MAX = 4096     # longer lines are cut
LOG_FIRST = 500         # lines read back when the dashboard starts
_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
_URI_CRED = re.compile(r"(mongodb(?:\+srv)?://)[^@/\s\"']+@", re.I)
_CONSOLE = re.compile(r"^(\d{4}-\d\d-\d\dT\S+)\s+(TRC|DBG|INF|WRN|ERR|FTL|PNC)\s+(.*)$", re.S)
_LEVELS = {"trace": "TRC", "debug": "DBG", "info": "INF", "warn": "WRN", "warning": "WRN",
           "error": "ERR", "fatal": "FTL", "panic": "PNC"}
_JOURNAL_PRIO = {0: "FTL", 1: "FTL", 2: "FTL", 3: "ERR", 4: "WRN", 5: "INF", 6: "INF", 7: "DBG"}


def log_entry(raw, prio=None):
    """One PCSM log line (console or --log-json format) -> {"t", "l", "m"}; passwords in URIs are masked."""
    s = _ANSI.sub("", raw).replace("\r", "").rstrip("\n")
    t, lvl, msg = "", "", s
    if s.startswith("{"):
        try:
            d = loads(s)
        except ValueError:
            d = None
        if isinstance(d, dict):
            t = text(d.pop("time", ""), 40)
            lvl = _LEVELS.get(str(d.pop("level", "")).lower(), "")
            msg = text(d.pop("message", ""), LOG_LINE_MAX)
            extra = " ".join("%s=%s" % (k, text(v, 300)) for k, v in d.items())
            msg = (msg + " " + extra).strip()
    else:
        m = _CONSOLE.match(s)
        if m:
            t, lvl, msg = m.groups()
    if not lvl:
        if prio is not None:
            lvl = _JOURNAL_PRIO.get(prio, "")
        elif re.match(r"^(Error|panic):", msg):
            lvl = "ERR"
    msg = _URI_CRED.sub(r"\1***@", msg)
    if len(msg) > LOG_LINE_MAX:
        msg = msg[:LOG_LINE_MAX] + "…"
    return {"t": t, "l": lvl, "m": msg}


class LogSource:
    """Follows one PCSM's log: docker:CONTAINER, journal:UNIT or file:PATH (fixed at startup, never from a request)."""

    def __init__(self, spec):
        kind, _, arg = spec.partition(":")
        if kind not in ("docker", "journal", "file") or not arg:
            raise ValueError("log source must be docker:CONTAINER, journal:UNIT or file:PATH (got %r)" % spec)
        if kind in ("docker", "journal") and not re.match(r"^[A-Za-z0-9][A-Za-z0-9_.@:-]*$", arg):
            raise ValueError("bad %s name %r" % (kind, arg))
        self.spec, self.kind, self.arg = spec, kind, arg
        self.lock = threading.Lock()
        self.lines = collections.deque(maxlen=LOG_LINES)
        self.seq = 0
        self.state = "starting"
        self.cursor = None   # docker: last timestamp; journal: last __CURSOR
        self.proc = None

    def add(self, raw, prio=None):
        e = log_entry(raw, prio)
        with self.lock:
            self.seq += 1
            e["s"] = self.seq
            self.lines.append(e)
            self.state = "ok"

    def set_state(self, s):
        with self.lock:
            self.state = s

    def since(self, after):
        with self.lock:
            return {"source": self.spec, "state": self.state, "last": self.seq,
                    "lines": [e for e in self.lines if e["s"] > after]}

    def run(self):
        while True:
            try:
                self._file() if self.kind == "file" else self._command()
            except Exception as e:  # keep following; show the reason in the page
                self.set_state("error: %s" % e)
            if not (self.kind == "file" and self.cursor == -1):  # a rotated file is reopened at once
                time.sleep(5)

    def _command(self):
        if self.kind == "docker":
            cmd = ["docker", "logs", "--follow", "--timestamps"]
            cmd += ["--since", self.cursor] if self.cursor else ["--tail", str(LOG_FIRST)]
            cmd.append(self.arg)
        else:
            cmd = ["journalctl", "--unit", self.arg, "--follow", "--output", "json", "--no-pager"]
            cmd += ["--after-cursor", self.cursor] if self.cursor else ["--lines", str(LOG_FIRST)]
        try:
            p = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        except OSError as e:
            raise OSError("cannot run %s: %s" % (cmd[0], e.strerror or e))
        self.proc, tail = p, collections.deque(maxlen=3)
        for raw in iter(lambda: p.stdout.readline(LOG_LINE_MAX * 2), b""):  # bounded read per line
            raw = raw.decode("utf-8", "replace")
            if self.kind == "docker":
                ts, sp, rest = raw.partition(" ")
                if sp and re.match(r"^\d{4}-\d\d-\d\dT[\d:.]+Z$", ts):
                    if self.cursor and ts <= self.cursor:
                        continue  # already shown before docker logs was restarted
                    self.cursor = ts
                    self.add(rest)
                else:
                    tail.append(raw.strip())  # docker's own error, e.g. "No such container"
            else:
                try:
                    d = loads(raw)
                except ValueError:
                    tail.append(raw.strip())
                    continue
                if not isinstance(d, dict):
                    continue
                self.cursor = d.get("__CURSOR") if isinstance(d.get("__CURSOR"), str) else self.cursor
                m = d.get("MESSAGE")
                if isinstance(m, list):  # journald sends non-UTF-8 messages as byte arrays
                    m = bytes(x for x in m if isinstance(x, int) and 0 <= x < 256).decode("utf-8", "replace")
                try:
                    prio = int(d.get("PRIORITY"))
                except (TypeError, ValueError):
                    prio = None
                if isinstance(m, str):
                    self.add(m, prio)
        code = p.wait()
        why = " / ".join(x for x in tail if x) or "exit code %s" % code
        if self.kind == "docker" and code == 0:
            self.set_state("container stopped; waiting for it to start again")
        else:
            self.set_state("error: %s ended: %s" % (cmd[0], why[:300]))

    def _file(self):
        try:
            f = open(self.arg, "rb")
        except OSError as e:
            raise OSError("cannot open %s: %s" % (self.arg, e.strerror or e))
        with f:
            ino = os.fstat(f.fileno()).st_ino
            if self.cursor is None:  # first open: show only the end of the file
                f.seek(0, os.SEEK_END)
                f.seek(max(0, f.tell() - LOG_FIRST * 300))
                if f.tell():
                    f.readline()  # drop the partial first line
            elif self.cursor == ino:
                f.seek(0, os.SEEK_END)
            self.cursor = ino
            self.set_state("ok")
            buf = b""
            while True:
                chunk = f.read(65536)
                if chunk:
                    buf += chunk
                    *full, buf = buf.split(b"\n")
                    for raw in full:
                        self.add(raw[:LOG_LINE_MAX * 2].decode("utf-8", "replace"))
                    if len(buf) > LOG_LINE_MAX * 2:
                        self.add(buf.decode("utf-8", "replace"))
                        buf = b""
                    continue
                time.sleep(1)
                try:
                    st = os.stat(self.arg)
                except OSError:
                    continue  # being rotated
                if st.st_ino != ino:
                    self.cursor = -1  # rotated: read the new file from its start
                    return
                if st.st_size < f.tell():
                    f.seek(0)  # truncated (copytruncate)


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
            m = re.match(r"^/api/t/([^/]+)/logs$", p)
            if m and m.group(1) in targets:
                t = targets[m.group(1)]
                if not t.log:
                    return self.send(200, {"source": None, "state": "not configured", "last": 0, "lines": []})
                q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                try:
                    after = int(q.get("after", ["0"])[0])
                except ValueError:
                    after = 0
                return self.send(200, t.log.since(after))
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
:root{color-scheme:dark;--bg:#0a0e13;--bg2:#0e131a;--panel:#121820;--panel2:#18202a;--line:#232d39;--line2:#2e3a48;--fg:#e8eef5;--mut:#8796a8;
--acc:#4c9dff;--acc2:#7c5cff;--ok:#2fbf71;--warn:#e3a008;--bad:#f0564a;--pause:#a78bfa;--shadow:0 1px 2px rgba(0,0,0,.4),0 8px 24px rgba(0,0,0,.25);
--glow:radial-gradient(1200px 500px at 10% -10%,rgba(76,157,255,.12),transparent 60%),radial-gradient(900px 400px at 100% 0,rgba(124,92,255,.10),transparent 60%)}
@media (prefers-color-scheme:light){:root:not([data-theme=dark]){color-scheme:light;--bg:#f3f5f9;--bg2:#eef1f6;--panel:#fff;--panel2:#f7f9fc;--line:#e1e6ee;--line2:#cfd7e2;--fg:#17202b;--mut:#5d6b7c;
--acc:#2563eb;--acc2:#7c3aed;--ok:#16a34a;--warn:#c27c00;--bad:#dc2626;--pause:#7c3aed;--shadow:0 1px 2px rgba(16,24,40,.05),0 6px 18px rgba(16,24,40,.06);
--glow:radial-gradient(1200px 500px at 10% -10%,rgba(37,99,235,.07),transparent 60%),radial-gradient(900px 400px at 100% 0,rgba(124,58,237,.06),transparent 60%)}}
:root[data-theme=light]{color-scheme:light;--bg:#f3f5f9;--bg2:#eef1f6;--panel:#fff;--panel2:#f7f9fc;--line:#e1e6ee;--line2:#cfd7e2;--fg:#17202b;--mut:#5d6b7c;
--acc:#2563eb;--acc2:#7c3aed;--ok:#16a34a;--warn:#c27c00;--bad:#dc2626;--pause:#7c3aed;--shadow:0 1px 2px rgba(16,24,40,.05),0 6px 18px rgba(16,24,40,.06);
--glow:radial-gradient(1200px 500px at 10% -10%,rgba(37,99,235,.07),transparent 60%),radial-gradient(900px 400px at 100% 0,rgba(124,58,237,.06),transparent 60%)}
*{box-sizing:border-box}
body{margin:0;font:14px/1.5 Inter,ui-sans-serif,system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;background:var(--glow),var(--bg);background-attachment:fixed;color:var(--fg);-webkit-font-smoothing:antialiased;min-height:100vh}
svg.i{width:16px;height:16px;fill:none;stroke:currentColor;stroke-width:2;stroke-linecap:round;stroke-linejoin:round;flex:none}
header{position:sticky;top:0;z-index:20;display:flex;align-items:center;gap:14px;padding:12px 24px;border-bottom:1px solid var(--line);
 background:color-mix(in srgb,var(--panel) 82%,transparent);backdrop-filter:saturate(1.4) blur(12px)}
.logo{width:34px;height:34px;border-radius:10px;display:grid;place-items:center;color:#fff;background:linear-gradient(135deg,var(--acc),var(--acc2));box-shadow:0 4px 14px color-mix(in srgb,var(--acc) 40%,transparent)}
.logo svg.i{width:19px;height:19px}
header h1{font-size:16px;margin:0;letter-spacing:-.01em}header .sp{flex:1}header small{color:var(--mut)}
.live{display:flex;align-items:center;gap:8px;color:var(--mut);font-size:12px;padding:5px 10px;border:1px solid var(--line);border-radius:999px;background:var(--panel)}
.live i{width:7px;height:7px;border-radius:50%;background:var(--ok);box-shadow:0 0 0 0 var(--ok);animation:pulse 2s infinite}
.live.off i{background:var(--bad);animation:none}
@keyframes pulse{0%{box-shadow:0 0 0 0 color-mix(in srgb,var(--ok) 60%,transparent)}70%{box-shadow:0 0 0 7px transparent}100%{box-shadow:0 0 0 0 transparent}}
.iconbtn{display:grid;place-items:center;width:34px;height:34px;padding:0;border-radius:10px}
main{padding:20px 24px 40px;max-width:1440px;margin:auto}
.tabs{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:16px}
.tab{padding:8px 14px;border:1px solid var(--line);border-radius:12px;background:var(--panel);cursor:pointer;display:flex;gap:10px;align-items:center;color:var(--fg);
 transition:border-color .15s,transform .15s,box-shadow .15s;box-shadow:var(--shadow)}
.tab:hover{border-color:var(--line2);transform:translateY(-1px)}
.tab.on{border-color:var(--acc);box-shadow:0 0 0 3px color-mix(in srgb,var(--acc) 22%,transparent),var(--shadow)}
.tab b{font-weight:600}.tab small{color:var(--mut);font-size:12px}
.dot{width:9px;height:9px;border-radius:50%;background:var(--mut);display:inline-block;flex:none}
.dot.run{animation:pulse 2s infinite}
.card{background:var(--panel);border:1px solid var(--line);border-radius:16px;padding:16px 18px;box-shadow:var(--shadow);min-width:0}
.card h3{margin:0 0 8px;font-size:11.5px;font-weight:600;color:var(--mut);text-transform:uppercase;letter-spacing:.07em;display:flex;align-items:center;gap:7px}
.hero{display:grid;grid-template-columns:minmax(240px,1fr) 2.4fr;gap:20px;align-items:center;position:relative;overflow:hidden}
.hero:before{content:"";position:absolute;inset:0 auto 0 0;width:4px;background:var(--sc,var(--mut))}
@media (max-width:900px){.hero{grid-template-columns:1fr}}
.badge{display:inline-flex;align-items:center;gap:8px;padding:5px 14px 5px 11px;border-radius:999px;font-weight:700;font-size:13px;letter-spacing:.06em;text-transform:uppercase;
 color:var(--sc);background:color-mix(in srgb,var(--sc) 14%,transparent);border:1px solid color-mix(in srgb,var(--sc) 35%,transparent)}
.badge i{width:8px;height:8px;border-radius:50%;background:var(--sc)}
.steps{display:flex;align-items:flex-start;counter-reset:s}
.step{flex:1;position:relative;text-align:center;font-size:12px;color:var(--mut);padding-top:34px;min-width:0}
.step:before{content:"";position:absolute;top:13px;left:-50%;right:50%;height:2px;background:var(--line2)}
.step:first-child:before{display:none}
.step i{position:absolute;top:0;left:50%;transform:translateX(-50%);width:28px;height:28px;border-radius:50%;display:grid;place-items:center;
 background:var(--panel2);border:2px solid var(--line2);font-style:normal;font-size:11px;font-weight:700;color:var(--mut);z-index:1}
.step.done{color:var(--fg)}.step.done:before,.step.cur:before{background:var(--acc)}
.step.done i{background:var(--acc);border-color:var(--acc);color:#fff}
.step.cur{color:var(--fg);font-weight:600}.step.cur i{border-color:var(--sc,var(--acc));color:var(--sc,var(--acc));box-shadow:0 0 0 5px color-mix(in srgb,var(--sc,var(--acc)) 18%,transparent)}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:14px;margin-top:14px}
.kpi .big{font-size:28px;font-weight:700;letter-spacing:-.02em;font-variant-numeric:tabular-nums;line-height:1.15;margin:2px 0 4px}
.kpi h3 .ic{width:24px;height:24px;border-radius:7px;display:grid;place-items:center;color:var(--kc,var(--acc));background:color-mix(in srgb,var(--kc,var(--acc)) 14%,transparent)}
.kpi h3 .ic svg.i{width:14px;height:14px}
.sub{color:var(--mut);font-size:12.5px}
.row{display:grid;grid-template-columns:1.6fr 1fr;gap:14px;margin-top:14px;align-items:start}
@media (max-width:1000px){.row{grid-template-columns:1fr}}
.bar{height:8px;background:var(--line);border-radius:99px;overflow:hidden;margin:10px 0 6px}
.bar>i{display:block;height:100%;border-radius:99px;background:linear-gradient(90deg,var(--acc),var(--acc2));transition:width .6s ease}
.bar.live>i{background-image:linear-gradient(90deg,var(--acc),var(--acc2)),repeating-linear-gradient(45deg,rgba(255,255,255,.18) 0 8px,transparent 8px 16px);background-blend-mode:overlay}
.charts{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:14px;margin-top:14px}
.chart{position:relative;height:150px;margin:6px 0 0 0;cursor:crosshair}
.chart svg{position:absolute;inset:0;width:100%;height:100%;overflow:visible}
.chart .yl{position:absolute;right:0;transform:translateY(-2px);font-size:10.5px;color:var(--mut);background:color-mix(in srgb,var(--panel) 85%,transparent);padding:0 4px;border-radius:4px;pointer-events:none}
.chart .cur{position:absolute;top:0;bottom:0;width:1px;background:var(--line2);display:none;pointer-events:none}
.chart .pt{position:absolute;width:10px;height:10px;margin:-5px 0 0 -5px;border-radius:50%;background:var(--panel);border:2px solid var(--c);display:none;pointer-events:none}
.chart.hov .cur,.chart.hov .pt{display:block}
.chart.empty{display:grid;place-items:center;color:var(--mut);font-size:13px;border:1px dashed var(--line2);border-radius:10px;cursor:default}
.xl{display:flex;justify-content:space-between;font-size:10.5px;color:var(--mut);margin-top:6px}
.tip{position:fixed;z-index:50;pointer-events:none;padding:6px 10px;border-radius:8px;background:var(--fg);color:var(--bg);font-size:12px;font-weight:600;display:none;white-space:nowrap;box-shadow:var(--shadow)}
.tip small{font-weight:400;opacity:.75;margin-left:6px}
.btns{display:flex;flex-wrap:wrap;gap:10px}
button{font:inherit;font-weight:500;display:inline-flex;align-items:center;gap:8px;padding:8px 15px;border-radius:10px;border:1px solid var(--line2);background:var(--panel2);color:var(--fg);cursor:pointer;
 transition:background .15s,border-color .15s,transform .1s,box-shadow .15s}
button:hover:not(:disabled){border-color:var(--acc);box-shadow:0 0 0 3px color-mix(in srgb,var(--acc) 15%,transparent)}
button:active:not(:disabled){transform:translateY(1px)}
button:focus-visible,input:focus-visible,textarea:focus-visible,.tab:focus-visible{outline:2px solid var(--acc);outline-offset:2px}
button:disabled{opacity:.38;cursor:not-allowed}
button.pri{background:linear-gradient(135deg,var(--acc),var(--acc2));border-color:transparent;color:#fff}
button.dang{border-color:color-mix(in srgb,var(--bad) 55%,transparent);color:var(--bad);background:color-mix(in srgb,var(--bad) 7%,var(--panel2))}
label{display:block;font-size:12px;color:var(--mut);margin:10px 0 4px;font-weight:500}
input,textarea{width:100%;font:inherit;padding:8px 10px;border-radius:10px;border:1px solid var(--line2);background:var(--bg2);color:var(--fg);transition:border-color .15s,box-shadow .15s}
input:focus,textarea:focus{outline:none;border-color:var(--acc);box-shadow:0 0 0 3px color-mix(in srgb,var(--acc) 18%,transparent)}
input[type=checkbox]{width:auto;accent-color:var(--acc);margin-right:6px}
textarea{min-height:64px;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px}
.two{display:grid;grid-template-columns:1fr 1fr;gap:10px}@media (max-width:700px){.two{grid-template-columns:1fr}}
#startForm{margin-top:14px;padding:14px 16px;border:1px solid var(--line);border-radius:12px;background:var(--panel2)}
details summary{cursor:pointer;color:var(--acc);margin-top:12px;font-weight:500}
table{width:100%;border-collapse:separate;border-spacing:0;font-size:12.5px}td,th{text-align:left;padding:8px 10px;border-bottom:1px solid var(--line)}
th{color:var(--mut);font-weight:600;font-size:11px;text-transform:uppercase;letter-spacing:.05em;background:var(--panel2)}
th:first-child{border-top-left-radius:8px}th:last-child{border-top-right-radius:8px}tr:last-child td{border-bottom:none}
tbody tr:hover td{background:var(--panel2)}
.pill{display:inline-block;padding:1px 9px;border-radius:999px;font-size:11.5px;font-weight:600}
.pill.ok{color:var(--ok);background:color-mix(in srgb,var(--ok) 14%,transparent)}.pill.bad{color:var(--bad);background:color-mix(in srgb,var(--bad) 14%,transparent)}
pre{background:var(--bg2);border:1px solid var(--line);border-radius:10px;padding:12px;overflow:auto;max-height:360px;font-size:12px;margin:0;line-height:1.55}
.auth{display:flex;align-items:center;gap:12px;flex-wrap:wrap;padding:12px 16px;margin-bottom:16px;border-radius:14px;border:1px solid color-mix(in srgb,var(--warn) 50%,transparent);
 background:color-mix(in srgb,var(--warn) 8%,var(--panel));box-shadow:var(--shadow)}
.auth.ok{border-color:color-mix(in srgb,var(--ok) 50%,transparent);background:color-mix(in srgb,var(--ok) 8%,var(--panel))}.auth input{width:240px}.auth .sub{flex-basis:100%}
.hint{display:flex;gap:10px;align-items:flex-start;border:1px solid color-mix(in srgb,var(--hc) 35%,transparent);background:color-mix(in srgb,var(--hc) 8%,var(--panel));
 padding:10px 14px;margin-top:14px;border-radius:12px;font-size:13.5px;--hc:var(--acc)}
.hint .hi{flex:none;width:22px;height:22px;border-radius:50%;display:grid;place-items:center;color:#fff;background:var(--hc);margin-top:1px}
.hint .hi svg.i{width:13px;height:13px;stroke-width:2.6}
.hint.warn{--hc:var(--warn)}.hint.bad{--hc:var(--bad)}.hint.ok{--hc:var(--ok)}
.toast{position:fixed;right:20px;bottom:20px;z-index:60;padding:12px 16px 12px 14px;border-radius:12px;background:var(--panel);border:1px solid var(--line);border-left:4px solid var(--ok);
 max-width:480px;display:none;box-shadow:0 10px 30px rgba(0,0,0,.3);animation:tin .25s ease}
@keyframes tin{from{transform:translateY(12px);opacity:0}to{transform:none;opacity:1}}
.mono{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px}
.log{background:var(--bg2);border:1px solid var(--line);border-radius:10px;padding:8px 0;overflow:auto;height:340px;resize:vertical;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;line-height:1.5}
.ll{padding:0 12px;white-space:pre-wrap;word-break:break-word}.ll:hover{background:var(--panel2)}
.ll .lt{color:var(--mut);margin-right:8px}.ll .lv{display:inline-block;width:3.2em;font-weight:700;color:var(--mut)}
.ll.L-WRN .lv{color:var(--warn)}.ll.L-ERR,.ll.L-FTL,.ll.L-PNC{background:color-mix(in srgb,var(--bad) 8%,transparent)}.ll.L-ERR .lv,.ll.L-FTL .lv,.ll.L-PNC .lv{color:var(--bad)}.ll.L-INF .lv{color:var(--ok)}
.logbar{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:8px}.logbar input[type=search]{flex:1;min-width:160px}.logbar select{font:inherit;padding:8px 10px;border-radius:10px;border:1px solid var(--line2);background:var(--bg2);color:var(--fg)}.logbar label{white-space:nowrap}
.copy{margin-left:auto;padding:3px 9px;font-size:11px;border-radius:7px;text-transform:none;letter-spacing:0}
footer{text-align:center;color:var(--mut);font-size:12px;padding:0 0 24px}
@media (prefers-reduced-motion:reduce){*{animation:none!important;transition:none!important}}
</style></head><body>
<header><div class="logo"><svg class="i" viewBox="0 0 24 24"><path d="M4 10a8 8 0 0 1 14-4.5L20 7.5"/><path d="M20 3v4.5h-4.5"/><path d="M20 14a8 8 0 0 1-14 4.5L4 16.5"/><path d="M4 21v-4.5h4.5"/></svg></div>
<div><h1>PCSM Dashboard</h1><small id="sub">Percona ClusterSync for MongoDB</small></div><span class="sp"></span>
<div class="live" id="live"><i></i><span id="poll"></span></div>
<button class="iconbtn" id="theme" title="Theme: auto" aria-label="Switch colour theme"></button>
</header>
<main>
<div class="tabs" id="tabs"></div>
<div class="auth" id="auth" style="display:none"></div>
<div id="view"></div>
<div id="logs"></div>
</main>
<footer>Community project · not an official Percona product</footer>
<div class="toast" id="toast" role="status" aria-live="polite"></div>
<div class="tip" id="tip"></div>
<script>
const $=s=>document.querySelector(s);
// str(): never throws, whatever the server sent (e.g. an object with a "toString" key)
const str=x=>{if(x==null)return"";if(typeof x!=="object")return String(x);try{return JSON.stringify(x)}catch(e){return"?"}};
const esc=s=>str(s).replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const IC={state:'<path d="M3 12h4l3-8 4 16 3-8h4"/>',lag:'<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
 ev:'<path d="M4 7h16M4 12h16M4 17h10"/>',rate:'<path d="M13 3 5 14h6l-1 7 8-11h-6z"/>',clone:'<rect x="8" y="8" width="12" height="12" rx="2"/><path d="M16 8V5a1 1 0 0 0-1-1H5a1 1 0 0 0-1 1v10a1 1 0 0 0 1 1h3"/>',
 ha:'<path d="M12 3l8 3v6c0 4.5-3.4 8.3-8 9-4.6-.7-8-4.5-8-9V6z"/>',play:'<path d="M7 4l13 8-13 8z"/>',pause:'<path d="M8 5v14M16 5v14"/>',
 retry:'<path d="M4 12a8 8 0 1 0 3-6.2"/><path d="M4 4v5h5"/>',flag:'<path d="M5 21V4h11l-2 4 2 4H5"/>',lock:'<rect x="5" y="11" width="14" height="10" rx="2"/><path d="M8 11V7a4 4 0 0 1 8 0v4"/>',
 unlock:'<rect x="5" y="11" width="14" height="10" rx="2"/><path d="M8 11V7a4 4 0 0 1 7.5-2"/>',chart:'<path d="M4 19V5M4 19h16"/><path d="M7 15l4-4 3 3 5-6"/>',
 code:'<path d="M8 8l-4 4 4 4M16 8l4 4-4 4"/>',list:'<path d="M9 6h11M9 12h11M9 18h11M4 6h.01M4 12h.01M4 18h.01"/>',ctl:'<path d="M4 6h10M18 6h2M4 12h4M12 12h8M4 18h12M20 18h0"/><circle cx="16" cy="6" r="2"/><circle cx="10" cy="12" r="2"/><circle cx="18" cy="18" r="2"/>',
 ok:'<path d="M5 12l5 5 9-10"/>',warn:'<path d="M12 8v5M12 17h.01"/>',bad:'<path d="M7 7l10 10M17 7 7 17"/>',info:'<path d="M12 11v6M12 7h.01"/>',
 sun:'<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>',
 moon:'<path d="M20 14.5A8 8 0 0 1 9.5 4a8 8 0 1 0 10.5 10.5z"/>',auto:'<circle cx="12" cy="12" r="9"/><path d="M12 3v18" /><path d="M12 3a9 9 0 0 1 0 18z" fill="currentColor"/>'};
const ico=n=>`<svg class="i" viewBox="0 0 24 24" aria-hidden="true">${IC[n]}</svg>`;
const THEMES=["auto","light","dark"];let theme="auto";try{theme=localStorage.getItem("pcsmTheme")||"auto"}catch(e){}
function applyTheme(){if(!THEMES.includes(theme))theme="auto";const r=document.documentElement;if(theme==="auto")r.removeAttribute("data-theme");else r.setAttribute("data-theme",theme);
 const b=$("#theme");b.innerHTML=ico(theme==="light"?"sun":theme==="dark"?"moon":"auto");b.title="Theme: "+theme+" (click to change)"}
const COL=Object.assign(Object.create(null),{running:"var(--ok)",paused:"var(--pause)",failed:"var(--bad)",idle:"var(--mut)",finalizing:"var(--warn)",finalized:"var(--acc)",standby:"var(--warn)",pausing:"var(--pause)"});
let cfg={},cur=null,over=[],hist=[],auditRows=[],tok="",unlocked=false;
function locked(){return cfg.tokenRequired&&!unlocked}
function authBar(){const e=$("#auth");if(!cfg.tokenRequired||cfg.readOnly){e.style.display="none";return}e.style.display="flex";
 if(unlocked){e.className="auth ok";e.innerHTML=`${ico("unlock")}<b>Controls unlocked</b><span class="sub" style="flex-basis:auto">The token is kept only in this browser tab.</span><button id="bLock">${ico("lock")}Lock</button>`;
  $("#bLock").onclick=()=>{tok="";unlocked=false;authBar();render()};return}
 e.className="auth";e.innerHTML=`${ico("lock")}<b>Controls are locked.</b> Enter the dashboard token:
  <input id="tokIn" type="password" autocomplete="off" placeholder="dashboard token"><button class="pri" id="bUnlock">${ico("unlock")}Unlock</button>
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
function toast(msg,bad){const e=$("#toast");e.textContent=msg;e.style.display="none";void e.offsetWidth;e.style.display="block";e.style.borderLeftColor=bad?"var(--bad)":"var(--ok)";clearTimeout(e._t);e._t=setTimeout(()=>e.style.display="none",6000)}
async function j(u,o){const r=await fetch(u,o);return r.json()}

const CH={};
function chart(id,pts,key,color,fmt){
 const v=pts.filter(p=>N(p[key])!=null&&N(p.t)!=null);
 if(v.length<2)return`<div class="chart empty">collecting data…</div><div class="xl"><span>&nbsp;</span></div>`;
 const t0=v[0].t,t1=v[v.length-1].t,mx=Math.max(...v.map(p=>p[key]),1e-9)*1.15,W=600,H=150;
 const xs=v.map(p=>(p.t-t0)/Math.max(t1-t0,1)),ys=v.map(p=>1-p[key]/mx);
 const d=xs.map((x,i)=>(i?"L":"M")+(x*W).toFixed(1)+" "+(ys[i]*H).toFixed(1)).join("");
 CH[id]={xs,ys,vals:v.map(p=>p[key]),ts:v.map(p=>p.t),fmt};
 const grid=[.25,.5,.75].map(f=>`<line x1="0" x2="${W}" y1="${f*H}" y2="${f*H}" style="stroke:var(--line)" stroke-dasharray="3 4" vector-effect="non-scaling-stroke"/>`).join("");
 return`<div class="chart" data-c="${id}" style="--c:${color}"><svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">
 <defs><linearGradient id="g-${id}" x1="0" y1="0" x2="0" y2="1"><stop offset="0" style="stop-color:${color};stop-opacity:.32"/><stop offset="1" style="stop-color:${color};stop-opacity:0"/></linearGradient></defs>
 ${grid}<path d="${d}L${W} ${H}L0 ${H}Z" fill="url(#g-${id})"/>
 <path d="${d}" fill="none" style="stroke:${color}" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round" vector-effect="non-scaling-stroke"/></svg>
 <span class="yl" style="top:0">${esc(fmt(mx))}</span><span class="yl" style="top:50%">${esc(fmt(mx/2))}</span><i class="cur"></i><b class="pt"></b></div>
 <div class="xl"><span>${fmtDur(t1-t0)} ago</span><span>now</span></div>`}
function chartHover(){const tip=$("#tip");
 document.querySelectorAll(".chart[data-c]").forEach(el=>{
  el.onmousemove=ev=>{const c=CH[el.dataset.c];if(!c)return;const r=el.getBoundingClientRect(),fx=(ev.clientX-r.left)/r.width;let i=0,bd=9;
   c.xs.forEach((x,k)=>{const dd=Math.abs(x-fx);if(dd<bd){bd=dd;i=k}});
   el.querySelector(".cur").style.left=el.querySelector(".pt").style.left=(c.xs[i]*100)+"%";el.querySelector(".pt").style.top=(c.ys[i]*100)+"%";el.classList.add("hov");
   tip.innerHTML=`${esc(c.fmt(c.vals[i]))}<small>${esc(new Date(c.ts[i]*1000).toLocaleTimeString())}</small>`;tip.style.display="block";
   tip.style.left=Math.min(ev.clientX+14,innerWidth-tip.offsetWidth-8)+"px";tip.style.top=(ev.clientY-38)+"px"};
  el.onmouseleave=()=>{el.classList.remove("hov");tip.style.display="none"}})}

function tabs(){$("#tabs").innerHTML=over.map(o=>{const s=o.reachable?(o.status?.state||"?"):"down";
 const lag=o.reachable?N(O(o.status)?.lagTimeSeconds):null;
 return`<div class="tab ${o.name===cur?"on":""}" data-n="${esc(o.name)}" tabindex="0" role="tab" aria-selected="${o.name===cur}"><span class="dot ${s==="running"?"run":""}" style="background:${o.reachable?COL[s]||"var(--mut)":"var(--bad)"};color:${o.reachable?COL[s]||"var(--mut)":"var(--bad)"}"></span><b>${esc(o.name)}</b> <small>${esc(s)}${lag!=null?" · lag "+fmtDur(lag):""}</small></div>`}).join("");
 document.querySelectorAll(".tab").forEach(e=>{e.onclick=async()=>{if(e.dataset.n===cur)return;lastForm=saveForm();cur=e.dataset.n;hist=[];render();logShell();loadLogs().catch(()=>{});await loadHist();render()};e.onkeydown=ev=>{if(ev.key==="Enter"||ev.key===" "){ev.preventDefault();e.click()}}})}

const RESET=`stop pcsm, run <span class="mono">pcsm reset --target &lt;target-uri&gt;</span>, start pcsm, then <b>Start</b> (full re-clone)`;
function cloneErr(st){return st.state==="failed"&&!!st.initialSync?.cloneCompleted&&/^((start )?clone|start change replication)\b/.test(String(st.error||""))}
function hints(o,st,is){const h=[];
 if(!o.reachable)return`<div class="hint bad"><span class="hi">${ico("bad")}</span><div>Cannot reach PCSM at ${esc(o.url)}: ${esc(o.error)}. Check that pcsm is running and that --port / bind address allow this host.</div></div>`;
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
 return h.map(x=>`<div class="hint ${x[0]}"><span class="hi">${ico({ok:"ok",warn:"warn",bad:"bad"}[x[0]]||"info")}</span><div>${x[1]}</div></div>`).join("")}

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
 const env=o.reachable&&st.role?`<div class="card kpi" style="--kc:var(--pause)"><h3><span class="ic">${ico("ha")}</span>HA role</h3><div class="big">${esc(st.role)}</div><div class="sub">instance ${esc(st.me?.instanceId)} · term ${esc(st.group?.term)} · ${esc((st.group?.members||[]).length)} members</div></div>`:"";
 const cloneFailed=s==="failed"&&!(is&&is.cloneCompleted);
 const can={start:s==="idle"||s==="finalized"||cloneFailed,pause:s==="running"&&!(is&&!is.cloneCompleted),resume:s==="paused",
  resumeF:s==="failed"&&!!(is&&is.cloneCompleted)&&!cloneErr(st),finalize:((s==="running"||s==="paused")&&!!(is&&is.completed))||(s==="finalizing"&&!st.finalization)};
 if(cfg.readOnly||locked())for(const k in can)can[k]=false;
 const sc=COL[s]||"var(--bad)",stg=stage(s,st,is),SN=["Idle","Clone","Catch-up","In sync","Finalizing","Finalized"];
 const steps=o.reachable&&s!=="standby"?`<div class="steps">${SN.map((n,i)=>`<div class="step ${i<stg||(i===stg&&s==="finalized")?"done":i===stg?"cur":""}"><i>${i<stg||(i===stg&&s==="finalized")?ico("ok"):i+1}</i>${n}</div>`).join("")}</div>`
  :`<div class="sub">${o.reachable?"Lifecycle is shown by the ACTIVE instance.":"Lifecycle unknown while PCSM is unreachable."}</div>`;
 const kpi=(icon,col,title,big,sub,extra)=>`<div class="card kpi" style="--kc:${col}"><h3><span class="ic">${ico(icon)}</span>${title}</h3><div class="big">${big}</div>${extra||""}<div class="sub">${sub}</div></div>`;
 $("#view").innerHTML=`
 <div class="card hero" style="--sc:${sc}">
  <div><h3>State</h3><span class="badge"><i></i>${esc(s)}</span>
   <div class="sub" style="margin-top:10px">${o.reachable?esc(s==="standby"?st.info:(st.error||st.info||"")):"last known: "+esc(st.state||"–")}</div><div class="sub mono" style="margin-top:2px">${esc(o.url)} · polled ${ago(o.lastPoll)}</div></div>
  ${steps}
 </div>
 <div class="grid">
  ${kpi("lag","var(--warn)","Replication lag",fmtDur(st.lagTimeSeconds),`last op ${esc(st.lastReplicatedOpTime?.isoDate||"–")}`)}
  ${kpi("ev","var(--acc)","Events read / applied",fmtN(st.eventsApplied),`read ${fmtN(st.eventsRead)} · pending ${fmtN((st.eventsRead??0)-(st.eventsApplied??0))}`)}
  ${kpi("rate","var(--ok)","Apply rate",last.applyRate!=null?fmtN(Math.round(avg(hist.slice(-6),"applyRate")))+"/s":"–",`read ${last.readRate!=null?fmtN(Math.round(avg(hist.slice(-6),"readRate")))+"/s":"–"} · queue ${fmtN(o.metrics?.repl_event_queue_size)}`)}
  ${kpi("clone","var(--acc2)","Initial clone",is?pct.toFixed(1)+"%":"–",`${is?fmtB(is.clonedSizeBytes)+" of ~"+fmtB(is.estimatedCloneSizeBytes):""} ${cr>0&&!is?.cloneCompleted?"· "+fmtB(cr)+"/s · ETA "+fmtDur(eta):""}
   ${is?(is.completed?" · sync complete":is.cloneCompleted?" · clone done, catching up":""):""}`,`<div class="bar ${is&&!is.cloneCompleted&&s==="running"?"live":""}"><i style="width:${pct}%"></i></div>`)}
  ${env}
 </div>
 ${hints(o,st,is)}
 <div class="charts">
  <div class="card"><h3>${ico("chart")}Lag (s)</h3>${chart("lag",hist,"lag","var(--warn)",fmtDur)}</div>
  <div class="card"><h3>${ico("chart")}Events applied / s</h3>${chart("apply",hist,"applyRate","var(--ok)",x=>fmtN(Math.round(x))+"/s")}</div>
  <div class="card"><h3>${ico("chart")}Clone throughput</h3>${chart("clone",hist,"cloneRate","var(--acc2)",x=>fmtB(x)+"/s")}</div>
 </div>
 <div class="row">
  <div class="card"><h3>${ico("ctl")}Controls</h3>
   <div class="btns">
    <button class="pri" id="bStart" ${can.start?"":"disabled"}>${ico("play")}Start…</button>
    <button id="bPause" ${can.pause?"":"disabled"}>${ico("pause")}Pause</button>
    <button id="bResume" ${can.resume?"":"disabled"}>${ico("play")}Resume</button>
    <button id="bResumeF" ${can.resumeF?"":"disabled"}>${ico("retry")}Resume from failure</button>
    <button class="dang" id="bFin" ${can.finalize?"":"disabled"}>${ico("flag")}Finalize…</button>
   </div>
   ${cfg.readOnly?`<div class="hint"><span class="hi">${ico("info")}</span><div>Dashboard started with --read-only: controls are disabled.</div></div>`:locked()?`<div class="hint warn"><span class="hi">${ico("lock")}</span><div>Controls are locked: enter the dashboard token in the bar above.</div></div>`:""}
   <div id="startForm" style="display:none">${startForm()}</div>
   ${finTable(st)}
  </div>
  <div class="card"><h3>${ico("code")}Raw /status<button class="copy" id="bCopy" title="Copy the raw /status JSON">Copy</button></h3><pre>${esc(JSON.stringify(o.status||{},null,2))}</pre></div>
 </div>
 <div class="card" style="margin-top:14px"><h3>${ico("list")}Dashboard actions</h3><div class="sub" style="margin:-4px 0 8px">Start, pause, resume and finalize requests sent from this dashboard (audit trail). PCSM's own log is in the PCSM log card below.</div>${auditTable()}</div>`;
 chartHover();
 $("#bCopy").onclick=async()=>{try{await navigator.clipboard.writeText(JSON.stringify(o.status||{},null,2));toast("raw /status copied")}catch(e){toast("copy failed: "+e,1)}};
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
function stage(s,st,is){if(s==="finalized")return 5;if(s==="finalizing")return 4;if(is&&is.completed)return 3;if(is&&is.cloneCompleted)return 2;if(is||s==="running"||s==="paused"||s==="pausing"||s==="failed")return 1;return 0}
function avg(a,k){const v=a.map(x=>x[k]).filter(x=>x!=null);return v.length?v.reduce((p,c)=>p+c,0)/v.length:0}

const TUNE=[["cloneNumParallelCollections","int","Clone: parallel collections"],["cloneNumReadWorkers","int","Clone: read workers (total)"],
 ["cloneNumInsertWorkers","int","Clone: insert workers (total)"],["cloneSegmentSize","str","Clone: segment size (e.g. 500MB)"],
 ["cloneReadBatchSize","str","Clone: read batch size (min 16MiB)"],["replNumWorkers","int","Repl: workers"],
 ["replChangeStreamBatchSize","int","Repl: change stream batch size"],["replBulkOpsSize","int","Repl: max ops per bulk"],
 ["replWorkerFlushInterval","str","Repl: worker flush interval (e.g. 500ms)"],
 ["targetWriteConcern","wc","Target write concern: majority or a number (PCSM 1.1+)"],["cloneSkipPresplit","bool","Skip chunk pre-split on sharded target (PCSM 1.1+)"]];
function startForm(){return`<div class="two"><div><label>Include namespaces (one per line, db.coll or db.*)</label><textarea id="inc"></textarea></div>
 <div><label>Exclude namespaces</label><textarea id="exc"></textarea></div></div>
 <label><input type="checkbox" id="pois"> Pause after initial sync</label>
 <details><summary>Tuning (PCSM 0.8+; empty = server default)</summary><div class="two">${TUNE.map(t=>t[1]==="bool"?`<div><label><input type="checkbox" data-k="${t[0]}" data-t="bool"> ${t[2]}</label></div>`:`<div><label>${t[2]}</label><input data-k="${t[0]}" data-t="${t[1]}"></div>`).join("")}</div>
 <div class="sub" style="margin-top:6px">PCSM 0.7 accepts these fields but silently ignores them (they take effect from 0.8); the last two need 1.1 (1.0 and older accept them but silently ignore them). Options apply only to this run.</div></details>
 <div style="margin-top:10px"><button class="pri" id="goStart">${ico("play")}Start replication</button></div>`}
function doStart(){const lines=id=>$(id).value.split(/[\n,]/).map(x=>x.trim()).filter(Boolean);
 const b={};const inc=lines("#inc"),exc=lines("#exc");if(inc.length)b.includeNamespaces=inc;if(exc.length)b.excludeNamespaces=exc;
 if($("#pois").checked)b.pauseOnInitialSync=true;
 for(const e of document.querySelectorAll("[data-k]")){if(e.dataset.t==="bool"){if(e.checked)b[e.dataset.k]=true;continue}const v=e.value.trim();if(!v)continue;
  if(e.dataset.t==="wc"&&!(v==="majority"||/^[1-9][0-9]{0,8}$/.test(v))){toast("targetWriteConcern must be majority or a positive number",1);return}
  if(e.dataset.t==="int"){const n=/^[1-9][0-9]*$/.test(v)?Number(v):0;if(!(n>0&&n<=2147483647)){toast(e.dataset.k+" must be a positive integer",1);return}b[e.dataset.k]=n}else b[e.dataset.k]=v}
 if(confirm(`Start replication on ${cur}${over.find(x=>x.name===cur)?.status?.state!=="idle"?" (FULL RE-CLONE)":""}?\n\nTarget collections in scope that exist with the same names are DROPPED and re-cloned.\n\nRequest:\n\n${JSON.stringify(b,null,2)}`))act("start",b)}
function finTable(st){const f=st.finalization;if(!f)return"";const u=f.unsuccessfulIndexes||[];
 return`<h3 style="margin-top:18px">${ico("flag")}Finalization</h3><div class="sub">started ${esc(f.startedAt||"–")} · completed ${esc(f.completedAt||(f.completed?"yes":"in progress"))}</div>
 ${u.length?`<table><tr><th>Namespace</th><th>Index</th><th>Type</th><th>Keys</th><th>Reason</th></tr>${u.map(i=>`<tr><td>${esc(i.namespace)}</td><td>${esc(i.indexName)}</td><td>${esc(i.type)}</td><td class="mono">${esc(JSON.stringify(i.keys))}</td><td>${esc(i.reason)}</td></tr>`).join("")}</table>`:""}`}
function auditTable(){const r=auditRows.filter(a=>a.target===cur).slice(-15).reverse();if(!r.length)return`<div class="sub">No actions sent from this dashboard yet.</div>`;
 return`<table><tr><th>When</th><th>Action</th><th>From</th><th>Result</th><th>Body</th></tr>${r.map(a=>`<tr><td>${N(a.t)!=null?new Date(a.t*1000).toLocaleString():"–"}</td><td>${esc(a.action)}</td><td>${esc(a.client)}</td>
 <td><span class="pill ${a.ok?"ok":"bad"}">${a.ok?"ok":esc(a.error||"failed")}</span></td><td class="mono">${esc(JSON.stringify(a.body))}</td></tr>`).join("")}</table>`}

async function act(action,body){const tgt=cur;try{const r=await fetch(`/api/t/${encodeURIComponent(tgt)}/${action}`,{method:"POST",
 headers:{"Content-Type":"application/json","X-Dashboard-Token":tok},body:JSON.stringify(body||{})});
 const res=await r.json();if(r.status===401){tok="";unlocked=false;authBar()}if(res.ok){toast(`${action}: ok`);if(action==="start")formReset=true;
 if(action==="resume")setTimeout(async()=>{const o=(await j("/api/overview")).find(x=>x.name===tgt);
  if(o&&o.status&&o.status.state==="failed")toast(`${tgt}: resume was accepted, but PCSM failed again: ${str(o.status.error||o.status.info)}`,1)},2500)}else toast(`${action} failed: ${str(res.error||r.status)}${res.message?" - "+str(res.message):""}`,1)}catch(e){toast(String(e),1)}
 setTimeout(refresh,700)}

const LOGS={},LV={all:null,warn:["WRN","ERR","FTL","PNC"],err:["ERR","FTL","PNC"]};let logFor=null,logLv="all",logQ="",logFollow=true,logHidePoll=true;
function logShell(){const e=$("#logs"),o=over.find(x=>x.name===cur);if(!o){e.innerHTML="";logFor=null;return}if(logFor===cur)return;logFor=cur;
 e.innerHTML=`<div class="card" style="margin-top:14px"><h3>${ico("list")}PCSM log<span class="sub mono" id="logSrc" style="margin-left:8px;text-transform:none;letter-spacing:0"></span><button class="copy" id="bLogCopy" title="Copy the lines shown">Copy</button></h3>
 <div id="logBody"></div></div>`;
 $("#bLogCopy").onclick=async()=>{try{await navigator.clipboard.writeText(shown().map(x=>[x.t,x.l,x.m].filter(Boolean).join(" ")).join("\n"));toast("log lines copied")}catch(err){toast("copy failed: "+err,1)}};
 drawLogs(true)}
function shown(){const L=LOGS[cur];if(!L)return[];const lv=LV[logLv],q=logQ.toLowerCase();
 return L.lines.filter(x=>(!lv||lv.includes(x.l))&&!(logHidePoll&&/^GET \/(status|metrics)\b/.test(x.m))&&(!q||(x.m+" "+x.l).toLowerCase().includes(q)))}
function drawLogs(full){const L=LOGS[cur],b=$("#logBody");if(!b)return;
 if(!L||!L.source){b.innerHTML=`<div class="hint"><span class="hi">${ico("info")}</span><div>${L?"":"Loading… "}PCSM's log is not connected for <b>${esc(cur)}</b>. Restart the dashboard with <span class="mono">--pcsm-log ${esc(cur)}=docker:&lt;container&gt;</span>, <span class="mono">journal:&lt;unit&gt;</span> or <span class="mono">file:&lt;path&gt;</span>. The log is read on the dashboard host, so PCSM must run on the same host (or write to a file it can read).</div></div>`;$("#logSrc").textContent="";return}
 $("#logSrc").textContent=L.source+(L.state==="ok"?"":" · "+L.state);
 if(full||!$("#logList")){b.innerHTML=`<div class="logbar"><select id="logLv" aria-label="Level"><option value="all">All levels</option><option value="warn">Warnings and errors</option><option value="err">Errors only</option></select>
  <input type="search" id="logQ" placeholder="Filter text, e.g. error or a namespace" aria-label="Filter"><label class="sub" title="Hide the GET /status and /metrics requests (mostly this dashboard's own polling)"><input type="checkbox" id="logP"> Hide /status polls</label><label class="sub"><input type="checkbox" id="logF"> Follow</label><span class="sub" id="logN"></span></div><div class="log" id="logList" tabindex="0"></div>`;
  $("#logLv").value=logLv;$("#logQ").value=logQ;$("#logF").checked=logFollow;$("#logP").checked=logHidePoll;$("#logP").onchange=e=>{logHidePoll=e.target.checked;drawLines()};
  $("#logLv").onchange=e=>{logLv=e.target.value;drawLines()};$("#logQ").oninput=e=>{logQ=e.target.value;drawLines()};$("#logF").onchange=e=>{logFollow=e.target.checked;if(logFollow)drawLines()};
  $("#logList").onscroll=e=>{const l=e.target,atEnd=l.scrollHeight-l.scrollTop-l.clientHeight<24;if(atEnd!==logFollow){logFollow=atEnd;$("#logF").checked=atEnd}}}
 drawLines()}
function lineHtml(x){let t=x.t||"";const d=t?new Date(t):null;const tt=d&&!isNaN(d)?d.toLocaleTimeString([], {hour12:false})+"."+String(d.getMilliseconds()).padStart(3,"0"):t;
 return`<div class="ll L-${esc(x.l||"x")}"><span class="lt" title="${esc(t)}">${esc(tt)}</span><span class="lv">${esc(x.l||"")}</span>${esc(x.m)}</div>`}
function drawLines(){const l=$("#logList");if(!l)return;const v=shown(),L=LOGS[cur];
 l.innerHTML=v.length?v.map(lineHtml).join(""):`<div class="ll sub">${L.lines.length?"No lines match the filter.":"No log lines yet."}</div>`;
 $("#logN").textContent=`${v.length} of ${L.lines.length} lines`;if(logFollow)l.scrollTop=l.scrollHeight}
async function loadLogs(){const c=cur;if(!c)return;const L=LOGS[c]||(LOGS[c]={last:0,lines:[],source:null,state:""});
 const r=await j(`/api/t/${encodeURIComponent(c)}/logs?after=${L.last}`);if(!O(r))return;
 const last=N(r.last)??0;if(last<L.last){L.last=0;L.lines=[];return loadLogs()}  // dashboard restarted
 const add=A(r.lines).filter(O).map(x=>({s:N(x.s)??0,t:str(x.t||""),l:str(x.l||""),m:str(x.m??"")}));
 const changed=add.length||L.source!==(r.source==null?null:str(r.source))||L.state!==str(r.state||"");
 L.source=r.source==null?null:str(r.source);L.state=str(r.state||"");L.last=last;if(add.length)L.lines=L.lines.concat(add).slice(-2000);
 if(c===cur&&changed)drawLogs(false)}
async function loadHist(){const c=cur;if(!c)return;const h=await j(`/api/t/${encodeURIComponent(c)}/history`);if(c===cur)hist=h}
async function refresh(){try{over=await j("/api/overview");auditRows=await j("/api/audit");if(!cur&&over.length)cur=over[0].name;await loadHist();logShell();loadLogs().catch(()=>{});
 $("#poll").textContent="Live · updated "+new Date().toLocaleTimeString();$("#live").className="live";
 if(!document.activeElement||!["INPUT","TEXTAREA"].includes(document.activeElement.tagName)||$("#startForm")?.style.display==="none")render();else tabs()}
 catch(e){$("#poll").textContent="dashboard offline";$("#live").className="live off"}}
applyTheme();$("#theme").onclick=()=>{theme=THEMES[(THEMES.indexOf(theme)+1)%3];try{localStorage.setItem("pcsmTheme",theme)}catch(e){}applyTheme()};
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
    ap.add_argument("--pcsm-log", action="append", default=[], metavar="NAME=SOURCE",
                    help="show this PCSM's log in the page (repeatable). SOURCE is docker:CONTAINER, "
                         "journal:UNIT or file:PATH, read on the dashboard host, e.g. prod=docker:pcsm")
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

    for spec in a.pcsm_log:
        name, sep, src = spec.partition("=")
        if not sep or name not in targets:
            sys.exit("--pcsm-log %s: expected NAME=SOURCE where NAME is a --pcsm name (%s)"
                     % (spec, ", ".join(targets)))
        if targets[name].log:
            sys.exit("duplicate --pcsm-log for %s" % name)
        try:
            targets[name].log = LogSource(src)
        except ValueError as e:
            sys.exit("--pcsm-log %s: %s" % (spec, e))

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
    for t in targets.values():
        if t.log:
            threading.Thread(target=t.log.run, daemon=True).start()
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
    def stop(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        for t in targets.values():  # do not leave docker logs / journalctl followers behind
            if t.log and t.log.proc and t.log.proc.poll() is None:
                t.log.proc.terminate()


if __name__ == "__main__":
    main()
