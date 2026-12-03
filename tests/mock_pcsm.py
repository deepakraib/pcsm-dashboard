"""Mock PCSM HTTP API whose /status is set via POST /_set. Modes for edge cases."""
import json, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

STATE = {"status": {"ok": True, "state": "idle", "lagTimeSeconds": 0, "eventsRead": 0, "eventsApplied": 0},
         "mode": "normal", "calls": [],
         # optional overrides for hostile-PCSM tests: raw /status body, /metrics text, POST reply body
         "raw_status": None, "metrics": None, "reply": None}


class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def out(self, code, body, ctype="application/json"):
        b = body.encode() if isinstance(body, str) else body
        self.send_response(code); self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)

    def do_GET(self):
        if STATE["mode"] == "hang":
            time.sleep(30)
        if self.path == "/_redirected":
            STATE["calls"].append(["GET /_redirected", ""]); return self.out(200, json.dumps(STATE["status"]))
        if self.path == "/status":
            if STATE["mode"] == "redirect":
                self.send_response(302); self.send_header("Location", "/_redirected"); self.send_header("Content-Length", "0"); self.end_headers(); return
            if STATE["raw_status"] is not None:
                return self.out(200, STATE["raw_status"])
            if STATE["mode"] == "raw409":
                return self.out(409, json.dumps(STATE["status"]))
            if STATE["mode"] == "standby":
                return self.out(409, json.dumps({"ok": False, "error": "not_active", "message": "This instance is STANDBY. No active instance is currently known.", "role": "STANDBY"}))
            if STATE["mode"] == "garbage":
                return self.out(200, "<html>proxy error</html>", "text/html")
            return self.out(200, json.dumps(STATE["status"]))
        if self.path == "/metrics":
            if STATE["metrics"] is not None:
                return self.out(200, STATE["metrics"], "text/plain")
            return self.out(200, 'percona_clustersync_mongodb_repl_event_queue_size 7\n'
                                 'percona_clustersync_mongodb_ha_info{instance_id="a",group="g"} 1\n', "text/plain")
        self.out(404, "404 page not found\n", "text/plain")

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0); body = self.rfile.read(n).decode()
        if self.path == "/_set":
            d = json.loads(body); STATE.update(d); return self.out(200, "{}")
        STATE["calls"].append([self.path, body])
        if self.path == "/_calls":
            return self.out(200, json.dumps(STATE["calls"]))
        if STATE["mode"] == "standby":
            return self.out(409, json.dumps({"ok": False, "error": "not_active", "message": "This instance is STANDBY."}))
        if STATE["mode"] == "http400":
            return self.out(400, "Bad Request\n", "text/plain")
        self.out(200, STATE["reply"] if STATE["reply"] is not None else json.dumps({"ok": True}))


ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
