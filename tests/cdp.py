"""Minimal Chrome DevTools Protocol client (stdlib only)."""
import base64, json, os, socket, struct, subprocess, tempfile, time, urllib.request


class WS:
    def __init__(self, url):
        host, path = url[len("ws://"):].split("/", 1)
        h, p = host.split(":")
        self.s = socket.create_connection((h, int(p)))
        key = base64.b64encode(os.urandom(16)).decode()
        self.s.sendall(("GET /%s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n" % (path, host, key)).encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            buf += self.s.recv(1)
        assert b" 101 " in buf.split(b"\r\n")[0], buf

    def send(self, txt):
        d = txt.encode(); m = os.urandom(4)
        hdr = b"\x81" + (bytes([0x80 | len(d)]) if len(d) < 126 else
                         b"\xfe" + struct.pack(">H", len(d)) if len(d) < 65536 else b"\xff" + struct.pack(">Q", len(d)))
        self.s.sendall(hdr + m + bytes(b ^ m[i % 4] for i, b in enumerate(d)))

    def _n(self, n):
        b = b""
        while len(b) < n:
            c = self.s.recv(n - len(b))
            if not c: raise EOFError
            b += c
        return b

    def recv(self):
        out = b""
        while True:
            a, b = self._n(2); ln = b & 0x7f
            if ln == 126: ln = struct.unpack(">H", self._n(2))[0]
            elif ln == 127: ln = struct.unpack(">Q", self._n(8))[0]
            out += self._n(ln)
            if a & 0x80: return out.decode()


class Browser:
    def __init__(self, port=9333):
        self.profile = tempfile.mkdtemp(prefix="pcsm-dashboard-cdp-")
        self.p = subprocess.Popen(["google-chrome", "--headless=new", "--disable-gpu", "--no-sandbox",
            "--remote-debugging-port=%d" % port, "--user-data-dir=" + self.profile,
            "--window-size=1400,1600",
            # keep headless Chrome small: no extensions, background services or on-device models
            "--disable-extensions", "--disable-background-networking", "--disable-component-update",
            "--disable-sync", "--no-first-run", "--mute-audio", "--renderer-process-limit=1",
            "--disable-features=OptimizationHints,OptimizationGuideModelDownloading,Translate,MediaRouter,"
            "PassageEmbeddings,OnDeviceModelService,AutofillServerCommunication",
            "--js-flags=--max-old-space-size=128", "about:blank"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(50):
            try:
                tabs = json.load(urllib.request.urlopen("http://127.0.0.1:%d/json" % port)); break
            except Exception: time.sleep(0.2)
        t = [x for x in tabs if x["type"] == "page"][0]
        self.ws = WS(t["webSocketDebuggerUrl"]); self.i = 0; self.events = []
        self.cmd("Runtime.enable"); self.cmd("Page.enable"); self.cmd("Log.enable")

    def cmd(self, method, **params):
        self.i += 1; my = self.i
        self.ws.send(json.dumps({"id": my, "method": method, "params": params}))
        while True:
            m = json.loads(self.ws.recv())
            if m.get("id") == my:
                if "error" in m: raise RuntimeError(m["error"])
                return m.get("result")
            self.events.append(m)

    def js(self, expr):
        r = self.cmd("Runtime.evaluate", expression=expr, awaitPromise=True, returnByValue=True)
        if "exceptionDetails" in r: raise RuntimeError(r["exceptionDetails"])
        return r["result"].get("value")

    def goto(self, url, wait=2.5):
        self.cmd("Page.navigate", url=url); time.sleep(wait)

    def errors(self):
        return [e for e in self.events if e.get("method") == "Runtime.exceptionThrown" or
                (e.get("method") == "Log.entryAdded" and e["params"]["entry"]["level"] == "error")]

    def shot(self, path):
        d = self.cmd("Page.captureScreenshot", format="png", captureBeyondViewport=True)
        open(path, "wb").write(base64.b64decode(d["data"]))

    def close(self):
        self.p.terminate()
        try:
            self.p.wait(5)
        except Exception:
            self.p.kill()
        __import__("shutil").rmtree(self.profile, ignore_errors=True)
