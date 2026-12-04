import json,sys,urllib.request,urllib.error
R=[]
def req(port,path,method="GET",body=None,hdr={}):
    r=urllib.request.Request("http://127.0.0.1:%d%s"%(port,path),data=body,method=method,headers=hdr)
    try:
        with urllib.request.urlopen(r,timeout=10) as x: return x.status,x.read().decode()
    except urllib.error.HTTPError as e: return e.code,e.read().decode()
def chk(name,cond,info=""):
    R.append((name,cond)); print(("PASS" if cond else "FAIL"),name,"" if cond else info)
J={"Content-Type":"application/json"}
c,b=req(8101,"/"); chk("page served",c==200 and "PCSM Dashboard" in b)
c,b=req(8101,"/api/config"); chk("config",json.loads(b)=={"targets":["m"],"readOnly":False,"tokenRequired":False},b)
c,b=req(8101,"/api/overview"); o=json.loads(b)[0]; chk("overview status+metrics",o["reachable"] and o["status"]["state"]=="idle" and o["metrics"].get("repl_event_queue_size")==7,b)
chk("labelled metric ignored","ha_info" not in o["metrics"])
c,b=req(8101,"/api/t/m/history"); chk("history list",c==200 and isinstance(json.loads(b),list) and len(json.loads(b))>=1)
c,b=req(8101,"/api/t/nope/history"); chk("unknown target history 404",c==404)
c,b=req(8101,"/api/t/nope/pause","POST",b"{}",J); chk("unknown target POST 404",c==404)
c,b=req(8101,"/api/t/m/reset","POST",b"{}",J); chk("unknown action 404",c==404)
c,b=req(8101,"/api/t/m/pause"); chk("GET on action 404",c==404)
c,b=req(8101,"/api/t/m/start","POST",b"{bad",J); chk("bad JSON 400",c==400 and "invalid JSON" in b,b)
c,b=req(8101,"/api/t/m/start","POST",json.dumps({"includeNamespaces":["a.*"],"cloneNumReadWorkers":3}).encode(),J)
chk("start forwarded ok",c==200 and json.loads(b)["ok"],b)
c,b=req(8101,"/api/t/m/pause","POST",None,{}); chk("POST with no body ok",c==200 and json.loads(b)["ok"],b)
c,b=req(8101,"/api/t/m/pause","POST",b"{}",{**J,"Origin":"http://evil.example"}); chk("cross-origin refused",c==403,b)
c,b=req(8101,"/api/t/m/pause","POST",b"{}",{**J,"Origin":"http://127.0.0.1:8101"}); chk("same-origin allowed",c==200,b)
c,b=req(8102,"/api/config"); chk("token: config says required",json.loads(b)["tokenRequired"])
c,b=req(8102,"/api/t/m/pause","POST",b"{}",J); chk("token: missing -> 401",c==401,b)
c,b=req(8102,"/api/t/m/pause","POST",b"{}",{**J,"X-Dashboard-Token":"wrong"}); chk("token: wrong -> 401",c==401)
c,b=req(8102,"/api/t/m/pause","POST",b"{}",{**J,"X-Dashboard-Token":"s3cret"}); chk("token: right -> ok",c==200 and json.loads(b)["ok"])
c,b=req(8102,"/api/overview"); chk("token: reads need no token",c==200)
c,b=req(8103,"/api/t/m/pause","POST",b"{}",J); chk("read-only refuses",c==403 and "read-only" in b)
c,b=req(8103,"/api/config"); chk("read-only flag",json.loads(b)["readOnly"])
c,b=req(2401,"/_calls","POST",b"{}"); calls=json.loads(b)
chk("mock got exact start body",["/start",json.dumps({"includeNamespaces":["a.*"],"cloneNumReadWorkers":3})] in calls,calls)
chk("refused calls never reached PCSM",sum(1 for x in calls if x[0]=="/pause")==3,calls)
a=[json.loads(l) for l in open(sys.argv[1])]; chk("audit has forwarded actions only",[x["action"] for x in a]==["start","pause","pause"],a)

import http.client
def raw(port,method,path,headers,body=b""):
    c=http.client.HTTPConnection("127.0.0.1",port,timeout=5); c.putrequest(method,path,skip_host=True)
    for k,v in headers.items(): c.putheader(k,v)
    c.endheaders(); 
    if body: c.send(body)
    r=c.getresponse(); return r.status,r.read().decode(),dict(r.getheaders())
c,b,h=raw(8101,"GET","/api/overview",{"Host":"evil.example:8101"}); chk("rebinding: foreign Host GET refused (421)",c==421,(c,b))
c,b,h=raw(8101,"POST","/api/t/m/pause",{"Host":"evil.example:8101","Origin":"http://evil.example:8101","Content-Length":"2"},b"{}"); chk("rebinding: foreign Host POST refused",c==421,(c,b))
c,b,h=raw(8101,"GET","/api/config",{"Host":"localhost:8101"}); chk("Host localhost allowed",c==200)
c,b,h=raw(8101,"GET","/api/config",{"Host":"[::1]:8101"}); chk("Host [::1] allowed",c==200)
c,b,h=raw(8101,"GET","/api/config",{}); chk("missing Host refused",c==421,(c,b))
c,b,h=raw(8101,"GET","/",{"Host":"127.0.0.1:8101"})
chk("anti-framing headers",h.get("X-Frame-Options")=="DENY" and "frame-ancestors 'none'" in h.get("Content-Security-Policy",""),h)
c,b,h=raw(8101,"POST","/api/t/m/pause",{"Host":"127.0.0.1:8101","Content-Length":"-1"}); chk("negative Content-Length -> 400",c==400,(c,b))
c,b,h=raw(8101,"POST","/api/t/m/pause",{"Host":"127.0.0.1:8101","Content-Length":"999999999"}); chk("huge Content-Length -> 413",c==413,(c,b))
c,b,h=raw(8101,"POST","/api/t/m/pause",{"Host":"127.0.0.1:8101","Content-Length":"abc"}); chk("non-numeric Content-Length -> 400",c==400,(c,b))
c,b=req(8101,"/api/t/m/start","POST",b'["x"]',J); chk("non-object JSON body -> 400",c==400 and "JSON object" in b,b)
c,b=req(8101,"/api/t/m/pause","POST",b"{}",{**J,"Sec-Fetch-Site":"cross-site"}); chk("Sec-Fetch-Site cross-site refused",c==403,b)
c,b=req(8101,"/api/t/m/pause","POST",b"{}",{**J,"Sec-Fetch-Site":"same-origin"}); chk("Sec-Fetch-Site same-origin allowed",c==200,b)
import os,stat
chk("audit log is 0600",stat.S_IMODE(os.stat(sys.argv[1]).st_mode)==0o600,oct(os.stat(sys.argv[1]).st_mode))

c,b=req(8102,"/api/auth-check","POST",b"",{}); chk("auth-check: no token -> 401",c==401,(c,b))
c,b=req(8102,"/api/auth-check","POST",b"",{"X-Dashboard-Token":"wrong"}); chk("auth-check: wrong -> 401",c==401,(c,b))
c,b=req(8102,"/api/auth-check","POST",b"",{"X-Dashboard-Token":"s3cret"}); chk("auth-check: right -> 200",c==200 and json.loads(b)["ok"],(c,b))
c,b=req(8102,"/api/auth-check","POST",b"",{"X-Dashboard-Token":"s3cret","Origin":"http://evil.example"}); chk("auth-check: cross-origin refused",c==403,(c,b))
c,b=req(8103,"/api/auth-check","POST",b"",{}); chk("auth-check: read-only -> 403",c==403,(c,b))
c,b=req(2401,"/_calls","POST",b"{}"); chk("auth-check never reaches PCSM",not any("auth" in x[0] for x in json.loads(b)),b)
# review regressions
c,b=req(8101,"/api/t/m/start","POST",b'{"x":NaN}',J); chk("NaN body refused",c==400,b)
c,b=req(8101,"/api/t/m/start","POST",b'{"x":1e999}',J); chk("Infinity body refused",c==400,b)
c,b=req(8101,"/api/t/m/start","POST",b"["*20000+b"]"*20000,J); chk("deep nesting refused cleanly",c==400,b)
c,b=req(8101,"/api/t/m/start","POST",b"{}",{**J,"Transfer-Encoding":"chunked"}); chk("chunked body refused",c==411,b)
c,b=req(8101,"/api/audit"); chk("audit stays valid JSON",c==200 and isinstance(json.loads(b),list),b[:200])
h=urllib.request.urlopen("http://127.0.0.1:8101/",timeout=10).headers.get("Content-Security-Policy","")
chk("CSP: script hash, no inline script, no framing","script-src 'sha256-" in h and "unsafe-inline'; connect" not in h.split("style-src")[0] and "frame-ancestors 'none'" in h,h)
# ---- final-review regressions: hostile PCSM must not break the dashboard ----
import time, subprocess, os, tempfile, threading
def setm(**kw): req(2401,"/_set","POST",json.dumps(kw).encode())
def overview_ok(name):
    time.sleep(2.5); c,b=req(8101,"/api/overview")
    try: o=json.loads(b)[0]
    except Exception: o=None
    chk(name,c==200 and o is not None,(c,b[:200])); return o
setm(metrics="percona_clustersync_mongodb_lag_time_seconds NaN\npercona_clustersync_mongodb_repl_event_queue_size Inf\n")
o=overview_ok("NaN/Inf metric -> overview still valid JSON"); chk("NaN/Inf metric dropped",o and "lag_time_seconds" not in o["metrics"],o and o["metrics"])
c,b=req(8101,"/api/t/m/history"); chk("NaN/Inf metric -> history still valid JSON",c==200 and isinstance(json.loads(b),list))
setm(metrics=None, raw_status='{"ok":true,"state":"running","x":'+"["*9990+"]"*9990+'}')
o=overview_ok("10k-deep /status -> overview still valid JSON")
setm(raw_status='{"ok":true,"state":{"toString":1}}'); o=overview_ok("non-string state -> overview valid")
chk("non-string state -> treated as bad reply",o and not o["reachable"],o)
setm(raw_status='{"ok":true,"state":"running","error":{"toString":1},"info":"'+"A"*5000+'"}'); o=overview_ok("toString/long fields -> overview valid")
chk("long PCSM string truncated",o and len(o["status"]["info"])<=2001,o and len(o["status"]["info"]))
setm(raw_status=None, mode="redirect"); time.sleep(2.5); c,b=req(2401,"/_calls","POST",b"{}")
chk("redirect from PCSM not followed",not any(x[0]=="GET /_redirected" for x in json.loads(b)),b[-200:])
setm(mode="normal", reply=json.dumps({"ok":False,"error":"E"*3000000}))
c,b=req(8101,"/api/t/m/pause","POST",b"{}",J); c2,b2=req(8101,"/api/audit")
chk("huge PCSM error: audit stays small",c2==200 and len(b2)<200000 and len(json.loads(b2)[-1]["error"])<=501,(c2,len(b2)))
setm(reply='{"ok":false,"error":{"toString":1}}'); c,b=req(8101,"/api/t/m/pause","POST",b"{}",J); c2,b2=req(8101,"/api/audit")
chk("object error from PCSM: audit valid, stored as text",c2==200 and isinstance(json.loads(b2)[-1]["error"],str),b2[-200:])
setm(reply=None)
c,b=req(8101,"/api/t/m/start","POST",b'{"a":'+b"["*9990+b"]"*9990+b'}',J); chk("9990-deep body refused",c==400,b)
c,b=req(8101,"/api/audit"); chk("audit still valid after deep body",c==200 and isinstance(json.loads(b),list))
c,b=req(8101,"/api/t/m/pause","POST",b"{}",{**J,"Origin":""}); chk("empty Origin refused",c==403,b)
c,b=req(8101,"/api/t/m/pause","POST",b"{}",{**J,"Origin":"ftp://127.0.0.1:8101"}); chk("foreign scheme Origin refused",c==403,b)
# token rate limit (dashboard 8104, token "rl")
res=[]
def bad(): res.append(req(8104,"/api/auth-check","POST",b"",{"X-Dashboard-Token":"nope"})[0])
th=[threading.Thread(target=bad) for _ in range(14)]; [t.start() for t in th]; [t.join() for t in th]
c,b=req(8104,"/api/auth-check","POST",b"",{"X-Dashboard-Token":"rl"})
chk("token guessing rate-limited (429)",res.count(401)==10 and res.count(429)==4 and c==429,(sorted(res),c))
# startup refusals
D=tempfile.mkdtemp(); tgt=os.path.join(D,"other"); open(tgt,"w").close(); os.chmod(tgt,0o644); os.symlink(tgt,os.path.join(D,"a.jsonl"))
def start(*a):
    r=subprocess.run([sys.executable,os.path.join(os.path.dirname(__file__),"..","pcsm_dashboard.py"),"--listen","127.0.0.1:8109",*a],capture_output=True,text=True,timeout=5)
    return r.returncode,r.stderr
rc,err=start("--audit-log",os.path.join(D,"a.jsonl")); chk("symlink audit log refused",rc!=0 and "not a regular file" in err and oct(os.stat(tgt).st_mode)[-3:]=="644",err)
os.mkfifo(os.path.join(D,"f.jsonl")); rc,err=start("--audit-log",os.path.join(D,"f.jsonl")); chk("FIFO audit log refused",rc!=0 and "not a regular file" in err,err)
rc,err=start("--pcsm","x=http://u:p@127.0.0.1:2242"); chk("credentials in PCSM URL refused",rc!=0 and "user:password" in err,err)
for bad in ("x=ftp://h","x=http://ftp://h","x=http://h:99999","x=http://h :1"):
    rc,err=start("--pcsm",bad); chk("bad PCSM URL refused: "+bad,rc!=0 and "bad PCSM URL" in err,err)
for iv in ("inf","nan","0.1","99999"):
    rc,err=start("--interval",iv); chk("bad --interval refused: "+iv,rc!=0 and "--interval" in err,err)
P=subprocess.Popen([sys.executable,os.path.join(os.path.dirname(__file__),"..","pcsm_dashboard.py"),"--listen","127.0.0.1:8109","--read-only","--audit-log","","--allow-host","dashboard.example:8443","--pcsm","m=http://127.0.0.1:2401"],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
try:
    for _ in range(50):
        try: c,_b=req(8109,"/api/config",hdr={"Host":"dashboard.example:8443"}); break
        except OSError: time.sleep(0.1)
    chk("--allow-host NAME:PORT accepted",c==200,c)
finally: P.kill(); P.wait()
# PCSM log pane (--pcsm-log)
c,b=req(8101,"/api/t/m/logs"); chk("logs: not configured",c==200 and json.loads(b)["source"] is None,b)
for bad,msg in (("nope=file:/x","NAME=SOURCE"),("m=ssh:h","docker:CONTAINER"),("m=docker:-H tcp://evil","bad docker name"),("m=journal:","docker:CONTAINER")):
    rc,err=start("--pcsm","m=http://127.0.0.1:2401","--pcsm-log",bad); chk("bad --pcsm-log refused: "+bad,rc!=0 and msg in err,err)
LF=os.path.join(D,"pcsm.log")
with open(LF,"w") as f:
    f.write("old line\n"*3+"\x1b[90m2026-12-04T01:50:18.188Z\x1b[0m \x1b[32mINF\x1b[0m \x1b[1mPercona ClusterSync for MongoDB v1.1.0\x1b[0m\r\n")
P=subprocess.Popen([sys.executable,os.path.join(os.path.dirname(__file__),"..","pcsm_dashboard.py"),"--listen","127.0.0.1:8109","--audit-log","","--pcsm","m=http://127.0.0.1:2401","--pcsm-log","m=file:"+LF],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
try:
    time.sleep(1.5)
    with open(LF,"a") as f:
        f.write('2026-12-04T01:50:28.189Z FTL error="connect mongodb://admin:hunter2@db1:27017/?authSource=admin failed"\n')
        f.write('{"level":"warn","time":"2026-12-04T01:50:29Z","message":"json <b>line</b>","ns":"app.c0"}\n')
        f.write("Error: new server: connect to source cluster\n")
    time.sleep(2.5)
    c,b=req(8109,"/api/t/m/logs?after=0"); d=json.loads(b); L=d["lines"]; ms=[x["m"] for x in L]
    chk("logs: source and state",d["source"]=="file:"+LF and d["state"]=="ok",d)
    chk("logs: ANSI and CR stripped, level parsed",L and L[-4]["l"]=="INF" and L[-4]["m"]=="Percona ClusterSync for MongoDB v1.1.0" and L[-4]["t"]=="2026-12-04T01:50:18.188Z",L)
    chk("logs: URI password masked","hunter2" not in b and "mongodb://***@db1" in ms[-3],ms)
    chk("logs: FTL level",L[-3]["l"]=="FTL",L)
    chk("logs: --log-json line parsed",L[-2]["l"]=="WRN" and L[-2]["m"]=="json <b>line</b> ns=app.c0",L)
    chk("logs: cobra Error: line is ERR",L[-1]["l"]=="ERR",L)
    c,b=req(8109,"/api/t/m/logs?after=%d"%L[-2]["s"]); chk("logs: after= returns only newer",[x["m"] for x in json.loads(b)["lines"]]==[ms[-1]],b)
    c,b=req(8109,"/api/t/m/logs?after=junk"); chk("logs: bad after= treated as 0",c==200 and len(json.loads(b)["lines"])==len(L),b)
    c,b=req(8109,"/api/t/nope/logs"); chk("logs: unknown target 404",c==404)
    os.rename(LF,LF+".1")
    with open(LF,"w") as f: f.write("after rotate\n")
    time.sleep(3)
    c,b=req(8109,"/api/t/m/logs?after=%d"%L[-1]["s"]); chk("logs: follows a rotated file",[x["m"] for x in json.loads(b)["lines"]]==["after rotate"],b)
finally: P.kill(); P.wait()
__import__("shutil").rmtree(D)

print("TOTAL",sum(c for _,c in R),"/",len(R))
