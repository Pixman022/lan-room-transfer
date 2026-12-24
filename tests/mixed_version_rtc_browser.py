"""Verify two exact Samewave frontends on one real loopback RTC room.

Only app observation and the QA picker are added by the harness. Signaling,
native RTC, route checks, ordinary Receive, and stream writes are not mocked.
"""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit
from urllib.request import build_opener, ProxyHandler

from playwright.sync_api import sync_playwright, TimeoutError as BrowserTimeout

BASE = "http://127.0.0.1:18745"
PRODUCTION = "87e3691775e51048bfca2bcc683503fb595f7f80"
# The workflow checks out the exact tested head; pass that SHA explicitly.

OBSERVE = """
window.__interopEvidence = () => {
  const [peer] = [...state.peers.values()];
  return {
    qa: QA_MODE,
    signal: state.ws?.readyState === WebSocket.OPEN,
    signalState: state.ws?.readyState ?? null,
    signalEntered: !!state.code,
    lastSignalError: state.lastSignalError || null,
    signalTransitions: signalHistory.map(e=>({event:e.event,value:e.value})).slice(-6),
    peerCount: state.peers.size,
    ready: !!(peer?.ready && peer.verified && peer.remoteReady &&
      peer.channel?.readyState === 'open' && peer.channel.ordered &&
      peer.pc instanceof RTCPeerConnection && peer.channel instanceof RTCDataChannel),
    route: peer?.routeInfo?.code,
    receiveStream: peer?.streamReceiveVersion || 0,
    receiveResume: peer?.streamResumeVersion || 0,
    jobs: state.jobs.map(j => ({name:j.name,stream:!!j.streamMode,size:j.size,
      received:j.received,saved:!!j.streamSaved,hasDownload:!!j.url})),
  };
};
window.__interopPin = () => {
  const [peer] = [...state.peers.values()];
  if (!window.__interopEvidence().ready) throw Error('cannot pin unverified channel');
  const channel = peer.channel, socket = state.ws, code = state.code, messages = [];
  channel.addEventListener('message', event => {
    if (typeof event.data !== 'string') return;
    const data = JSON.parse(event.data);
    if (data.kind?.startsWith('stream-') || data.kind === 'request-file') {
      messages.push({kind:data.kind,version:data.version,
        hasResumeVersion:Object.hasOwn(data,'resumeVersion'), hasOffset:Object.hasOwn(data,'offset')});
    }
  });
  window.__interopOnOriginal = () => ({messages, same:
    state.code === code && state.ws === socket && state.peers.get(peer.id) === peer &&
    peer.channel === channel && window.__interopEvidence().ready});
};
window.__interopPicker = async allow => {
  const root = await navigator.storage.getDirectory();
  const handle = allow ? await root.getFileHandle('mixed-version-fixture.bin',{create:true}) : null;
  let calls = 0;
  window.showSaveFilePicker = async () => {
    calls++;
    if (!handle) throw Error('unexpected streaming picker call');
    return handle;
  };
  window.__interopPickerCalls = () => calls;
  window.__interopRead = async () => {
    const file = await handle.getFile();
    const bytes = await file.arrayBuffer();
    return {size:file.size, sha256:Array.from(
      new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)),
      n=>n.toString(16).padStart(2,'0')).join('')};
  };
};
"""


def exact(root, revision):
    assert subprocess.check_output(["git","rev-parse","HEAD"], cwd=root, text=True).strip() == revision
    assert not subprocess.check_output(["git","status","--porcelain","--untracked-files=no"],
                                       cwd=root,text=True)


def shared_fixture_server(formal,candidate):
    # Preserve the real application routes and WebSocket handler. Only this
    # test-only loopback service selects a worktree's public assets by cookie.
    sys.path.insert(0,str(formal))
    import server
    from aiohttp import web
    public = (candidate/"public").resolve()

    @web.middleware
    async def candidate_frontend(request, handler):
        if request.method == "GET" and request.cookies.get("interop-fixture") == "candidate":
            if request.path == "/":
                return web.FileResponse(public/"index.html",headers={"Cache-Control":"no-store"})
            if request.path.startswith("/static/"):
                path = (public/request.path.removeprefix("/static/")).resolve()
                if public in path.parents and path.is_file():
                    headers = {"Cache-Control":"no-store"}
                    if path.suffix == ".mjs":
                        headers["Content-Type"] = "text/javascript"
                    return web.FileResponse(path,headers=headers)
        return await handler(request)

    app = server.create_app()
    app.middlewares.append(candidate_frontend)
    web.run_app(app,host="127.0.0.1",port=urlsplit(BASE).port)


@contextmanager
def loopback_server(formal,candidate):
    env = dict(os.environ)
    for name in ("PUBLIC_ORIGIN","RENDER_EXTERNAL_URL"):
        env.pop(name,None)
    child = subprocess.Popen([sys.executable,str(Path(__file__).resolve()),"--serve",
                              str(formal),str(candidate)],env=env,
                             stdout=subprocess.DEVNULL,stderr=subprocess.STDOUT)
    try:
        opener = build_opener(ProxyHandler({}))
        for _ in range(100):
            if child.poll() is not None:
                raise RuntimeError("loopback server stopped during startup")
            try:
                with opener.open(BASE+"/health", timeout=.2) as response:
                    assert json.load(response)["ok"] is True
                break
            except OSError:
                time.sleep(.05)
        else:
            raise RuntimeError("loopback server not ready")
        yield
    finally:
        child.terminate()
        child.wait(timeout=10)


def open_context(browser, root, use_candidate, qa):
    context = browser.new_context(locale="zh-CN", accept_downloads=True)
    if use_candidate:
        context.add_cookies([{"name":"interop-fixture","value":"candidate","url":BASE}])
    loaded = []
    errors = []
    def observe_app(route):
        response = route.fetch()
        assert response.ok,response.status
        source = response.body()
        assert source == (root/"public/app.js").read_bytes(), "app.js is not from the pinned revision"
        loaded.append(True)
        route.fulfill(response=response,body=source+b"\n"+OBSERVE.encode())
    context.route(BASE+"/static/app.js",observe_app)
    page = context.new_page()
    page.on("pageerror",lambda exc: errors.append(str(exc)))
    network = []
    def watch_socket(socket):
        network.append({"event":"websocket", "url":socket.url})
        socket.on("socketerror",lambda error: network.append({"event":"socketerror", "detail":str(error)}))
        socket.on("close",lambda _: network.append({"event":"websocket-close"}))
    page.on("websocket",watch_socket)
    page.on("requestfailed",lambda req: network.append({"event":"requestfailed", "detail":req.failure}))
    page_response = page.goto(BASE + ("/?qa=1" if qa else "/"))
    until(lambda:page.evaluate("typeof window.__interopEvidence === 'function'"),
          timeout=15, stage="pinned application observer")
    assert page_response.ok and page_response.body() == (root/"public/index.html").read_bytes()
    assert loaded == [True],loaded
    for asset in ("stream-protocol.js","stream-receive.js","checksum.js","route-policy.js"):
        fetched = context.request.get(BASE+"/static/"+asset)
        assert fetched.ok and fetched.body() == (root/"public"/asset).read_bytes(),asset
    assert page.evaluate("window.__interopEvidence().qa") is qa
    return context,page,errors,network


def until(predicate, *, timeout, stage):
    deadline = time.monotonic()+timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(.15)
    raise TimeoutError(stage)


def evidence(page):
    return page.evaluate("window.__interopEvidence()")


def original(page):
    row = page.evaluate("window.__interopOnOriginal()")
    assert row["same"], row
    return row["messages"]


def enter_room(a,b,diagnostics):
    code = str(secrets.randbelow(9000)+1000)
    for page,(name,errors,network) in zip((a,b),diagnostics):
        pairing = page.locator("#room-code-input")
        pairing.fill(code)
        assert pairing.input_value() == code
        page.locator("#enter-room").click()
        try:
            page.locator("#room-screen").wait_for(state="visible",timeout=15000)
        except BrowserTimeout:
            print("MIXED_RTC_ENTRY_FAILED",json.dumps({"side":name,
                "sameCode":pairing.input_value()==code, "invalid":pairing.get_attribute("aria-invalid"),
                "feedback":page.locator("#feedback").text_content(),
                "toast":page.locator("#toast-message").text_content(),
                "network":network, "pageErrors":errors, "state":evidence(page)},
                ensure_ascii=False),flush=True)
            raise
    for page in (a,b):
        def ready():
            state = evidence(page)
            return state["signal"] and state["peerCount"] == 1 and state["ready"]
        try:
            until(ready,timeout=50,stage="verified native RTC")
        except TimeoutError:
            print("MIXED_RTC_ROUTE_BLOCKED",json.dumps([evidence(a),evidence(b)]),flush=True)
            raise
        page.evaluate("window.__interopPin()")
    routes = [evidence(p)["route"] for p in (a,b)]
    assert all(routes), routes
    return routes


def row_for(page, name):
    rows = page.locator("#incoming-requests .file-row")
    return rows.filter(has=page.get_by_text(name, exact=True))


def ordinary_save(page, fixture):
    row = row_for(page,fixture.name)
    row.get_by_role("button",name="接收",exact=True).click(timeout=15000)
    link = row.locator("a.download-link")
    link.wait_for(state="visible",timeout=45000)
    with page.expect_download(timeout=45000) as event:
        link.click(timeout=15000)
    assert event.value.suggested_filename == fixture.name
    source_bytes = fixture.read_bytes()
    downloaded = Path(event.value.path()).read_bytes()
    digest = hashlib.sha256(downloaded).hexdigest()
    assert len(downloaded) == len(source_bytes) and digest == hashlib.sha256(source_bytes).hexdigest()
    job = [j for j in evidence(page)["jobs"] if j["name"] == fixture.name]
    assert len(job) == 1 and job[0]["hasDownload"] and not job[0]["stream"] and not job[0]["saved"],job
    return {"bytes":len(downloaded),"sha256":digest}


def assert_no_stream_entry(row):
    for label in ("接收并保存（测试）","重新选择保存位置"):
        assert row.get_by_role("button",name=label,exact=True).count() == 0


def unflagged_mixed(a,b,folder):
    # Exercise the shipped defaults even when Chromium has a picker.
    for page in (a,b):
        page.evaluate("window.__interopPicker(false)")
        page.locator("#qa-panel").wait_for(state="hidden")
    a_file,b_file=folder/"formal-default.bin",folder/"candidate-default.bin"
    for file,data in ((a_file,b"formal-default"),(b_file,b"candidate-default")):
        file.write_bytes(data)
    a.locator("#send-files").set_input_files(str(a_file))
    b.locator("#send-files").set_input_files(str(b_file))
    for page,file in ((a,b_file),(b,a_file)):
        row=row_for(page,file.name)
        row.get_by_role("button",name="接收",exact=True).wait_for(timeout=15000)
        assert_no_stream_entry(row)
        assert row.get_by_role("button",name="检测流式支持",exact=True).count()==0
        assert page.locator(".stream-probe-feedback").count()==0
        assert original(page) == [] and evidence(page)["jobs"] == []
    checks={"formalToCandidate":ordinary_save(b,a_file),"candidateToFormal":ordinary_save(a,b_file)}
    for page in (a,b):
        assert [m["kind"] for m in original(page)] == ["request-file"]
        assert page.evaluate("window.__interopPickerCalls()")==0
    return checks


def normal_mixed(a,b,folder):
    # The candidate can probe, but stable defaults must neither answer nor
    # enable stream receive without explicit QA mode on the stable sender.
    b.evaluate("window.__interopPicker(false)")
    stable_file, qa_file = folder/"from-formal.bin",folder/"from-qa.bin"
    for f, value in ((stable_file,b"P"),(qa_file,b"Q")):
        f.write_bytes(value*(1024*1024)+f.name.encode())
    a.locator("#send-files").set_input_files(str(stable_file))
    candidate_row = row_for(b,stable_file.name)
    candidate_row.get_by_role("button",name="检测流式支持",exact=True).click(timeout=15000)
    checking = candidate_row.get_by_role("button",name="检测中…",exact=True)
    checking.wait_for(timeout=3000)
    assert checking.is_disabled()
    assert candidate_row.get_by_role("button",name="接收",exact=True).is_enabled()
    until(lambda: any(x["kind"] == "stream-hello" for x in original(a)),
          timeout=15,stage="stable endpoint received explicit capability probe")
    hint=b.locator(".stream-probe-feedback").get_by_text(
        "未确认对端支持流式接收，可使用普通接收。",exact=True)
    hint.wait_for(timeout=8000)
    assert hint.count() == 1
    assert candidate_row.get_by_role("button",name="重新检测",exact=True).is_enabled()
    a.locator("#qa-panel").wait_for(state="hidden")
    assert_no_stream_entry(candidate_row)
    assert evidence(a)["jobs"] == evidence(b)["jobs"] == []
    b.locator("#send-files").set_input_files(str(qa_file))
    stable_row = row_for(a,qa_file.name)
    stable_row.get_by_role("button",name="接收",exact=True).wait_for(timeout=15000)
    assert_no_stream_entry(stable_row)
    assert stable_row.get_by_role("button",name="检测流式支持",exact=True).count() == 0
    assert evidence(a)["jobs"] == evidence(b)["jobs"] == []
    assert [m["kind"] for m in original(a)] == ["stream-hello"]
    assert original(b) == []
    candidate_row.get_by_role("button",name="重新检测",exact=True).click()
    checking.wait_for(timeout=3000)
    assert checking.is_disabled() and hint.count() == 0
    assert evidence(a)["jobs"] == evidence(b)["jobs"] == []
    checks = {"formalToQa":ordinary_save(b,stable_file),"qaToFormal":ordinary_save(a,qa_file)}
    checks["probeTimeoutAndManualRecheck"] = True
    assert evidence(b)["receiveStream"] == 0 and evidence(b)["receiveResume"] == 0
    assert b.evaluate("window.__interopPickerCalls()") == 0
    assert [m["kind"] for m in original(a)] == ["stream-hello","stream-hello","request-file"]
    assert [m["kind"] for m in original(b)] == ["request-file"]
    return checks


def older_qa_stream(a,b,folder):
    # QA mode on the installed stable asset supports base streaming, but
    # must not be mistaken for stream resume support by the newer receiver.
    b.evaluate("window.__interopPicker(true)")
    fixture = folder/"older-qa-stream.bin"
    fixture.write_bytes(b"L"*(1024*1024)+b"last")
    a.locator("#send-files").set_input_files(str(fixture))
    row = row_for(b,fixture.name)
    row.get_by_role("button",name="检测流式支持",exact=True).click(timeout=15000)
    stream = row.get_by_role("button",name="接收并保存（测试）",exact=True)
    stream.wait_for(timeout=15000)
    status = evidence(b)
    assert status["receiveStream"] == 1 and status["receiveResume"] == 0 and status["jobs"] == [],status
    cap = [m for m in original(b) if m["kind"] == "stream-capability"]
    assert len(cap) == 1 and cap[0]["version"] == 1 and not cap[0]["hasResumeVersion"],cap
    stream.click(timeout=15000)
    row.locator(".transfer-status.saved").wait_for(timeout=45000)
    file = b.evaluate("window.__interopRead()")
    source = fixture.read_bytes()
    assert file["size"] == len(source) and file["sha256"] == hashlib.sha256(source).hexdigest()
    status = evidence(b)["jobs"]
    assert status == [{"name":fixture.name,"stream":True,"size":len(source),
                       "received":len(source),"saved":True,"hasDownload":False}],status
    assert b.evaluate("window.__interopPickerCalls()") == 1
    controls = original(a)
    assert not any(m["kind"] == "request-file" for m in controls),controls
    requests = [m for m in controls if m["kind"] == "stream-request"]
    assert len(requests) == 1 and not requests[0]["hasResumeVersion"] and not requests[0]["hasOffset"],requests
    original(b)
    return {**file,"negotiatedStreamVersion":1,"negotiatedResumeVersion":0}


def main():
    candidate_sha, before, candidate = sys.argv[1:]
    before,candidate=Path(before).resolve(),Path(candidate).resolve()
    exact(before,PRODUCTION)
    exact(candidate,candidate_sha)
    assert (before/"server.py").read_bytes() == (candidate/"server.py").read_bytes()
    with loopback_server(before,candidate),sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        try:
            for legacy_qa,candidate_qa,scenario in ((False,False,unflagged_mixed),
                    (False,True,normal_mixed),(True,True,older_qa_stream)):
                ac,a,ae,an = open_context(browser,before,False,legacy_qa)
                bc,b,be,bn = open_context(browser,candidate,True,candidate_qa)
                try:
                    routes = enter_room(a,b,(("formal",ae,an),("candidate",be,bn)))
                    with tempfile.TemporaryDirectory() as d:
                        result = scenario(a,b,Path(d))
                    assert not ae and not be,(ae,be)
                    print("SAMEWAVE_MIXED_VERSION_NATIVE",json.dumps({
                        "result":"passed","scenario":scenario.__name__,"formal":PRODUCTION,
                        "candidate":candidate_sha,"browser":browser.version,"routes":routes,
                        "ordinaryBrowserDownloadsOrOpfsReadback":result}),flush=True)
                finally:
                    bc.close()
                    ac.close()
        finally:
            browser.close()


if __name__ == "__main__":
    if sys.argv[1:2] == ["--serve"]:
        shared_fixture_server(*(Path(value).resolve() for value in sys.argv[2:]))
    else:
        main()
