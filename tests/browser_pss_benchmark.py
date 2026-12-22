"""Opt-in loopback-only whole-Chromium PSS A/B for Samewave ordinary Receive."""
import argparse, hashlib, json, os, secrets, statistics, subprocess, sys, tempfile, threading, time
from pathlib import Path
from urllib.request import build_opener, ProxyHandler
from playwright.sync_api import sync_playwright

PORT = 18765
BASE = f"http://127.0.0.1:{PORT}"
SIZE = 100 * 1024**2 + 19
OBS = """
window.__pssBench = () => ({
  signal: state.ws?.readyState === WebSocket.OPEN,
  peers: [...state.peers.values()].map(p => ({
    ready: !!p.ready && !!p.verified && !!p.remoteReady,
    channel: p.channel?.readyState,
    native: p.pc instanceof RTCPeerConnection && p.channel instanceof RTCDataChannel,
    route: p.routeInfo?.code
  })),
  job: state.jobs.map(j => ({received:j.received,status:j.status,hasSave:!!j.url}))
});

window.__pssSynthetic=([name,size,digest])=>{
  if (location.origin !== 'http://127.0.0.1:18765') throw Error('fixture requires loopback');
  const peer={id:'bench-source',name:'Fixture',verified:true,ready:true,remoteReady:true,generation:'fixture',
    attemptHistory:[],startedAt:Date.now(),pc:{connectionState:'connected',iceConnectionState:'connected',
      close(){}},channel:{readyState:'open',ordered:true,bufferedAmount:0}};
  const offerId='bench-offer', fileId='bench-file';
  const deliver=msg=>receiveChannel(peer,JSON.stringify(msg));
  peer.channel.send=data=>{
    const msg=JSON.parse(data);
    if(msg.kind!=='request-file')return;
    queueMicrotask(async()=>{
      try{
        await deliver({kind:'file-request-ack',offerId,fileId});
        await deliver({kind:'file-start',offerId,fileId,size});
        for(let offset=0;offset<size;offset+=CHUNK_SIZE){
          const frame=new Uint8Array(Math.min(CHUNK_SIZE,size-offset)).fill(83);
          if(offset+frame.length===size)frame[frame.length-1]=123;
          handleBinary(peer,frame.buffer);
          if((offset/CHUNK_SIZE+1)%64===0)await new Promise(r=>setTimeout(r,1));
        }
        await deliver({kind:'file-end',offerId,fileId,sha256:digest});
      }catch(error){window.__pssFixtureError=String(error)}
    });
  };
  state.peers.set(peer.id,peer);
  return deliver({kind:'file-list',offerId,files:[{id:fileId,name,size,digest}]});
};

"""

def tree(pid):
    relationships = {}
    for p in Path("/proc").glob("[0-9]*"):
        try:
            parent = int((p / "stat").read_text().rpartition(")")[2].split()[1])
            relationships.setdefault(parent, []).append(int(p.name))
        except (OSError, ValueError, IndexError):
            pass
    q, i = [pid], 0
    while i < len(q):
        q.extend(relationships.get(q[i], ()))
        i += 1
    return q

def sample_pss(pid):
    total, got = 0, 0
    pids = tree(pid)
    for p in pids:
        try:
            with open(f"/proc/{p}/smaps_rollup") as f:
                for line in f:
                    if line.startswith("Pss:"):
                        got += 1
                        total += int(line.split()[1])
                        break
        except OSError:
            pass
    return {"pssKiB": total, "read": got, "processes": len(pids)}

def blob_alloc(profile):
    # Best-effort observed allocation; only visible profile blob_storage.
    return sum(p.stat().st_blocks * 512 for d in profile.glob("**/blob_storage")
               for p in d.glob("**/*") if p.is_file())

def sha(p):
    with p.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def run(pw, root, fixture, binary, sample_dir, synthetic):
    env = {**os.environ, "HOST": "127.0.0.1", "PORT": str(PORT)}
    for v in ("PUBLIC_ORIGIN", "RENDER_EXTERNAL_URL"):
        env.pop(v, None)
    serv = subprocess.Popen([sys.executable, "server.py"], cwd=root, env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    try:
        opener = build_opener(ProxyHandler({}))
        for _ in range(100):
            if serv.poll() is not None:
                raise RuntimeError("isolated loopback server failed")
            try:
                with opener.open(BASE + "/health", timeout=.2) as r:
                    assert json.load(r)["ok"] is True
                break
            except OSError:
                time.sleep(.05)
        else:
            raise RuntimeError("loopback server not ready")
        opts = {"executable_path": binary} if binary else {}
        with tempfile.TemporaryDirectory(prefix="download-", dir=sample_dir) as d:
            browser = pw.chromium.launch(headless=True, downloads_path=d, **opts)
            try:
                cdp = browser.new_browser_cdp_session()
                proc = next(int(x["id"]) for x in cdp.send("SystemInfo.getProcessInfo")["processInfo"]
                            if x["type"] == "browser")
                argv = Path(f"/proc/{proc}/cmdline").read_bytes().split(b"\0")
                profile = Path(next(x.split(b"=",1)[1].decode() for x in argv
                                    if x.startswith(b"--user-data-dir=")))
                app = (root / "public/app.js").read_bytes()
                def observe(route):
                    response = route.fetch()
                    assert response.body() == app, "served app bytes do not match pinned checkout"
                    route.fulfill(response=response, body=app + b"\n" + OBS.encode())
                pages = []
                code = "RSS" + secrets.token_hex(5).upper()
                errors = []
                for _ in range(1 if synthetic else 2):
                    c = browser.new_context(accept_downloads=True)
                    c.route("**/static/app.js", observe)
                    page = c.new_page()
                    page.on("pageerror", lambda err: errors.append(str(err)))
                    page.goto(BASE)
                    page.wait_for_function("typeof window.__pssBench==='function'")
                    page.locator("#room-code-input").fill(code)
                    page.locator("#enter-room").click()
                    page.locator("#room-screen").wait_for(state="visible", timeout=15000)
                    pages.append(page)
                a,b = (pages[0],pages[0]) if synthetic else pages
                if synthetic:
                    b.evaluate("x => window.__pssSynthetic(x)",[fixture.name,SIZE,sha(fixture)])
                def evidence():
                    return [p.evaluate("window.__pssBench()") for p in pages]
                def ready(rows):
                    return all(x["signal"] and len(x["peers"]) == 1 and x["peers"][0]["ready"]
                               and (x["peers"][0]["native"] != synthetic) and x["peers"][0]["channel"] == "open"
                               for x in rows)
                until = time.monotonic() + 50
                while not ready(before := evidence()):
                    if time.monotonic() >= until:
                        return {"result":"blocked","stage":"verified native direct path",
                                "browser":browser.version,"evidence":before,"pageErrors":errors}
                    time.sleep(.2)
                if not synthetic:
                    a.locator("#send-files").set_input_files(str(fixture))
                row = b.locator("#incoming-requests .file-row").filter(has_text=fixture.name)
                receive = row.get_by_role("button", name="接收", exact=True)
                link = row.locator("a.download-link")
                receive.wait_for()
                data, phase = [], ["before"]
                halted = threading.Event()
                def collect():
                    while not halted.is_set():
                        state = phase[0]
                        try:
                            disk = blob_alloc(profile)
                        except OSError:
                            disk = None
                        data.append({"phase":state, "blobDiskBytes":disk,
                                     **sample_pss(proc)})
                        halted.wait(.075)
                thread = threading.Thread(target=collect)
                thread.start()
                try:
                    time.sleep(.45)
                    phase[0] = "receive"
                    started = time.monotonic()
                    receive.click(timeout=15000)
                    link.wait_for(state="visible", timeout=90000)
                    seconds = time.monotonic() - started
                    phase[0] = "retained"
                    time.sleep(.5)
                    phase[0] = "save"
                    with b.expect_download(timeout=90000) as download:
                        link.click(timeout=15000)
                    saved = Path(download.value.path())
                    assert saved.stat().st_size == SIZE and sha(saved) == sha(fixture)
                    assert download.value.suggested_filename == fixture.name
                    assert ready(after := evidence()) and not errors and not b.evaluate("window.__pssFixtureError || null"), (after, errors)
                    phase[0] = "clear"
                    b.context.close() # Release receiver and its retained download cache.
                    time.sleep(.75)
                finally:
                    halted.set()
                    thread.join(timeout=20)
                phases = {}
                for label in ("before", "receive", "retained", "save", "clear"):
                    values = [x for x in data if x["phase"] == label and x["read"] == x["processes"]]
                    if not values:
                        raise RuntimeError(f"No complete process-tree PSS samples in {label}")
                    phases[label] = {
                      "samples":len(values),
                      "medianPssMiB":round(statistics.median(x["pssKiB"] for x in values)/1024, 2),
                      "peakPssMiB":round(max(x["pssKiB"] for x in values)/1024, 2),
                      "observedBlobDiskMiB":round(max((x["blobDiskBytes"] or 0) for x in values)/1024**2, 2)
                    }
                return {"result":"passed","browser":browser.version,"bytes":SIZE,"sha256":sha(fixture),
                        "scope":"synthetic receive and real Blob/Save, no WebRTC" if synthetic else "whole-browser verified loopback WebRTC and actual Save",
                        "routes":[x["peers"][0]["route"] for x in before],
                        "seconds":round(seconds,3),"phases":phases}
            finally:
                browser.close()
    finally:
        serv.terminate()
        serv.wait(timeout=10)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--browser-binary", default=os.environ.get("CHROMIUM_BINARY"))
    parser.add_argument("--synthetic", action="store_true", help="loopback receive-and-save fixture; no native transport")
    parser.add_argument("--repeats", type=int, default=3, choices=(1,2,3))
    parser.add_argument("baseline",type=Path)
    parser.add_argument("candidate",type=Path)
    args=parser.parse_args()
    revisions=(("baseline",args.baseline.resolve(),"a027e758fcbcafb25b1b79a96f28bc2fd3e48bdd"),
               ("candidate",args.candidate.resolve(),"12c34dc14fbea8d5271711358997d54e6ccf7969"))
    for _, root, pin in revisions:
        assert subprocess.check_output(["git","rev-parse","HEAD"],cwd=root,text=True).strip()==pin
        assert not subprocess.check_output(["git","status","--porcelain","--untracked-files=no"],cwd=root,text=True)
    with tempfile.TemporaryDirectory(prefix="samewave-pss-") as d, sync_playwright() as p:
        fixture=Path(d)/"synthetic-100-mib.bin"
        with fixture.open("wb") as out:
            # File path upload avoids copying the entire input through Playwright.
            block=b"S"*(1024**2)
            for i in range(100):
                out.write(block)
            out.write(b"S"*18 + b"{")
        assert fixture.stat().st_size == SIZE
        for i in range(args.repeats):
            for label, root, pin in revisions[::(-1 if i%2 else 1)]:
                result = run(p, root, fixture, args.browser_binary, d, args.synthetic)
                print("SAMEWAVE_BROWSER_PSS",json.dumps({"arm":label,"sha":pin,"trial":i+1,**result}),flush=True)
                if result["result"] == "blocked":
                    return 2
    return 0
if __name__ == "__main__":
    raise SystemExit(main())
