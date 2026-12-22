"""Opt-in loopback-only whole-Chromium PSS A/B for Samewave ordinary Receive."""
import argparse, hashlib, json, os, secrets, shutil, statistics, subprocess, sys, tempfile, threading, time
from pathlib import Path
from urllib.request import build_opener, ProxyHandler
from playwright.sync_api import sync_playwright

PORT = 18765
BASE = f"http://127.0.0.1:{PORT}"
GIB = 1024**3
MIB = 1024**2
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

window.__pssPinConnection = () => {
  const [peer] = [...state.peers.values()];
  if (state.peers.size !== 1 || !(peer?.channel instanceof RTCDataChannel) ||
      !peer.verified || !peer.ready || !peer.remoteReady || !state.code) throw Error('not ready to pin');
  const ws = state.ws, code = state.code, channel = peer.channel;
  window.__pssSameConnection = () => state.code === code && state.ws === ws &&
    ws.readyState === WebSocket.OPEN && state.peers.size === 1 &&
    [...state.peers.values()][0] === peer && peer.channel === channel &&
    channel.readyState === 'open' && peer.verified && peer.ready && peer.remoteReady;
};
window.__pssBatchObserve=(names)=>{
  const milestones=[];
  const snapshot=()=>{
    const items=state.jobs.filter(job=>names.includes(job.name));
    const verified=items.filter(job=>job.url && job.status==='校验通过，点击保存');
    return {at:performance.now(), completed:verified.length,
      completedBytes:verified.reduce((n,job)=>n+job.received,0),
      inProgressBytes:items.filter(job=>!job.url).reduce((n,job)=>n+job.received,0),
      jobs:items.map(job=>({name:job.name,received:job.received,verified:!!job.url,status:job.status}))};
  };
  const observer=new MutationObserver(()=>{
    const sample=snapshot();
    if(sample.completed>milestones.length) milestones.push(sample);
  });
  observer.observe(document.getElementById('incoming-requests'),{childList:true,subtree:true});
  window.__pssBatchSnapshot=()=>({milestones,snapshot:snapshot()});
};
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

def run(pw, root, fixture, binary, sample_dir, synthetic, retention=None, batch=None):
    size = fixture.stat().st_size
    download_timeout = 180000 if size > 100 * MIB + 19 else 90000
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
                    b.evaluate("x => window.__pssSynthetic(x)",[fixture.name,size,sha(fixture)])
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
                b_listing = b.locator("#incoming-requests .file-row")
                def incoming(file):
                    return b_listing.filter(has=b.get_by_text(file.name, exact=True))
                def save_actual(file):
                    target = Path(d) / file.name
                    with b.expect_download(timeout=download_timeout) as event:
                        incoming(file).locator("a.download-link").click(timeout=15000)
                    assert event.value.suggested_filename == file.name
                    event.value.save_as(target)
                    event.value.delete()
                    assert target.stat().st_size == file.stat().st_size and sha(target) == sha(file)
                    return target
                if batch:
                    names = [x.name for x in batch]
                    sizes = [x.stat().st_size for x in batch]
                    for page in pages:
                        page.evaluate("window.__pssPinConnection()")
                    a.locator("#send-files").set_input_files([str(x) for x in batch])
                    for file in batch:
                        incoming(file).get_by_role("button", name="接收", exact=True).wait_for(timeout=15000)
                    control = b.locator("#incoming-requests").get_by_role("button", name="接收全部 (3)", exact=True)
                    control.wait_for(timeout=15000)
                    b.evaluate("names=>window.__pssBatchObserve(names)", names)
                    def connection_intact():
                        return all(page.locator("#room-screen").is_visible() and
                                   page.evaluate("window.__pssSameConnection()") for page in pages)
                    def take_pss():
                        for _ in range(7):
                            value = sample_pss(proc)
                            if value["read"] and value["read"] == value["processes"]:
                                return {**value,"pssMiB":round(value["pssKiB"]/1024,2)}
                            time.sleep(.015)
                        raise RuntimeError("No complete process-tree PSS observation")
                    before_batch = take_pss()
                    control.click(timeout=15000)
                    measurements = []
                    for index in range(1, 4):
                        b.wait_for_function("n=>window.__pssBatchSnapshot().milestones.length>=n",
                                            arg=index, timeout=download_timeout)
                        before_pss = b.evaluate("window.__pssBatchSnapshot()")
                        value = take_pss()
                        after_pss = b.evaluate("window.__pssBatchSnapshot()")
                        milestone = before_pss["milestones"][index-1]
                        assert milestone["completed"] == index
                        assert milestone["completedBytes"] == sum(sizes[:index])
                        assert [x["name"] for x in milestone["jobs"] if x["verified"]] == names[:index]
                        # Measurement is taken just after the rendered event, never claimed to be an atomic OS snapshot.
                        assert before_pss["snapshot"]["completed"] == index == after_pss["snapshot"]["completed"]
                        assert connection_intact() and not errors
                        measurements.append({"completed":index,"completedBytes":milestone["completedBytes"],
                            "milestoneInProgressBytes":milestone["inProgressBytes"],
                            "inProgressBytesAroundPss":[before_pss["snapshot"]["inProgressBytes"],
                                                       after_pss["snapshot"]["inProgressBytes"]],
                            "eventToPssWindowMs":[round(before_pss["snapshot"]["at"]-milestone["at"],1),
                                                  round(after_pss["snapshot"]["at"]-milestone["at"],1)],**value})
                    ending = b.evaluate("window.__pssBatchSnapshot().snapshot")
                    assert len(ending["jobs"]) == 3 and ending["completedBytes"] == sum(sizes)
                    assert all(incoming(x).locator("a.download-link").is_visible() for x in batch)
                    assert not errors and connection_intact()
                    # No Save or Clear action was used during the batch. Only now download the three actual files.
                    downloaded = []
                    for file in batch:
                        saved = save_actual(file)
                        downloaded.append({"name":file.name,"bytes":saved.stat().st_size,"sha256":sha(saved)})
                    assert connection_intact() and not errors
                    return {"result":"passed","browser":browser.version,"routeVerdicts":[x["peers"][0]["route"] for x in before],
                            "sameOriginalVerifiedChannelAndRoom":True,"receiveAllClicks":1,
                            "postBatchVerifiedDownloads":downloaded,"preBatch":before_batch,"milestones":measurements}
                if retention:
                    arm, first = retention
                    for page in pages:
                        page.evaluate("window.__pssPinConnection()")
                    a.locator("#send-files").set_input_files([str(first), str(fixture)])
                    first_item, second_item = incoming(first), incoming(fixture)
                    second_item.get_by_role("button", name="接收", exact=True).wait_for(timeout=15000)
                    first_item.get_by_role("button", name="接收", exact=True).click(timeout=15000)
                    first_item.locator("a.download-link").wait_for(timeout=download_timeout)
                    first_saved = save_actual(first)
                    if arm == "clear":
                        b.locator("#clear-download-cache").click(timeout=15000)
                        assert "已保存到设备的文件" in b.locator("#action-confirm-message").inner_text()
                        b.locator("#action-confirm-accept").click(timeout=15000)
                        first_item.locator("a.download-link").wait_for(state="detached", timeout=15000)
                    else:
                        first_item.locator("a.download-link").wait_for(timeout=15000)
                    # The same settling period starts at each arm's established A-link state.
                    time.sleep(1)
                    assert first_saved.stat().st_size == first.stat().st_size and sha(first_saved) == sha(first)
                    assert first_item.locator("a.download-link").count() == int(arm == "retain")
                    assert second_item.get_by_role("button", name="接收", exact=True).is_enabled()
                    assert all(page.locator("#room-screen").is_visible() and
                               page.evaluate("window.__pssSameConnection()") for page in pages)
                elif not synthetic:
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
                    link.wait_for(state="visible", timeout=download_timeout)
                    seconds = time.monotonic() - started
                    phase[0] = "retained"
                    time.sleep(.5)
                    phase[0] = "save"
                    if retention:
                        save_actual(fixture)
                        assert first_saved.stat().st_size == first.stat().st_size and sha(first_saved) == sha(first)
                        assert first_item.locator("a.download-link").count() == int(arm == "retain")
                        assert second_item.locator("a.download-link").is_visible()
                        assert all(page.locator("#room-screen").is_visible() and
                                   page.evaluate("window.__pssSameConnection()") for page in pages)
                    else:
                        with b.expect_download(timeout=download_timeout) as download:
                            link.click(timeout=15000)
                        saved = Path(download.value.path())
                        assert saved.stat().st_size == size and sha(saved) == sha(fixture)
                        assert download.value.suggested_filename == fixture.name
                    assert ready(after := evidence()) and not errors and not b.evaluate("window.__pssFixtureError || null"), (after, errors)
                    if not retention:
                        phase[0] = "receiverContextTeardown"
                        b.context.close() # Ordinary one-file teardown probe only.
                        time.sleep(.75)
                finally:
                    halted.set()
                    thread.join(timeout=20)
                phases = {}
                labels = ("before", "receive", "retained", "save")
                if not retention:
                    labels += ("receiverContextTeardown",)
                for label in labels:
                    values = [x for x in data if x["phase"] == label and x["read"] == x["processes"]]
                    if not values:
                        raise RuntimeError(f"No complete process-tree PSS samples in {label}")
                    phases[label] = {
                      "samples":len(values),
                      "medianPssMiB":round(statistics.median(x["pssKiB"] for x in values)/1024, 2),
                      "peakPssMiB":round(max(x["pssKiB"] for x in values)/1024, 2),
                      "observedBlobDiskMiB":round(max((x["blobDiskBytes"] or 0) for x in values)/1024**2, 2)
                    }
                return {"result":"passed","browser":browser.version,"bytes":size,"sha256":sha(fixture),
                        "scope":"synthetic receive and real Blob/Save, no WebRTC" if synthetic else "whole-browser verified loopback WebRTC and actual Save",
                        "routes":[x["peers"][0]["route"] for x in before],
                        "clickToSaveReadySeconds":round(seconds,3),"phases":phases,
                        **({"aBytes":first.stat().st_size,"aSha256":sha(first),
                            "aDownloadPersists":True, "aLinkRetained":arm == "retain",
                            "sameOriginalVerifiedChannel":True} if retention else {})}
            finally:
                browser.close()
    finally:
        serv.terminate()
        serv.wait(timeout=10)

def preflight(stage):
    env = Path("/proc/meminfo").read_text().splitlines()
    host = int(next(line.split()[1] for line in env if line.startswith("MemAvailable:"))) * 1024
    available = [host]
    cgroups = [line.split(":", 2) for line in Path("/proc/self/cgroup").read_text().splitlines()]
    for _, controllers, name in cgroups:
        if controllers and "memory" not in controllers.split(","):
            continue
        base = Path("/sys/fs/cgroup/memory" if controllers else "/sys/fs/cgroup")
        here = base / name.lstrip("/")
        # A memory ceiling can be set at any ancestor, not just on this process's cgroup.
        for current in [here, *[x for x in here.parents if x == base or base in x.parents]]:
            ceiling = current / ("memory.limit_in_bytes" if controllers else "memory.max")
            used = current / ("memory.usage_in_bytes" if controllers else "memory.current")
            if ceiling.is_file() and used.is_file():
                value = ceiling.read_text().strip()
                if value != "max":
                    available.append(max(0, int(value) - int(used.read_text())))
    # A delegated cgroup namespace can expose its root under /sys/fs/cgroup.
    root_ceiling, root_used = Path("/sys/fs/cgroup/memory.max"), Path("/sys/fs/cgroup/memory.current")
    if root_ceiling.is_file() and root_used.is_file():
        value = root_ceiling.read_text().strip()
        if value != "max":
            available.append(max(0, int(value) - int(root_used.read_text())))
    disk = shutil.disk_usage(tempfile.gettempdir()).free
    effective = min(available)
    enough = disk >= 4 * GIB and effective >= 3 * GIB
    print("SAMEWAVE_BROWSER_PSS_PREFLIGHT", json.dumps({
        "stage": stage, "result": "passed" if enough else "blocked",
        "freeDiskMiB": disk // MIB, "hostAvailableMemoryMiB": host // MIB,
        "effectiveAvailableMemoryMiB": effective // MIB,
        "minimumDiskMiB": 4096, "minimumMemoryMiB": 3072}), flush=True)
    return enough

def retention_benchmark(args):
    pin = "12c34dc14fbea8d5271711358997d54e6ccf7969"
    root = args.baseline.resolve()
    assert subprocess.check_output(["git","rev-parse","HEAD"],cwd=root,text=True).strip() == pin
    assert not subprocess.check_output(["git","status","--porcelain","--untracked-files=no"],cwd=root,text=True)
    if not preflight("retention-before-fixtures"):
        return 2
    with tempfile.TemporaryDirectory(prefix="samewave-retention-") as folder, sync_playwright() as p:
        first, second = (Path(folder) / n for n in ["retain-cache-a.bin", "retain-cache-b.bin"])
        for path, value in ((first,b"A"),(second,b"B")):
            with path.open("wb") as out:
                block = value * MIB
                for _ in range(100):
                    out.write(block)
                out.write(value * 19)
        assert first.stat().st_size == second.stat().st_size == 100 * MIB + 19
        assert sha(first) != sha(second)
        for i in range(args.repeats):
            for arm in ("retain","clear")[::(-1 if i%2 else 1)]:
                if not preflight(f"retention-{arm}-{i+1}"):
                    return 2
                result = run(p,root,second,args.browser_binary,folder,False,(arm,first))
                print("SAMEWAVE_RETENTION_PSS",json.dumps({"arm":arm,"sha":pin,"trial":i+1,**result}),flush=True)
                if result["result"] == "blocked":
                    return 2
    return 0

def batch_benchmark(args):
    pin = "12c34dc14fbea8d5271711358997d54e6ccf7969"
    root = args.baseline.resolve()
    assert subprocess.check_output(["git","rev-parse","HEAD"],cwd=root,text=True).strip() == pin
    assert not subprocess.check_output(["git","status","--porcelain","--untracked-files=no"],cwd=root,text=True)
    if not preflight("batch-before-fixtures"):
        return 2
    with tempfile.TemporaryDirectory(prefix="samewave-batch-") as folder, sync_playwright() as p:
        files=[]
        for value in [b"A",b"B",b"C"]:
            path=Path(folder)/f"receive-all-{value.decode().lower()}.bin"
            with path.open("wb") as out:
                block = value * MIB
                for _ in range(100):
                    out.write(block)
                out.write(value * 19)
            assert path.stat().st_size == 100 * MIB + 19
            files.append(path)
        assert len({sha(path) for path in files}) == 3
        for i in range(args.repeats):
            if not preflight(f"batch-trial-{i+1}"):
                return 2
            result=run(p,root,files[-1],args.browser_binary,folder,False,batch=files)
            print("SAMEWAVE_RECEIVE_ALL_PSS",json.dumps({"sha":pin,"trial":i+1,**result}),flush=True)
            if result["result"] == "blocked":
                return 2
    return 0

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--browser-binary", default=os.environ.get("CHROMIUM_BINARY"))
    parser.add_argument("--synthetic", action="store_true", help="loopback receive-and-save fixture; no native transport")
    parser.add_argument("--batch", action="store_true", help="one native Receive All, three 100 MiB files, milestone PSS")
    parser.add_argument("--retention", action="store_true", help="same native runtime: retain saved A versus footer Clear before B")
    parser.add_argument("--size-mib", type=int, choices=(100, 500), default=100)
    parser.add_argument("--repeats", type=int, default=3, choices=(1,2,3))
    parser.add_argument("baseline",type=Path)
    parser.add_argument("candidate",type=Path)
    args=parser.parse_args()
    if args.batch:
        if args.synthetic or args.retention or args.size_mib != 100:
            parser.error("batch requires native 100 MiB files")
        if args.baseline.resolve() != args.candidate.resolve():
            parser.error("batch uses a single exact checkout")
        return batch_benchmark(args)
    if args.retention:
        if args.synthetic or args.size_mib != 100:
            parser.error("retention compares two 100 MiB native receives only")
        if args.baseline.resolve() != args.candidate.resolve():
            parser.error("retention requires the same exact checkout for both arms")
        return retention_benchmark(args)
    revisions=(("baseline",args.baseline.resolve(),"a027e758fcbcafb25b1b79a96f28bc2fd3e48bdd"),
               ("candidate",args.candidate.resolve(),"12c34dc14fbea8d5271711358997d54e6ccf7969"))
    for _, root, pin in revisions:
        assert subprocess.check_output(["git","rev-parse","HEAD"],cwd=root,text=True).strip()==pin
        assert not subprocess.check_output(["git","status","--porcelain","--untracked-files=no"],cwd=root,text=True)
    if args.size_mib == 500 and not preflight("before-fixture"):
        return 2
    size = args.size_mib * MIB + 19
    start = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="samewave-pss-") as d, sync_playwright() as p:
        fixture=Path(d)/f"synthetic-{args.size_mib}-mib.bin"
        with fixture.open("wb") as out:
            # File path upload avoids copying the entire input through Playwright.
            block=b"S"*(1024**2)
            for i in range(args.size_mib):
                out.write(block)
            out.write(b"S"*18 + b"{")
        assert fixture.stat().st_size == size
        for i in range(args.repeats):
            if args.size_mib == 500 and i and time.monotonic()-start > 145 * i:
                print("SAMEWAVE_BROWSER_PSS_BLOCKED",json.dumps({"stage":"repeat-time-budget","completedPairs":i}),flush=True)
                return 2
            for label, root, pin in revisions[::(-1 if i%2 else 1)]:
                if args.size_mib == 500 and not preflight(f"before-{label}-{i+1}"):
                    return 2
                result = run(p, root, fixture, args.browser_binary, d, args.synthetic)
                print("SAMEWAVE_BROWSER_PSS",json.dumps({"arm":label,"sha":pin,"trial":i+1,**result}),flush=True)
                if result["result"] == "blocked":
                    return 2
    return 0
if __name__ == "__main__":
    raise SystemExit(main())
