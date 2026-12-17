"""Native browser RTC transport tests, on a single CI host.

The isolated data-plane test uses real RTCPeerConnection/RTCDataChannel,
production framing/credit/checksum/writer modules, and a disposable OPFS
file. It deliberately does NOT represent a product-authorized network path.
The separate full-app attempt never replaces stats, readiness or route
checks. A policy-blocked same-host run remains BLOCKED, not a LAN pass.
"""
import hashlib
import json
import os
import time
import uuid
from pathlib import Path
from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeout

BASE = os.getenv("LAN_ROOM_TEST_URL", "http://127.0.0.1:8765")
SIZE = 33 * 1024 * 1024 + 19
EXPECTED = hashlib.sha256(b"S" * (SIZE - 1) + b"{").hexdigest()

DATA_PLANE = """async ({size, expected}) => {
  const {encodeStreamFrame,decodeStreamFrame,createStreamSendWindow,
    STREAM_CHUNK_BYTES:C,STREAM_WINDOW_BYTES:W,STREAM_HEADER_BYTES:H}
    = await import('/static/stream-protocol.js');
  const {createStreamReceiver}=await import('/static/stream-receive.js');
  const {createIncrementalSha256}=await import('/static/checksum.js');
  const {inspectSelectedPath}=await import('/static/route-policy.js');
  const a=new RTCPeerConnection({iceServers:[]});
  const b=new RTCPeerConnection({iceServers:[]});
  const outgoing=a.createDataChannel('rtc-test',{ordered:true});
  let incoming, receiver, error=null, frames=0;
  const root=await navigator.storage.getDirectory();
  const name='rtc-native-fixture.bin';
  const file=await root.getFileHandle(name,{create:true});
  const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
  async function until(check, label, ms=30000){
    const end=performance.now()+ms;
    while(!check()){
      if(error)throw error;
      if(performance.now()>end)throw Error(label+' timed out');
      await sleep(10);
    }
    if(error)throw error;
  }
  const sender=createStreamSendWindow(size);
  const sha=createIncrementalSha256();
  try {
    const writer=await file.createWritable({keepExistingData:false,mode:'exclusive'});
    receiver=createStreamReceiver({size,writable:writer,onWritten:written=>{
      incoming.send(JSON.stringify({kind:'credit',attempt:1,written}));
    }});
    outgoing.onmessage=event=>{
      try{
        const msg=JSON.parse(event.data);
        if(msg.kind!=='credit'||msg.attempt!==1||!sender.acknowledge(msg.written))
          throw Error('invalid native-channel credit');
      }catch(err){error=err;}
    };
    b.ondatachannel=event=>{
      incoming=event.channel;
      incoming.binaryType='arraybuffer';
      incoming.onmessage=event=>{
        try{
          if(typeof event.data==='string'){
            const msg=JSON.parse(event.data);
            if(msg.kind!=='end'||msg.attempt!==1)throw Error('invalid native-channel terminal');
            void receiver.finish(msg.sha256);
          } else {
            const payload=decodeStreamFrame(event.data,1);
            if(!payload||!receiver.push(payload))throw Error('native frame rejected');
            frames++;
          }
        }catch(err){error=err;void receiver.cancel();}
      };
    };
    // Non-trickle negotiation of real browser candidates. No STUN/TURN.
    await a.setLocalDescription(await a.createOffer());
    await until(()=>a.iceGatheringState==='complete','offer ICE gathering');
    await b.setRemoteDescription(a.localDescription);
    await b.setLocalDescription(await b.createAnswer());
    await until(()=>b.iceGatheringState==='complete','answer ICE gathering');
    await a.setRemoteDescription(b.localDescription);
    await until(()=>outgoing.readyState==='open'&&incoming?.readyState==='open','native data channel');
    if(!(outgoing instanceof RTCDataChannel)||!(incoming instanceof RTCDataChannel)||
      !outgoing.ordered||!incoming.ordered)throw Error('not an ordered native RTC channel');
    const routeA=await inspectSelectedPath(a,{channelOpen:true});
    const routeB=await inspectSelectedPath(b,{channelOpen:true});
    const started=performance.now();
    for(let offset=0;offset<size;offset+=C){
      const len=Math.min(C,size-offset);
      await until(()=>sender.credit>=len&&outgoing.bufferedAmount+len+H<=W,'native send credit');
      const bytes=new Uint8Array(len).fill(83);
      if(offset+len===size)bytes[len-1]=123;
      sha.update(bytes);
      sender.recordSent(len);
      outgoing.send(encodeStreamFrame(1,bytes.buffer));
    }
    if(sha.hex()!==expected)throw Error('sender digest mismatch');
    outgoing.send(JSON.stringify({kind:'end',attempt:1,sha256:expected}));
    await until(()=>receiver.phase==='saved'||receiver.phase==='failed'||receiver.phase==='cancelled',
      'verified native write',60000);
    const done=await receiver.result;
    if(done.status!=='saved')throw Error('native writer did not commit: '+done.reason);
    const saved=await file.getFile();
    const actual=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',await saved.arrayBuffer())),
      n=>n.toString(16).padStart(2,'0')).join('');
    if(error)throw error;
    return {bytes:saved.size,digest:actual,frames,peakPending:done.peakPending,
      written:done.written,elapsedMs:Math.round(performance.now()-started),
      native:true,ordered:true,routeCodes:[routeA.code,routeB.code],
      scope:'same-host native RTC + production stream helpers; not application path approval'};
  } finally {
    if(receiver)await receiver.cancel();
    a.close();b.close();
    await root.removeEntry(name);
  }
}"""

# Only observe production controller state. The mock file picker returns an
# actual browser OPFS handle; no mutation of RTC, stats, readiness or route.
INSTRUMENT = """
window.__rtcEvidence=()=>({
  peers:[...state.peers.values()].map(p=>({
    ready:p.ready,verified:p.verified,remoteReady:p.remoteReady,
    connection:p.pc.connectionState,ice:p.pc.iceConnectionState,
    channel:p.channel?.readyState||'none',
    native:p.pc instanceof RTCPeerConnection && p.channel instanceof RTCDataChannel,
    route:p.routeInfo?.code||'unavailable',attempt:p.attempt
  })),
  signal:state.ws?.readyState===WebSocket.OPEN,
  jobs:state.jobs.length,offers:state.offers.size
});
window.__rtcPickerFixture=async()=>{
  const root=await navigator.storage.getDirectory();
  const name='rtc-app-fixture.bin';
  const handle=await root.getFileHandle(name,{create:true});
  window.showSaveFilePicker=async()=>handle;
  renderRoomFiles();
  window.__rtcSaved=async()=>{
    const saved=await handle.getFile();
    const job=state.jobs.find(j=>j.streamSaved);
    return {bytes:saved.size,
      digest:Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',await saved.arrayBuffer())),
        n=>n.toString(16).padStart(2,'0')).join(''),
      saved:!!job?.streamSaved,metrics:job?.streamMetrics||null,url:job?.url||null};
  };
  window.__rtcRemove=()=>root.removeEntry(name);
};
"""

# Test-only hooks on the application ACK handler and source read timing.
# Do not replace WebSocket/RTCDataChannel, selected-pair stats, path approval,
# native heartbeat timing, the file checksum or the download destination.
FAULT_INSTRUMENT = """
const nativeHandleServer = handleServer;
let heldAck = null, fault = null, pinned = null, releaseRead = null;
function receiveEvidence() {
  const job = state.active, peer = job && state.peers.get(job.peerId);
  const health = diagnosticsSnapshot().signalKeepalive;
  return {
    received:job?.received ?? 0, receiving:job?.status==='传输中',
    sameSocket:!!pinned && state.ws===pinned.ws,
    samePeer:!!pinned && peer===pinned.peer,
    sameChannel:!!pinned && peer?.channel===pinned.channel,
    sameJob:!!pinned && job===pinned.job,
    native:peer?.channel instanceof RTCDataChannel,
    verified:!!peer?.verified && !!peer?.ready && !!peer?.remoteReady,
    retryPending:health.retryPending, firstMisses:health.firstMisses,
    recovered:health.recoveredAfterMiss, timeouts:health.timeouts,
    disconnects:health.disconnects,
  };
}
window.__rtcArmAckFault=()=>{
  heldAck=null; pinned=null;
  fault={phase:'armed',baseline:diagnosticsSnapshot().signalKeepalive};
};
handleServer=async msg=>{
  if (msg.type==='keepalive-ack' && fault?.phase==='armed' &&
      msg.seq===signalKeepalivePending && signalKeepaliveRetry===null) {
    heldAck=msg.seq;
    fault.phase='held';
    return; // simulate one missing application ACK, not native WS closure
  }
  if (msg.type==='keepalive-ack' && fault?.phase==='held' &&
      signalKeepaliveRetry?.seq===heldAck && msg.seq===signalKeepalivePending) {
    fault.before=receiveEvidence();
    await nativeHandleServer(msg);
    fault.after=receiveEvidence();
    fault.phase='recovered';
    return;
  }
  return nativeHandleServer(msg);
};
window.__rtcFault=()=>fault;
window.__rtcSignalHealth=()=>({
  ...diagnosticsSnapshot().signalKeepalive,
  pendingAgeMs:signalKeepaliveSentMono===null?null:Math.round(performance.now()-signalKeepaliveSentMono),
  recheckScheduled:signalKeepaliveRecheckTimer!==null
});
window.__rtcReceiveEvidence=receiveEvidence;
window.__rtcPinReceive=()=>{
  const job=state.active, peer=state.peers.get(job?.peerId);
  if (!job || !peer || !peer.ready) throw Error('no verified active receive');
  pinned={job,peer,channel:peer.channel,ws:state.ws};
  return receiveEvidence();
};
// Hold only the second ordinary source batch, allowing actual RTC frames
// from the first batch to arrive. No fabricated bytes or progress.
window.__rtcGateSource=name=>{
  const source=[...state.outbound.values()].flatMap(files=>[...files.values()])
    .find(file=>file.name===name);
  if (!source || source.size<=ORDINARY_READ_BATCH_BYTES) throw Error('missing test source');
  const slice=source.slice.bind(source);
  let gated=false;
  source.slice=(...args)=>{
    const part=slice(...args);
    if (!gated && args[0]===ORDINARY_READ_BATCH_BYTES) {
      gated=true;
      const read=part.arrayBuffer.bind(part);
      part.arrayBuffer=async()=>{
        await new Promise(resolve=>{releaseRead=resolve;});
        return read();
      };
    }
    return part;
  };
};
window.__rtcSourceHeld=()=>releaseRead!==null;
window.__rtcReleaseSource=()=>{
  const release=releaseRead;
  if (!release) throw Error('source not held');
  releaseRead=null;
  release();
};
window.__rtcCloseSignal=()=>state.ws.close();
window.__rtcQueueEvidence=names=>{
  const jobs=state.jobs.filter(j=>names.includes(j.name));
  return {total:jobs.length,unique:new Set(jobs.map(j=>j.name)).size,
    verified:jobs.filter(j=>!!j.url && j.received===j.size).length,
    remaining:state.queue.filter(j=>names.includes(j.name)).length,
    active:names.includes(state.active?.name),disconnects:diagnosticsSnapshot().signalKeepalive.disconnects};
};
window.__rtcResumeEvidence=name=>{
  const job=state.jobs.find(j=>j.name===name);
  const peer=job && state.peers.get(job.peerId);
  return {
    sameJob:!!pinned && job===pinned.job,
    newSocket:!!pinned && !!state.ws && state.ws!==pinned.ws,
    newPeer:!!pinned && !!peer && peer!==pinned.peer,
    native:peer?.channel instanceof RTCDataChannel,
    verified:!!peer?.ready && !!peer?.verified && !!peer?.remoteReady,
    resumedBytes:job?.resumedBytes||0,resumeCount:job?.resumeCount||0,
    saved:!!job?.url,disconnects:diagnosticsSnapshot().signalKeepalive.disconnects
  };
};
"""


def inject_observation(route):
    response = route.fetch()
    route.fulfill(response=response, body=response.body().decode("utf-8") + INSTRUMENT + FAULT_INSTRUMENT)


def stage_gated_receive(a, b, name, payload, extra_files=()):
    a.locator("#send-files").set_input_files([
        {"name": filename, "mimeType": "application/octet-stream", "buffer": data}
        for filename, data in [(name, payload), *extra_files]
    ])
    a.locator("#sent-files").get_by_text(name, exact=True).wait_for(timeout=8000)
    a.evaluate("(name) => window.__rtcGateSource(name)", name)
    row = b.locator("#incoming-requests .file-row").filter(has_text=name)
    if extra_files:
        b.locator("#incoming-requests").get_by_role(
            "button", name=f"接收全部 ({1 + len(extra_files)})", exact=True).click(timeout=8000)
    else:
        row.get_by_role("button", name="接收", exact=True).click(timeout=8000)
    a.wait_for_function("() => window.__rtcSourceHeld()", timeout=8000)
    b.wait_for_function("""() => {
        const e=window.__rtcReceiveEvidence();
        return e.receiving && e.received===256*1024 && e.native && e.verified;
    }""", timeout=8000)
    return row, b.evaluate("window.__rtcPinReceive()")


def verify_ordinary_download(b, row, name, expected):
    link = row.locator("a.download-link")
    with b.expect_download(timeout=90000) as info:
        link.click(timeout=90000)
    assert info.value.suggested_filename == name
    saved = Path(info.value.path()).read_bytes()
    assert saved == expected
    assert hashlib.sha256(saved).digest() == hashlib.sha256(expected).digest()


def heartbeat_fault_attempt(a, b):
    # Real 20 s watchdog intervals: drop a single received application ACK,
    # keep the native signaling socket open, then let its confirmation ACK
    # settle the existing active transfer. No test-only shortened deadlines.
    b.evaluate("window.__rtcArmAckFault()")
    b.wait_for_function("() => window.__rtcFault().phase==='held'", timeout=30000)
    name = "native-heartbeat-delay.bin"
    payload = b"H" * (1024 * 1024 + 18) + b"!"
    row, pinned = stage_gated_receive(a, b, name, payload)
    try:
        try:
            b.wait_for_function("() => window.__rtcFault().phase==='recovered'", timeout=28000)
        except PlaywrightTimeout:
            print("HEARTBEAT_FAULT_TIMEOUT", json.dumps(b.evaluate("""() => ({
                fault:window.__rtcFault(), receive:window.__rtcReceiveEvidence(),
                health:window.__rtcEvidence(), diagnostics:window.__rtcSignalHealth()
            })"""), ensure_ascii=False))
            raise
        evidence = b.evaluate("window.__rtcFault()")
        baseline, before, after = (evidence[key] for key in ("baseline", "before", "after"))
        assert pinned["received"] == 256 * 1024, pinned
        for point in (before, after):
            assert all(point[k] for k in ("sameSocket", "samePeer", "sameChannel",
                                        "sameJob", "native", "verified", "receiving")), point
            assert point["received"] == pinned["received"], point
            assert point["disconnects"] == baseline["disconnects"], point
            assert point["timeouts"] == baseline["timeouts"], point
            assert point["firstMisses"] == baseline["firstMisses"] + 1, point
        assert before["retryPending"] and not after["retryPending"], evidence
        assert after["recovered"] == baseline["recoveredAfterMiss"] + 1, evidence
    finally:
        a.evaluate("window.__rtcReleaseSource()")
    verify_ordinary_download(b, row, name, payload)
    print("PASS: native RTC transfer retained channel and bytes across a missed heartbeat and verified download",
          json.dumps(evidence, ensure_ascii=False))


def signal_close_attempt(a, b):
    # A real browser WebSocket close is different from one missed heartbeat.
    # The old authorization must be revoked, then an ordinary receive resumes
    # only after the same catalog reappears on a newly verified native channel.
    name = "native-verified-resume.bin"
    payload = b"R" * (1024 * 1024 + 18) + b"?"
    extra = [(f"native-queued-{i}.bin", bytes([i]) * (32768 * i + 1)) for i in range(1, 5)]
    row, pinned = stage_gated_receive(a, b, name, payload, extra)
    names = [name, *[filename for filename, _ in extra]]
    assert b.evaluate("names => window.__rtcQueueEvidence(names).remaining", names) == 4
    try:
        b.evaluate("window.__rtcCloseSignal()")
        b.wait_for_function("""() => window.__rtcReceiveEvidence().disconnects >
            """ + str(pinned["disconnects"]), timeout=8000)
    finally:
        a.evaluate("window.__rtcReleaseSource()")
    verify_ordinary_download(b, row, name, payload)
    evidence = b.evaluate("(name) => window.__rtcResumeEvidence(name)", name)
    assert all(evidence[k] for k in ("sameJob", "newSocket", "newPeer", "native",
                                     "verified", "saved")), evidence
    assert evidence["resumedBytes"] == pinned["received"] and evidence["resumeCount"] == 1, evidence
    assert evidence["disconnects"] == pinned["disconnects"] + 1, evidence
    for filename, data in extra:
        queued_row = b.locator("#incoming-requests .file-row").filter(has_text=filename)
        verify_ordinary_download(b, queued_row, filename, data)
    queue_result = b.evaluate("names => window.__rtcQueueEvidence(names)", names)
    assert queue_result == {"total":5,"unique":5,"verified":5,"remaining":0,
                            "active":False,"disconnects":pinned["disconnects"]+1}, queue_result
    print("PASS: actual WebSocket close rebuilt verified RTC and resumed from hash-verified prefix",
          json.dumps(evidence, ensure_ascii=False))
    print("PASS: five-file Receive All queue survived actual socket closure with five verified downloads",
          json.dumps(queue_result, ensure_ascii=False))


def app_attempt(browser):
    contexts = [browser.new_context(accept_downloads=True) for _ in range(2)]
    pages = []
    errors = []
    try:
        for context in contexts:
            context.route("**/static/app.js", inject_observation)
            page = context.new_page()
            page.on("pageerror", lambda err: errors.append(str(err)))
            page.goto(BASE + "/?qa=1")
            page.wait_for_function("typeof window.__rtcEvidence === 'function'")
            pages.append(page)
        a, b = pages
        code = "RTC" + uuid.uuid4().hex[:10].upper()
        for page in pages:
            page.locator("#room-code-input").fill(code)
            page.locator("#enter-room").click()
            try:
                page.locator("#room-screen").wait_for(state="visible", timeout=15000)
            except PlaywrightTimeout as exc:
                print("APP_RTC_ENTRY_FAILED", json.dumps({
                    "feedback": page.locator("#feedback").inner_text(),
                    "state": page.evaluate("window.__rtcEvidence()"),
                    "pageErrors": errors,
                }, ensure_ascii=False))
                raise AssertionError("actual application did not enter test room") from exc
        for page in pages:
            page.wait_for_function("window.__rtcEvidence().peers.length===1")
        deadline = time.monotonic() + 45
        while True:
            evidence = [page.evaluate("window.__rtcEvidence()") for page in pages]
            if all(row["peers"][0]["ready"] for row in evidence):
                break
            if time.monotonic() >= deadline:
                assert all(row["signal"] and not row["jobs"] for row in evidence), evidence
                assert not errors, errors
                print("APP_RTC_BLOCKED", json.dumps(evidence, ensure_ascii=False))
                print("BLOCKED: actual same-host application path did not become ready; no production policy override and no payload claim")
                return "blocked"
            a.wait_for_timeout(200)
        assert all(row["peers"][0]["native"] and row["peers"][0]["verified"] and
                   row["peers"][0]["remoteReady"] for row in evidence), evidence
        print("APP_RTC_READY", json.dumps(evidence, ensure_ascii=False))
        payload = b"S" * (8 * 1024 * 1024 + 18) + b"{"
        expected = hashlib.sha256(payload).hexdigest()
        a.locator("#send-files").set_input_files([
            {"name": "native-stream.bin", "mimeType": "application/octet-stream", "buffer": payload},
            {"name": "native-normal.txt", "mimeType": "text/plain", "buffer": b"native normal"},
        ])
        b.evaluate("window.__rtcPickerFixture()")
        b.locator("#incoming-requests").get_by_text("native-stream.bin", exact=True).wait_for()
        stream_row = b.locator("#incoming-requests .file-row").filter(has_text="native-stream.bin")
        stream_row.get_by_role("button", name="检测流式支持", exact=True).click()
        stream_row.get_by_role("button", name="接收并保存（测试）", exact=True).click()
        stream_row.locator(".transfer-status.saved").filter(has_text="已保存").wait_for(timeout=90000)
        result = b.evaluate("window.__rtcSaved()")
        assert result["saved"] and result["bytes"] == len(payload) and result["digest"] == expected, result
        assert result["url"] is None and result["metrics"]["peakPendingBytes"] <= 512 * 1024, result
        b.evaluate("window.__rtcRemove()")
        normal = b.locator("#incoming-requests .file-row").filter(has_text="native-normal.txt")
        normal.get_by_role("button", name="接收", exact=True).click()
        link = normal.locator("a.download-link")
        with b.expect_download(timeout=30000) as info:
            link.click(timeout=30000)
        assert Path(info.value.path()).read_bytes() == b"native normal"
        heartbeat_fault_attempt(a, b)
        signal_close_attempt(a, b)
        assert not errors, errors
        print("PASS: actual app signalling, verified native RTC, streamed OPFS commit and normal download", json.dumps(result))
        return "passed"
    finally:
        for context in contexts:
            context.close()


with sync_playwright() as p:
    browser = p.chromium.launch(headless=True)
    context = browser.new_context()
    page = context.new_page()
    page.goto(BASE)
    result = page.evaluate(DATA_PLANE, {"size": SIZE, "expected": EXPECTED})
    assert result["bytes"] == result["written"] == SIZE and result["digest"] == EXPECTED, result
    assert result["frames"] == (SIZE + 16383) // 16384 and result["peakPending"] <= 512 * 1024, result
    assert result["native"] and result["ordered"], result
    print("NATIVE_RTC_BASELINE", json.dumps(result))
    print("PASS: native Chromium RTCDataChannel transfers actual framed bytes to verified OPFS file")
    context.close()
    print("APP_RTC_RESULT", app_attempt(browser))
    browser.close()
