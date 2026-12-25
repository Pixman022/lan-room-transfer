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
import statistics
import tempfile
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit
from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeout

BASE = os.getenv("LAN_ROOM_TEST_URL", "http://127.0.0.1:8765")
if urlsplit(BASE).hostname not in {"127.0.0.1", "localhost", "::1"}:
    raise SystemExit("Native fault-injection tests require an isolated loopback server")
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
window.__rtcGateSource=(name, offset=ORDINARY_READ_BATCH_BYTES, repeat=false)=>{
  const source=[...state.outbound.values()].flatMap(files=>[...files.values()])
    .find(file=>file.name===name);
  if (!source || source.size<=ORDINARY_READ_BATCH_BYTES) throw Error('missing test source');
  const slice=source.slice.bind(source);
  let gated=false;
  source.slice=(...args)=>{
    const part=slice(...args);
    if ((repeat || !gated) && args[0]===offset) {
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
window.__rtcStallWaiting=()=>{
  const peer=pinned?.peer,job=pinned?.job;
  return !!job?.recovering && job.stallRecoveryCount===1 &&
    job.lastStallOrigin==='receiver' && state.ws===pinned.ws &&
    state.peers.get(job.peerId)===peer && peer.channel===pinned.channel &&
    !!peer.ready && !!peer.receiveDrain?.nonce && job.received===256*1024;
};
window.__rtcOldSendCancelled=()=>[...state.peers.values()].some(peer=>
  !!peer.sendDrainNonce && [...peer.sending.values()].some(token=>token.cancelled));
window.__rtcStallResult=name=>{
  const job=state.jobs.find(j=>j.name===name);
  const peer=job && state.peers.get(job.peerId);
  return {sameJob:job===pinned?.job,sameSocket:state.ws===pinned?.ws,
    samePeer:peer===pinned?.peer,sameChannel:peer?.channel===pinned?.channel,
    verified:!!peer?.ready && !!peer.verified && !!peer.remoteReady,
    native:peer?.channel instanceof RTCDataChannel,
    saved:!!job?.url,resumedBytes:job?.resumedBytes||0,resumeCount:job?.resumeCount||0,
    stallRecoveries:job?.stallRecoveryCount||0,lastStallOrigin:job?.lastStallOrigin||null,
    disconnects:diagnosticsSnapshot().signalKeepalive.disconnects};
};
const rtcBatchStarts = [], rtcBatchRequests = [];
const rtcBatchSend = startSendingFile;
startSendingFile = (peer, request)=>{
  const source = state.outbound.get(request.offerId)?.get(request.fileId);
  if (/^batch-r1[01]-[1-6][.]bin$/.test(source?.name || ''))
    rtcBatchRequests.push({name:source.name, offset:request.offset || 0});
  return rtcBatchSend(peer, request);
};
window.__rtcBatchSender = names => ({
  available: [...state.outbound.values()].flatMap(files=>[...files.values()])
    .filter(file=>names.includes(file.name)).length,
  sending: [...state.peers.values()].reduce((n,peer)=>n+peer.sending.size,0),
  requests: rtcBatchRequests.filter(r=>names.includes(r.name))
    .map(r=>({file:names.indexOf(r.name)+1, offset:r.offset})),
  verified: [...state.peers.values()].some(peer=>peer.ready && peer.verified && peer.remoteReady &&
    peer.channel instanceof RTCDataChannel)
});
window.__rtcBatchReceiver = names => ({
  starts: rtcBatchStarts.filter(name=>names.includes(name)).map(name=>names.indexOf(name)+1),
  files: names.map((name, i)=>{
    const matches=state.jobs.filter(j=>j.name===name);
    if (matches.length!==1) throw Error('expected one receive job per test ordinal');
    const outcome=receiveJobOutcome(matches[0]);
    return {file:i+1,state:outcome.phase,failure:outcome.failure,saveReady:outcome.saveReady,
      connectionRestarts:outcome.connectionRestarts,resumeCount:outcome.resumeCount,
      resumedBytes:outcome.resumedBytes};
  })
});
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


# Only the isolated CI browser receives these experimental send-buffer values.
# The public app module, wire frame size, route checks and checksum are unchanged.
BENCH_INSTRUMENT = """
let rtcBenchActive=false,rtcBenchPeak=0,rtcBenchBytes=0,rtcBenchFrames=0;
let rtcBenchWaitCount=0,rtcBenchWaitMs=0,rtcBenchReceiveName=null;
let rtcBenchReceiveJob=null,rtcBenchStarted=null,rtcBenchFinished=null;
window.__rtcBenchArmReceive=name=>{
  rtcBenchReceiveName=name;
  rtcBenchReceiveJob=rtcBenchStarted=rtcBenchFinished=null;
};
window.__rtcBenchReceiveResult=()=>{
  if (!rtcBenchReceiveJob?.url || !Number.isFinite(rtcBenchStarted) ||
      !Number.isFinite(rtcBenchFinished) || rtcBenchFinished<=rtcBenchStarted)
    throw Error('benchmark completion timestamp unavailable');
  const elapsed=rtcBenchFinished-rtcBenchStarted;
  rtcBenchReceiveName=rtcBenchReceiveJob=rtcBenchStarted=rtcBenchFinished=null;
  return elapsed;
};
window.__rtcBenchIdle=()=>{
  const peer=[...state.peers.values()][0];
  return !!peer?.ready && peer.channel instanceof RTCDataChannel &&
    peer.channel.bufferedAmount===0 && peer.sending.size===0;
};
window.__rtcBenchConfigure=([high,low])=>{
  if (!window.__rtcBenchIdle() || ![512,1024,2048].includes(high) || low!==high*0.75)
    throw Error('invalid benchmark configuration or non-idle sender');
  ORDINARY_SEND_BUFFER_MAX=high*1024;
  ORDINARY_SEND_BUFFER_LOW=low*1024;
  [...state.peers.values()][0].channel.bufferedAmountLowThreshold=ORDINARY_SEND_BUFFER_LOW;
  rtcBenchPeak=rtcBenchBytes=rtcBenchFrames=rtcBenchWaitCount=rtcBenchWaitMs=0;
  rtcBenchActive=true;
};
window.__rtcBenchResult=()=>{
  rtcBenchActive=false;
  return {peakBufferedBytes:rtcBenchPeak,bytesSent:rtcBenchBytes,framesSent:rtcBenchFrames,
    bufferWaitCount:rtcBenchWaitCount,bufferWaitMs:Math.round(rtcBenchWaitMs*100)/100};
};
window.__rtcBenchRelease=name=>{
  const job=state.jobs.find(j=>j.name===name);
  if (!job?.url || !settledReceiveRecord(job)) throw Error('benchmark download not verified');
  releaseDownloadCache(job);
};
"""


def inject_observation(route):
    response = route.fetch()
    source = response.body().decode("utf-8")

    # Scope the finish observer to the status transition, independent of
    # any diagnostics or UI bookkeeping next to that assignment.
    finish_start = source.index("\nfunction finishJob(status) {\n")
    finish_end = source.index("\nfunction failActive(reason)", finish_start)
    finish = source[finish_start:finish_end]
    status_assignment = "  job.status = status;\n"
    assert finish.count(status_assignment) == 1, "finishJob status assignment changed"
    finish = finish.replace(status_assignment, status_assignment +
        """  if (rtcBenchReceiveJob===job && status==='校验通过，点击保存' && job.url)
    rtcBenchFinished=performance.now();
""")
    source = source[:finish_start] + finish + source[finish_end:]
    # Fail if the production constants or send call changed; never benchmark
    # a silently different controller or substitute a mock RTC data channel.
    substitutions = (
        ("  state.active = job;\n  const offer = state.offers.get(",
         "  state.active = job;\n  if (job.name.startsWith('batch-r1')) rtcBatchStarts.push(job.name);\n  const offer = state.offers.get("),
        ("const ORDINARY_SEND_BUFFER_MAX = 512 * 1024;",
         "let ORDINARY_SEND_BUFFER_MAX = 512 * 1024;"),
        ("const ORDINARY_SEND_BUFFER_LOW = 384 * 1024;",
         "let ORDINARY_SEND_BUFFER_LOW = 384 * 1024;"),
        ("  state.jobs.push(job);\n  state.queue.push(job);\n  renderRoomFiles(); startNext();",
         """  state.jobs.push(job);
  state.queue.push(job);
  if (rtcBenchReceiveName===job.name) {
    rtcBenchReceiveJob=job; rtcBenchStarted=performance.now();
  }
  renderRoomFiles(); startNext();"""),
        ("      let bufferWaitDeadline = null;",
         "      let bufferWaitDeadline = null, rtcBenchWaitStart = null;"),
        ("      while (!stream && channel.bufferedAmount + length > ORDINARY_SEND_BUFFER_MAX && !token.cancelled) {",
         """      while (!stream && channel.bufferedAmount + length > ORDINARY_SEND_BUFFER_MAX && !token.cancelled) {
        if (rtcBenchActive && rtcBenchWaitStart===null) rtcBenchWaitStart=performance.now();"""),
        ("      if (chunk.byteLength !== Math.min(CHUNK_SIZE, file.size - offset)) throw new Error('文件数据块大小不匹配');",
         """      if (rtcBenchActive && rtcBenchWaitStart!==null) {
        rtcBenchWaitCount++;
        rtcBenchWaitMs+=performance.now()-rtcBenchWaitStart;
      }
      if (chunk.byteLength !== Math.min(CHUNK_SIZE, file.size - offset)) throw new Error('文件数据块大小不匹配');"""),
        ("} else peer.channel.send(chunk);",
         """} else {
           peer.channel.send(chunk);
           if (rtcBenchActive) {
             rtcBenchPeak=Math.max(rtcBenchPeak,peer.channel.bufferedAmount);
             rtcBenchBytes+=chunk.byteLength;
             rtcBenchFrames+=1;
           }
         }"""),
    )
    for original, replacement in substitutions:
        assert source.count(original) == 1, original
        source = source.replace(original, replacement)
    route.fulfill(response=response, body=source + INSTRUMENT + FAULT_INSTRUMENT + BENCH_INSTRUMENT)


def stage_gated_receive(a, b, name, payload, extra_files=(), *, offset=256 * 1024, repeat=False):
    a.locator("#send-files").set_input_files([
        {"name": filename, "mimeType": "application/octet-stream", "buffer": data}
        for filename, data in [(name, payload), *extra_files]
    ])
    a.locator("#sent-files").get_by_text(name, exact=True).wait_for(timeout=8000)
    a.evaluate("args => window.__rtcGateSource(...args)", [name, offset, repeat])
    row = b.locator("#incoming-requests .file-row").filter(has_text=name)
    if extra_files:
        b.locator("#incoming-requests").get_by_role(
            "button", name=f"接收全部 ({1 + len(extra_files)})", exact=True).click(timeout=8000)
    else:
        row.get_by_role("button", name="接收", exact=True).click(timeout=8000)
    a.wait_for_function("() => window.__rtcSourceHeld()", timeout=8000)
    b.wait_for_function("""offset => {
        const e=window.__rtcReceiveEvidence();
        return e.receiving && e.received===offset && e.native && e.verified;
    }""", arg=offset, timeout=8000)
    return row, b.evaluate("window.__rtcPinReceive()")


def verify_ordinary_download(b, row, name, expected):
    link = row.locator("a.download-link")
    with b.expect_download(timeout=90000) as info:
        link.click(timeout=90000)
    assert info.value.suggested_filename == name
    saved = Path(info.value.path()).read_bytes()
    assert len(saved) == len(expected)
    assert hashlib.sha256(saved).digest() == hashlib.sha256(expected).digest()
    assert saved == expected
    info.value.delete()
    return {"bytes": len(saved), "sha256Matches": True}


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


def batch_fixtures(case):
    first = (f"batch-{case}-1.bin", b"R" * (1024 * 1024 + 18) + b"?")
    extra = [(f"batch-{case}-{i}.bin", bytes([i]) * (32768 * i + 1)) for i in range(2, 6)]
    return [first, *extra, (f"batch-{case}-6.bin", b"")]


def batch_evidence(a, b, names):
    return {
        "sender": a.evaluate("names => window.__rtcBatchSender(names)", names),
        "receiver": b.evaluate("names => window.__rtcBatchReceiver(names)", names),
    }


def save_batch(b, fixtures, skip=0):
    saved = {}
    for number, (name, expected) in enumerate(fixtures, 1):
        if number <= skip:
            continue
        row = b.locator("#incoming-requests .file-row").filter(has_text=name)
        saved[number] = verify_ordinary_download(b, row, name, expected)
    return saved


def publish_batch(case, evidence, downloads, **details):
    for item in evidence["receiver"]["files"]:
        item["browserDownloadChecked"] = downloads.get(item["file"])
    print("BATCH_RESULT", json.dumps({
        "scenario": case, "scope": "same-host-native-chromium", "filesExpected": 6,
        **details, **evidence,
    }), flush=True)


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


def short_offline_batch_attempt(a, b):
    # R10: the receiver's browser networking is disabled for 10 seconds
    # and its native WebSocket is explicitly closed. This does not simulate
    # an OS/Wi-Fi radio or claim that Chromium also stops all RTC traffic.
    fixtures = batch_fixtures("r10")
    names = [name for name, _ in fixtures]
    _, pinned = stage_gated_receive(a, b, *fixtures[0], fixtures[1:])
    before = batch_evidence(a, b, names)
    assert before["sender"]["available"] == 6
    assert before["sender"]["sending"] == 1
    assert before["receiver"]["starts"] == [1]
    offline = time.monotonic()
    try:
        b.context.set_offline(True)
        b.evaluate("window.__rtcCloseSignal()")
        b.wait_for_function("count => window.__rtcReceiveEvidence().disconnects > count",
                            arg=pinned["disconnects"], timeout=8000)
        b.wait_for_function("() => window.__rtcEvidence().peers.length === 0", timeout=8000)
        time.sleep(max(0, offline + 10 - time.monotonic()))
        assert not b.evaluate("window.__rtcEvidence().signal")
    finally:
        a.evaluate("if (window.__rtcSourceHeld()) window.__rtcReleaseSource()")
        b.context.set_offline(False)
    offline_ms = round((time.monotonic() - offline) * 1000)
    downloads = save_batch(b, fixtures)
    resume = b.evaluate("name => window.__rtcResumeEvidence(name)", names[0])
    assert all(resume[k] for k in ("sameJob", "newSocket", "newPeer", "native", "verified", "saved")), resume
    assert resume["resumedBytes"] == pinned["received"] == 256 * 1024, resume
    assert resume["resumeCount"] == 1 and resume["disconnects"] > pinned["disconnects"], resume
    final = batch_evidence(a, b, names)
    assert final["sender"]["available"] == 6 and final["sender"]["verified"], final
    assert final["receiver"]["starts"] == [1, 1, 2, 3, 4, 5, 6], final
    assert final["sender"]["requests"] == [{"file": 1, "offset": 0}, {"file": 1, "offset": 256 * 1024},
                                           *[{"file": i, "offset": 0} for i in range(2, 7)]], final
    assert [x["state"] for x in final["receiver"]["files"]] == ["verified"] * 6, final
    assert [x["connectionRestarts"] for x in final["receiver"]["files"]] == [1, 0, 0, 0, 0, 0], final
    publish_batch("R10", final, downloads, injectedOfflineMs=offline_ms,
                  nonzeroResumeBytes=resume["resumedBytes"], newVerifiedPeer=True)


def repeated_signal_close_attempt(a, b):
    # R11: hold the first ordinary source read on every attempt. Restarting
    # from zero is intentionally different from the real prefix in R10.
    fixtures = batch_fixtures("r11")
    names = [name for name, _ in fixtures]
    _, pinned = stage_gated_receive(a, b, *fixtures[0], fixtures[1:], offset=0, repeat=True)
    charges = []
    try:
        for attempt in range(1, 5):
            if attempt > 1:
                a.wait_for_function("() => window.__rtcSourceHeld()", timeout=20000)
                b.wait_for_function("""() => {
                    const e = window.__rtcReceiveEvidence();
                    return e.receiving && e.received === 0 && e.native && e.verified;
                }""", timeout=10000)
            evidence = batch_evidence(a, b, names)
            assert evidence["sender"]["sending"] == 1, evidence
            counters = [x["connectionRestarts"] for x in evidence["receiver"]["files"]]
            assert counters == [attempt - 1, 0, 0, 0, 0, 0], evidence
            charges.append(counters)
            b.evaluate("window.__rtcCloseSignal()")
            b.wait_for_function("count => window.__rtcReceiveEvidence().disconnects === count",
                                arg=pinned["disconnects"] + attempt, timeout=8000)
            a.evaluate("window.__rtcReleaseSource()")
    finally:
        a.evaluate("if (window.__rtcSourceHeld()) window.__rtcReleaseSource()")
    downloads = save_batch(b, fixtures, skip=1)
    final = batch_evidence(a, b, names)
    facts = final["receiver"]["files"]
    assert final["sender"]["available"] == 6 and final["sender"]["verified"], final
    assert final["receiver"]["starts"] == [1, 1, 1, 1, 2, 3, 4, 5, 6], final
    assert final["sender"]["requests"] == [{"file": i, "offset": 0} for i in [1, 1, 1, 1, 2, 3, 4, 5, 6]], final
    assert [x["state"] for x in facts] == ["failed"] + ["verified"] * 5, final
    assert facts[0]["failure"] == "recovery-exhausted" and not facts[0]["saveReady"], final
    assert [x["connectionRestarts"] for x in facts] == [4, 0, 0, 0, 0, 0], final
    assert all(x["resumedBytes"] == 0 and x["resumeCount"] == 0 for x in facts), final
    publish_batch("R11", final, downloads, interruptions=4, restartChargesBeforeClose=charges)


def receive_stall_attempt(a, b):
    # Hold an actual source read after one real 256 KiB batch. The native
    # transport stays connected; let the real 30 s receive watchdog expire.
    name = "native-idle-stall-resume.bin"
    payload = b"T" * (1024 * 1024 + 18) + b"!"
    extra = [("native-idle-stall-queued.txt", b"queued after idle stall")]
    row, pinned = stage_gated_receive(a, b, name, payload, extra)
    try:
        b.wait_for_function("() => window.__rtcStallWaiting()", timeout=45000)
        a.wait_for_function("() => window.__rtcOldSendCancelled()", timeout=8000)
    finally:
        a.evaluate("window.__rtcReleaseSource()")
    verify_ordinary_download(b, row, name, payload)
    evidence = b.evaluate("name => window.__rtcStallResult(name)", name)
    assert all(evidence[k] for k in ("sameJob","sameSocket","samePeer","sameChannel",
                                    "verified","native","saved")), evidence
    assert evidence["resumedBytes"] == pinned["received"] == 256 * 1024, evidence
    assert evidence["resumeCount"] == evidence["stallRecoveries"] == 1, evidence
    assert evidence["lastStallOrigin"] == "receiver", evidence
    assert evidence["disconnects"] == pinned["disconnects"], evidence
    for filename, data in extra:
        queued = b.locator("#incoming-requests .file-row").filter(has_text=filename)
        verify_ordinary_download(b, queued, filename, data)
    print("PASS: ordinary idle watchdog drained a still-connected native RTC send, resumed verified prefix and preserved queued file",
          json.dumps(evidence, ensure_ascii=False), flush=True)


def ordinary_buffer_benchmark(a, b):
    """Measure 33/64/100 MiB, interleaved repeats, on one verified native channel."""
    configs = [(512, 384), (1024, 768), (2048, 1536)]
    with tempfile.TemporaryDirectory(prefix="samewave-rtc-bench-") as directory:
        for size_mib in (33, 64, 100):
            # Use real local file paths; Playwright in-memory upload payloads
            # are limited in size. No network or public service upload.
            size = size_mib * 1024 * 1024 + 19
            name = f"native-ordinary-buffer-{size_mib}MiB.bin"
            payload = b"S" * (size - 1) + b"{"
            digest = hashlib.sha256(payload).hexdigest()
            fixture = Path(directory) / name
            fixture.write_bytes(payload)
            a.locator("#send-files").set_input_files(str(fixture))
            row = b.locator("#incoming-requests .file-row").filter(has_text=name)
            receive = row.get_by_role("button", name="接收", exact=True)
            receive.wait_for(timeout=15000)
            samples = {high: [] for high, _ in configs}
            # Rotate order to reduce systematic warm-up, cache and GC effects.
            for repetition in range(3):
                for high, low in configs[repetition:] + configs[:repetition]:
                    a.wait_for_function("() => window.__rtcBenchIdle()", timeout=15000)
                    before = [page.evaluate("window.__rtcEvidence()") for page in (a, b)]
                    assert all(e["signal"] and e["peers"][0]["ready"] and
                               e["peers"][0]["verified"] and e["peers"][0]["native"] for e in before), before
                    a.evaluate("config => window.__rtcBenchConfigure(config)", [high, low])
                    b.evaluate("name => window.__rtcBenchArmReceive(name)", name)
                    started = time.monotonic_ns()
                    receive.click(timeout=15000)
                    row.locator("a.download-link").wait_for(state="visible", timeout=90000)
                    ui_observed_ms = (time.monotonic_ns() - started) / 1_000_000
                    # Use the actual app queue insertion and verified finish
                    # on the receiver, not locator polling / click latency.
                    elapsed_ms = b.evaluate("window.__rtcBenchReceiveResult()")
                    counters = a.evaluate("window.__rtcBenchResult()")
                    assert counters["bytesSent"] == size, counters
                    assert counters["framesSent"] == (size + 16383) // 16384, counters
                    assert 0 < counters["peakBufferedBytes"] <= high * 1024, counters
                    verify_ordinary_download(b, row, name, payload)
                    after = [page.evaluate("window.__rtcEvidence()") for page in (a, b)]
                    assert all(e["signal"] and e["peers"][0]["ready"] and
                               e["peers"][0]["verified"] and e["peers"][0]["native"] for e in after), after
                    sample = {
                        "highKiB": high, "lowKiB": low, "repetition": repetition + 1,
                        "sizeMiB": size_mib, "bytes": size, "sha256": digest,
                        "requestToVerifiedMs": round(elapsed_ms, 2),
                        "uiObservedMs": round(ui_observed_ms, 2),
                        "MiBps": round(size / (1024 * 1024) / (elapsed_ms / 1000), 3),
                        **counters, "routeCodes": [e["peers"][0]["route"] for e in after],
                        "scope": "same-host native ordinary app RTC; not physical LAN performance",
                    }
                    samples[high].append(sample)
                    print("ORDINARY_RTC_BUFFER_SAMPLE", json.dumps(sample), flush=True)
                    b.evaluate("name => window.__rtcBenchRelease(name)", name)
                    receive.wait_for(timeout=15000)
            print("ORDINARY_RTC_BUFFER_SUMMARY", json.dumps([
                {"sizeMiB": size_mib, "highKiB": high, "lowKiB": low,
                 "repetitions": len(samples[high]),
                 "medianMiBps": round(statistics.median(s["MiBps"] for s in samples[high]), 3),
                 "minMiBps": min(s["MiBps"] for s in samples[high]),
                 "maxMiBps": max(s["MiBps"] for s in samples[high]),
                 "peakBufferedBytes": max(s["peakBufferedBytes"] for s in samples[high]),
                 "medianBufferWaitMs": statistics.median(s["bufferWaitMs"] for s in samples[high]),
                 "totalBufferWaits": sum(s["bufferWaitCount"] for s in samples[high])}
                for high, low in configs
            ]), flush=True)
            a.wait_for_function("() => window.__rtcBenchIdle()", timeout=15000)
    # Restore the production limits after the test.
    a.evaluate("window.__rtcBenchConfigure([512,384]); window.__rtcBenchResult()")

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
        short_offline_batch_attempt(a, b)
        repeated_signal_close_attempt(a, b)
        receive_stall_attempt(a, b)
        ordinary_buffer_benchmark(a, b)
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
