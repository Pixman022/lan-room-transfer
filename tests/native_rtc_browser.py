"""Native browser RTC transport tests, on a single CI host.

The isolated data-plane test uses real RTCPeerConnection/RTCDataChannel,
production framing/credit/checksum/writer modules, and a disposable OPFS
file. It deliberately does NOT represent a product-authorized network path.
The separate full-app attempt never replaces stats, readiness or route
checks in its ordinary tests. The targeted recovery case downgrades only the
old native sender's observed pair state; replacement approval is unmodified.
A separate native integration injects a negative controller result (no ICE
change) after a verified path check, to test replacement when Chrome uses host/host.
A policy-blocked same-host run remains BLOCKED, not a LAN pass.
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
base_url = urlsplit(BASE)
if (base_url.scheme not in {"http", "https"} or base_url.hostname not in {"127.0.0.1", "::1", "localhost"}
        or base_url.username is not None or base_url.password is not None
        or base_url.path not in {"", "/"} or base_url.query or base_url.fragment):
    raise SystemExit("Native RTC QA requires a loopback origin")
BASE = BASE.rstrip("/")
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
window.__rtcReceiveParts=()=>({
  segments:state.active.chunks.filter(c=>c instanceof Blob).length,
  frames:state.active.chunks.filter(c=>c instanceof ArrayBuffer).length
});
window.__rtcPinReceive=()=>{
  const job=state.active, peer=state.peers.get(job?.peerId);
  if (!job || !peer || !peer.ready) throw Error('no verified active receive');
  pinned={job,peer,channel:peer.channel,ws:state.ws};
  return receiveEvidence();
};
// Hold one batch after a real, aligned RTC prefix. No fabricated progress.
window.__rtcGateSource=(name, offset=ORDINARY_READ_BATCH_BYTES)=>{
  const source=[...state.outbound.values()].flatMap(files=>[...files.values()])
    .find(file=>file.name===name);
  if (!source || source.size<=offset || offset%ORDINARY_READ_BATCH_BYTES) throw Error('invalid test offset');
  const slice=source.slice.bind(source);
  let gated=false;
  source.slice=(...args)=>{
    const part=slice(...args);
    if (!gated && args[0]===offset) {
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
window.__rtcDrainSnapshot=()=>diagnosticsSnapshot().peers[0].transfer;
window.__rtcClosedTransfers=()=>diagnosticsSnapshot().closedTransferHistory;
// Observe only these synthetic fixtures from within the app module scope.
window.__rtcBatchOutcomes=names=>names.map(name=>receiveJobOutcome(state.jobs.find(j=>j.name===name)));
window.__rtcObserveBatch=names=>{
  const original=startSendingFile, requests=[];
  startSendingFile=(peer, request)=>{
    const file=state.outbound.get(request.offerId)?.get(request.fileId);
    const index=names.indexOf(file?.name);
    if(index>=0) requests.push([index+1,request.offset ?? 0]);
    return original(peer,request);
  };
  window.__rtcEndBatch=()=>{
    startSendingFile=original;
    return requests;
  };
};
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


# Affect only the old sender's existing native, previously verified selected
# candidate pair. Downgrade its observed state; never supply an approval,
# substitute an address/type, or modify stats on the replacement connection.
MIDPATH_INSTRUMENT = """
let oldMidPathPeer=null, midPathSamples=0, otherMidPathSamples=0, lastMidPathAlternative=null;
const selectedMidPath=(stats)=>{
  const transport=[...stats.values()].find(s=>s.type==='transport' && s.selectedCandidatePairId);
  const pair=transport ? stats.get(transport.selectedCandidatePairId)
    : [...stats.values()].find(s=>s.type==='candidate-pair' && s.selected===true && s.state==='succeeded');
  return {pair, selectedBy:transport ? 'transport' : pair ? 'pair-flag' : 'none'};
};
const candidateShape=(stats)=>{
  const {pair,selectedBy}=selectedMidPath(stats);
  const type=id=>{
    const value=stats.get(id)?.candidateType;
    return ['host','prflx','srflx','relay'].includes(value) ? value : 'unavailable';
  };
  return {selectedBy,
    pairState:['frozen','waiting','in-progress','failed','succeeded'].includes(pair?.state)
      ? pair.state : 'unavailable',
    nominated:pair?.nominated===true ? 'yes' : pair?.nominated===false ? 'no' : 'missing',
    localType:type(pair?.localCandidateId), remoteType:type(pair?.remoteCandidateId)};
};
async function midPathSnapshot(peer, stats) {
  if (!peer) return {eligible:false, reason:'no-peer'};
  const snapshot={attempt:peer.attempt, cachedRoute:peer.routeInfo?.code||'unavailable',
    ready:!!peer.ready, remoteReady:!!peer.remoteReady, provenHostPair:!!peer.remoteHostPairVerified,
    channel:peer.channel?.readyState||'none'};
  let verdict;
  try {
    stats ??= await peer.pc.getStats();
    // A read-only copy of one native report for comparison; the app's
    // normal path approvals still use its own native peer and checks.
    verdict=await inspectSelectedPath({
      getStats:async()=>stats, connectionState:peer.pc.connectionState, iceConnectionState:peer.pc.iceConnectionState
    },{remoteReady:peer.remoteReady,remoteHostPairVerified:peer.remoteHostPairVerified,
       channelOpen:peer.channel?.readyState==='open'});
  } catch { return {...snapshot,eligible:false,reason:'stats-error'}; }
  const shape=candidateShape(stats);
  return {...snapshot,...shape,pathAllowed:verdict.allowed,activeRoute:verdict.code, localKind:verdict.localAddressKind,
    remoteKind:verdict.remoteAddressKind,
    eligible:peer.ready && peer.attempt>0 && peer.attempt<4 && verdict.allowed &&
      verdict.code==='masked-host-prflx-reciprocal-p2p' &&
      shape.selectedBy==='transport' && shape.nominated==='yes'};
}
window.__rtcCurrentMidPath=()=>midPathSnapshot([...state.peers.values()][0]);
window.__rtcArmMidPath=async()=>{
  const peer=[...state.peers.values()][0];
  const original=peer.pc.getStats.bind(peer.pc);
  const snapshot=await midPathSnapshot(peer);
  if (!snapshot.eligible) return snapshot;
  oldMidPathPeer=peer;
  peer.pc.getStats=async (...args)=>{
    const stats=await original(...args);
    if (!peer.ready || peer.channel.readyState!=='open') return stats;
    const {pair,selectedBy}=selectedMidPath(stats);
    if (selectedBy!=='transport' || pair?.state!=='succeeded' || pair.nominated!==true ||
        stats.get(pair.localCandidateId)?.candidateType!=='host' ||
        stats.get(pair.remoteCandidateId)?.candidateType!=='prflx') {
      otherMidPathSamples=Math.min(255,otherMidPathSamples+1);
      lastMidPathAlternative=candidateShape(stats);
      return stats;
    }
    midPathSamples=Math.min(255,midPathSamples+1);
    const downgraded=new Map(stats);
    downgraded.set(pair.id,{...pair,state:'in-progress'});
    return downgraded;
  };
  return snapshot;
};
window.__rtcMidPathEvidence=()=>({samples:midPathSamples, otherNativeSamples:otherMidPathSamples,
  lastAlternative:lastMidPathAlternative,lastRouteCheck:oldMidPathPeer?.lastRouteCheckCode||null,
  oldChannel:oldMidPathPeer?.channel?.readyState||'none',
  reconnects:oldMidPathPeer?.transferEvents?.['route-check-reconnect']||0});
"""

# Deterministic fork of the native scenario: test the response to an exhausted
# route check, not the browser's detection/classification of that condition.
# Real normal path checks still run; only one allowed old-send checkpoint
# becomes a negative result. No candidate/stats/socket/channel API is replaced.
MIDPATH_BOUNDARY_INSTRUMENT = """
const nativeTransferPath=requireTransferPath;
let midPathBoundary=null;
requireTransferPath=async (peer,token,phase)=>{
  const allowed=await nativeTransferPath(peer,token,phase);
  const fault=midPathBoundary;
  if (allowed && fault && !fault.fired && fault.peer===peer && fault.token===token &&
      fault.channel===peer.channel && state.peers.get(peer.id)===peer &&
      phase==='传输途中' && token.sentPayload && !token.cancelled) {
    if (fault.hold) {
      await new Promise(resolve=>{fault.release=resolve;});
      fault.release=null;
    }
    fault.fired=true;
    throw new TransferPathCheckError(phase,'prflx-unverified',true);
  }
  return allowed;
};
window.__rtcArmMidPathBoundary=async(hold=false)=>{
  const peer=[...state.peers.values()][0],channel=peer?.channel;
  const tokens=peer ? [...peer.sending.values()] : [];
  const token=tokens[0], snapshot=await midPathSnapshot(peer);
  if (!snapshot.pathAllowed || !peer.verified || !peer.remoteReady || peer.attempt>=4 ||
      !(peer.pc instanceof RTCPeerConnection) || !(channel instanceof RTCDataChannel) ||
      channel.readyState!=='open' || channel.ordered!==true || token?.channel!==channel ||
      tokens.length!==1 || !token.sentPayload || token.stream || token.cancelled)
    throw Error('expected one verified native ordinary send before the injected rejection');
  midPathBoundary={peer,channel,token,ws:state.ws,hold,release:null,fired:false};
  return snapshot;
};
window.__rtcMidPathBoundaryHeld=()=>typeof midPathBoundary?.release==='function';
window.__rtcReleaseMidPathBoundary=()=>midPathBoundary?.release?.();
window.__rtcMidPathRetainedReceive=()=>{
  const job=pinned?.job;
  return {sameSocket:!!pinned && state.ws===pinned.ws,
    sameJob:!!job && state.jobs.includes(job),oldClosed:pinned?.channel?.readyState==='closed',
    recovering:!!job?.recovering,prefix:job?.received??0,saved:!!job?.url};
};
window.__rtcMidPathBoundaryEvidence=()=>{
  const fault=midPathBoundary;
  const replacement=fault && state.peers.get(fault.peer.id);
  return {fired:!!fault?.fired,reconnects:fault?.peer.transferEvents?.['route-check-reconnect']||0,
    sameSocket:state.ws===fault?.ws,newPeer:!!replacement && replacement!==fault.peer,
    newChannel:!!replacement?.channel && replacement.channel!==fault.channel,
    oldClosed:fault?.channel.readyState==='closed',
    native:replacement?.pc instanceof RTCPeerConnection &&
      replacement.channel instanceof RTCDataChannel};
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


def inject_observation(route, *, boundary=False):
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
        ("        token.sentPayload = true;",
         """        token.sentPayload = true;
        if (rtcBenchActive) {
          rtcBenchPeak=Math.max(rtcBenchPeak,peer.channel.bufferedAmount);
          rtcBenchBytes+=chunk.byteLength;
          rtcBenchFrames+=1;
        }"""),
    )
    for original, replacement in substitutions:
        assert source.count(original) == 1, original
        source = source.replace(original, replacement)
    route.fulfill(response=response, body=source + INSTRUMENT + FAULT_INSTRUMENT + BENCH_INSTRUMENT + MIDPATH_INSTRUMENT +
                  (MIDPATH_BOUNDARY_INSTRUMENT if boundary else ""))


def stage_gated_receive(a, b, name, payload, extra_files=(), *, offset=256 * 1024):
    a.locator("#send-files").set_input_files([
        {"name": filename, "mimeType": "application/octet-stream", "buffer": data}
        for filename, data in [(name, payload), *extra_files]
    ])
    a.locator("#sent-files").get_by_text(name, exact=True).wait_for(timeout=8000)
    a.evaluate("([name, offset]) => window.__rtcGateSource(name, offset)", [name, offset])
    row = b.locator("#incoming-requests .file-row").filter(has_text=name)
    if extra_files:
        b.locator("#incoming-requests").get_by_role(
            "button", name=f"接收全部 ({1 + len(extra_files)})", exact=True).click(timeout=8000)
    else:
        row.get_by_role("button", name="接收", exact=True).click(timeout=8000)
    timeout = 30000 if offset > 256 * 1024 else 8000
    a.wait_for_function("() => window.__rtcSourceHeld()", timeout=timeout)
    b.wait_for_function("""offset => {
        const e=window.__rtcReceiveEvidence();
        return e.receiving && e.received===offset && e.native && e.verified;
    }""", arg=offset, timeout=timeout)
    return row, b.evaluate("window.__rtcPinReceive()")


def verify_ordinary_download(b, row, name, expected):
    link = row.locator("a.download-link")
    with b.expect_download(timeout=90000) as info:
        link.click(timeout=90000)
    assert info.value.suggested_filename == name
    saved = Path(info.value.path()).read_bytes()
    assert saved == expected
    assert hashlib.sha256(saved).digest() == hashlib.sha256(expected).digest()
    info.value.delete()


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
    offset = 9 * 1024 * 1024 + 256 * 1024
    payload = bytes(range(251)) * 42000 + b"?"
    extra = [(f"native-queued-{i}.bin", bytes([i]) * (32768 * i + 1)) for i in range(1, 5)]
    row, pinned = stage_gated_receive(a, b, name, payload, extra, offset=offset)
    parts = b.evaluate("""() => window.__rtcReceiveParts()""")
    assert parts == {"segments": 9, "frames": 16}, parts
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
    return "passed"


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


def unanswered_drain_attempt(a, b):
    # Keep a real source read outstanding through all three drain requests.
    # The old sender cannot ACK until the read returns. No peer, path check,
    # timer, ACK or channel is replaced by the test.
    offset = 9 * 1024 * 1024 + 256 * 1024
    fixtures = [("drain-first.bin", bytes(range(253)) * 41000 + b"!")]
    fixtures += [(f"drain-next-{i}.bin", bytes([i]) * size)
                 for i, size in enumerate([65537, 8193, 32768, 1, 0], start=1)]
    names = [name for name, _ in fixtures]
    a.evaluate("names => window.__rtcObserveBatch(names)", names)
    _, pinned = stage_gated_receive(a, b, *fixtures[0], fixtures[1:], offset=offset)
    before = b.evaluate("window.__rtcDrainSnapshot()")
    try:
        a.wait_for_function("() => window.__rtcOldSendCancelled()", timeout=45000)
        b.wait_for_function("() => window.__rtcClosedTransfers().some(t=>t.drainReconnects)",
                            timeout=35000)
        history = b.evaluate("window.__rtcClosedTransfers()")
        closed = next(t for t in reversed(history) if t.get("drainReconnects"))
        assert closed["drainRequestsSent"] - before["drainRequestsSent"] == 3, closed
        assert closed.get("drainAcksReceived", 0) == before["drainAcksReceived"], closed
        assert closed["requestsSent"] == before["requestsSent"], closed
    finally:
        a.evaluate("window.__rtcReleaseSource()")
    for name, data in fixtures:
        row = b.locator("#incoming-requests .file-row").filter(has_text=name)
        verify_ordinary_download(b, row, name, data)
    evidence = b.evaluate("name => window.__rtcStallResult(name)", names[0])
    assert all(evidence[k] for k in ("sameJob","sameSocket","verified","native","saved")), evidence
    assert not evidence["samePeer"] and not evidence["sameChannel"], evidence
    assert evidence["disconnects"] == pinned["disconnects"], evidence
    assert evidence["resumedBytes"] == offset and evidence["resumeCount"] == 1, evidence
    assert evidence["stallRecoveries"] == 1 and evidence["lastStallOrigin"] == "receiver", evidence
    requests = a.evaluate("window.__rtcEndBatch()")
    assert requests == [[1,0],[1,offset],[2,0],[3,0],[4,0],[5,0],[6,0]], requests
    records = b.evaluate("names => window.__rtcBatchOutcomes(names)", names)
    assert [r["connectionRestarts"] for r in records] == [1,0,0,0,0,0], records
    assert all(r["phase"] == "verified" and r["saveReady"] for r in records), records
    print("DRAIN_REPLACEMENT_BATCH", json.dumps({"requests": requests, "downloadsByteAndSha256Verified": 6,
          "drainRequests": 3, "acks": 0, **evidence}), flush=True)
    return "passed"


def midpath_recovery_attempt(a, b):
    endpoints = [(a, b), (b, a)]
    initial = [page.evaluate("() => window.__rtcCurrentMidPath()") for page, _ in endpoints]
    print("MIDPATH_RTC_STAGE", json.dumps({"stage": "active-preflight", "endpoints": initial}), flush=True)
    for (sender, receiver), sample in zip(endpoints, initial):
        if sample["eligible"]:
            break
    else:
        print("MIDPATH_RTC_BLOCKED: eligible active selected pair unavailable", flush=True)
        return "blocked"
    name = "native-midpath-recovery.bin"
    payload = b"A" * (256 * 1024) + b"B" * (256 * 1024) + b"C" * 19
    row, pinned = stage_gated_receive(sender, receiver, name, payload)

    def stage(label):
        after = {"stage": label, "sender": sender.evaluate("() => window.__rtcMidPathEvidence()"),
                 "receiver": receiver.evaluate("name => window.__rtcStallResult(name)", name)}
        print("MIDPATH_RTC_STAGE", json.dumps(after), flush=True)
        return after["sender"], after["receiver"]

    try:
        armed = sender.evaluate("() => window.__rtcArmMidPath()")
        print("MIDPATH_RTC_STAGE", json.dumps({"stage": "source-held", "bytes": pinned["received"],
                                              "activeSender": armed}), flush=True)
    finally:
        sender.evaluate("window.__rtcReleaseSource()")
    if not armed["eligible"]:
        verify_ordinary_download(receiver, row, name, payload)
        print("MIDPATH_RTC_BLOCKED: selected pair changed before fault; baseline file saved", flush=True)
        return "blocked"
    try:
        sender.wait_for_function("() => window.__rtcMidPathEvidence().reconnects === 1", timeout=15000)
    except PlaywrightTimeout:
        observed, result = stage("wait-reconnect-timeout")
        if not observed["samples"] and observed["otherNativeSamples"] and result["saved"] and result["samePeer"]:
            verify_ordinary_download(receiver, row, name, payload)
            print("MIDPATH_RTC_BLOCKED: no eligible fault sample; unchanged channel file saved", flush=True)
            return "blocked"
        raise
    stage("old-channel-reconnect-requested")
    try:
        verify_ordinary_download(receiver, row, name, payload)
    except PlaywrightTimeout:
        stage("download-timeout")
        raise
    observed, result = stage("download-verified")
    assert all(result[k] for k in ("sameSocket","sameJob","verified","native","saved")), result
    assert not result["samePeer"] and not result["sameChannel"], result
    assert result["disconnects"] == pinned["disconnects"], result
    assert result["resumedBytes"] == 512 * 1024 and result["resumeCount"] == 1, result
    assert observed["samples"] >= 9 and observed["oldChannel"] == "closed", observed
    print("PASS: native RTC replaced the rejected path and stored exact resumed bytes", flush=True)
    return "passed"

def midpath_boundary_attempt(a, b):
    initial = [page.evaluate("() => window.__rtcCurrentMidPath()") for page in (a, b)]
    print("MIDPATH_BOUNDARY_RTC_STAGE", json.dumps({"stage": "initial-native", "endpoints": initial}), flush=True)
    if not all(row["pathAllowed"] and row["attempt"] < 4 for row in initial):
        print("MIDPATH_BOUNDARY_RTC_BLOCKED: approved native path or retry budget unavailable", flush=True)
        return "blocked"
    name = "native-midpath-boundary.bin"
    payload = b"A" * (256 * 1024) + b"B" * (256 * 1024) + b"C" * 19
    row, pinned = stage_gated_receive(a, b, name, payload)
    try:
        a.evaluate("() => window.__rtcArmMidPathBoundary()")
    finally:
        a.evaluate("window.__rtcReleaseSource()")
    try:
        a.wait_for_function("() => window.__rtcMidPathBoundaryEvidence().reconnects === 1", timeout=15000)
        verify_ordinary_download(b, row, name, payload)
    finally:
        sender = a.evaluate("() => window.__rtcMidPathBoundaryEvidence()")
        receiver = b.evaluate("name => window.__rtcStallResult(name)", name)
        print("MIDPATH_BOUNDARY_RTC_STAGE", json.dumps({"stage": "download-check", "sender": sender,
                                                       "receiver": receiver}), flush=True)
    for key in ("fired","sameSocket","newPeer","newChannel","oldClosed","native"):
        assert sender[key], sender
    assert sender["reconnects"] == 1, sender
    assert all(receiver[k] for k in ("sameSocket","sameJob","verified","native","saved")), receiver
    assert not receiver["samePeer"] and not receiver["sameChannel"], receiver
    assert receiver["disconnects"] == pinned["disconnects"], receiver
    assert pinned["received"] == 256 * 1024, pinned
    assert receiver["resumedBytes"] == 512 * 1024 and receiver["resumeCount"] == 1, receiver
    replacement = [page.evaluate("() => window.__rtcCurrentMidPath()") for page in (a, b)]
    assert all(s["pathAllowed"] and s["ready"] and s["attempt"] > start["attempt"]
               for s, start in zip(replacement, initial)), replacement
    print("MIDPATH_BOUNDARY_NATIVE_SAVE", json.dumps({"resumeOffset": receiver["resumedBytes"],
          "bytes": len(payload), "sha256Verified": True, "replacementRoutes": [s["activeRoute"] for s in replacement],
          "scope": "injected negative controller result, not natural ICE reclassification"}), flush=True)
    return "passed"


def midpath_bidirectional_attempt(a, b):
    marker = "MIDPATH_BIDIRECTIONAL_RTC_STAGE"
    initial = [page.evaluate("() => window.__rtcCurrentMidPath()") for page in (a, b)]
    print(marker, json.dumps({"stage": "initial-native", "endpoints": initial}), flush=True)
    if not all(row["pathAllowed"] and row["attempt"] < 4 for row in initial):
        print("MIDPATH_BIDIRECTIONAL_RTC_BLOCKED: approved native path or retry budget unavailable", flush=True)
        return "blocked"
    batch = 256 * 1024
    a_name, b_name = "native-bidirectional-a.bin", "native-bidirectional-b.bin"
    a_payload = b"A" * batch + b"B" * batch + b"C" * 19
    b_payload = b"X" * batch + b"Y" * batch + b"Z" * 23
    try:
        a_row, pinned_b = stage_gated_receive(a, b, a_name, a_payload)
        b_row, pinned_a = stage_gated_receive(b, a, b_name, b_payload)
        assert all(pinned["received"] == batch and pinned["sameSocket"] and pinned["sameJob"]
                   for pinned in (pinned_a, pinned_b)), (pinned_a, pinned_b)
        assert not a_row.locator("a.download-link").count() and not b_row.locator("a.download-link").count()
        a.evaluate("() => window.__rtcArmMidPathBoundary(true)")
        a.evaluate("() => window.__rtcReleaseSource()")
        # The second A batch was verified before its read was held. Stop at
        # the next checkpoint and wait for B's accepted bytes, not A's sends.
        a.wait_for_function("() => window.__rtcMidPathBoundaryHeld()", timeout=10000)
        b.wait_for_function("""() => {
            const e=window.__rtcReceiveEvidence();
            return e.sameSocket && e.samePeer && e.sameChannel && e.sameJob &&
                   e.receiving && e.received===512*1024;
        }""", timeout=10000)
        a.evaluate("() => window.__rtcReleaseMidPathBoundary()")
        a.wait_for_function("() => window.__rtcMidPathBoundaryEvidence().reconnects===1", timeout=10000)
        retained = []
        for page, prefix in ((a, batch), (b, 2 * batch)):
            page.wait_for_function("""() => {
                const e=window.__rtcMidPathRetainedReceive();
                return e.oldClosed && e.recovering;
            }""", timeout=5000)
            actual = page.evaluate("() => window.__rtcMidPathRetainedReceive()")
            assert actual == {"sameSocket": True, "sameJob": True, "oldClosed": True,
                              "recovering": True, "prefix": prefix, "saved": False}, actual
            retained.append(actual)
        # The reverse sender cannot release its remaining old bytes until the
        # old shared channel closed and both receive jobs retained their prefixes.
        assert b.evaluate("() => window.__rtcSourceHeld()")
        b.evaluate("() => window.__rtcReleaseSource()")
        verify_ordinary_download(b, a_row, a_name, a_payload)
        verify_ordinary_download(a, b_row, b_name, b_payload)
        trigger = a.evaluate("() => window.__rtcMidPathBoundaryEvidence()")
        assert all(trigger[k] for k in ("fired", "sameSocket", "newPeer", "newChannel", "oldClosed", "native")), trigger
        assert trigger["reconnects"] == 1, trigger
        final = []
        for page, name, prefix, pinned in ((a, b_name, batch, pinned_a), (b, a_name, 2 * batch, pinned_b)):
            outcome = page.evaluate("name => window.__rtcStallResult(name)", name)
            assert all(outcome[k] for k in ("sameSocket", "sameJob", "verified", "native", "saved")), outcome
            assert not outcome["samePeer"] and not outcome["sameChannel"], outcome
            assert outcome["disconnects"] == pinned["disconnects"], outcome
            assert outcome["resumedBytes"] == prefix and outcome["resumeCount"] == 1, outcome
            queue = page.evaluate("name => window.__rtcQueueEvidence([name])", name)
            assert queue["total"] == queue["verified"] == queue["unique"] == 1 and queue["remaining"] == 0, queue
            final.append(outcome)
        replacements = [page.evaluate("() => window.__rtcCurrentMidPath()") for page in (a, b)]
        assert all(after["pathAllowed"] and after["ready"] and after["attempt"] > before["attempt"]
                   for after, before in zip(replacements, initial)), replacements
        print("MIDPATH_BIDIRECTIONAL_NATIVE_SAVE", json.dumps({
            "resumeOffsetsByReceiver": [row["resumedBytes"] for row in final],
            "bothDownloadsByteAndSha256Verified": True, "retained": retained, "replacementRoutes": [
                row["activeRoute"] for row in replacements],
            "scope": "same-peer native RTC, injected negative boundary, not natural ICE reclassification",
        }), flush=True)
        return "passed"
    finally:
        # Ensure no harness hold survives an assertion/timeout.
        a.evaluate("() => window.__rtcReleaseMidPathBoundary()")
        for page in (a, b):
            page.evaluate("() => { if (window.__rtcSourceHeld()) window.__rtcReleaseSource(); }")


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


def shield_attempt(browser):
    contexts = [browser.new_context(accept_downloads=True) for _ in range(3)]
    errors = []
    try:
        pages = []
        code = "SHD" + uuid.uuid4().hex[:11].upper()
        def enter(page):
            page.on("pageerror", lambda err: errors.append(str(err)))
            page.goto(BASE + "/")  # ordinary entry, never QA mode
            page.locator("#room-code-input").fill(code)
            page.locator("#enter-room").click()
            page.locator("#room-screen").wait_for(state="visible", timeout=20000)

        for index, context in enumerate(contexts):
            context.add_init_script("localStorage.setItem('lan-room-device-name', " +
                                    json.dumps("Shield Device " + "ABC"[index]) + ");")
            context.route("**/static/app.js", lambda route: inject_observation(route))
            page = context.new_page()
            enter(page)
            pages.append(page)
            if index == 1:
                pages[0].locator("#toast-message").filter(has_text="新设备已加入配对：Shield Device B").wait_for(timeout=5000)
                assert pages[0].locator("#toast").get_attribute("aria-hidden") == "true"
                assert "Shield Device B" in pages[0].locator("#peer-live-status").text_content()

        a, b, c = pages
        def native_ready(page):
            page.wait_for_function("""() => {
              try {
                const e=window.__rtcEvidence();
                return e.signal && e.peers.length===2 && e.peers.every(p=>p.native && p.ready && p.verified && p.remoteReady);
              } catch { return false; }
            }""", timeout=60000)
        for page in pages:
            native_ready(page)
        print("SHIELD_NATIVE_MESH_READY", flush=True)
        def row(page, name):
            return page.locator("#incoming-requests .file-row").filter(has_text=name)
        def share(page, name, payload):
            page.locator("#send-files").set_input_files([
                {"name":name, "mimeType":"application/octet-stream", "buffer":payload}])
        def block_button(page, label):
            return page.locator("#peer-list").get_by_role("button", name=label, exact=True)
        def verify_receive(page, name, payload, label="接收"):
            item=row(page,name)
            item.get_by_role("button", name=label, exact=True).click(timeout=20000)
            verify_ordinary_download(page,item,name,payload)
        saved_payload = b"verified before blocking"
        share(b,"shield-saved.bin",saved_payload)
        verify_receive(a,"shield-saved.bin",saved_payload)

        # One same-profile follower exercises the actual delegated action and
        # takeover; 320px viewport verifies the new compact layout.
        follower = contexts[0].new_page()
        follower.set_viewport_size({"width":320,"height":760})
        enter(follower)
        block_button(follower,"屏蔽 Shield Device B").wait_for(timeout=15000)
        bbox=block_button(follower,"屏蔽 Shield Device B").bounding_box()
        assert bbox["width"]>=44 and bbox["height"]>=44 and bbox["x"]+bbox["width"]<=320, bbox
        assert follower.evaluate("document.documentElement.scrollWidth <= innerWidth")
        held = b"blocked active receive" * 65536
        stage_gated_receive(b,a,"shield-active.bin",held,[("shield-queued.bin",b"queued before block")])
        outgoing=b"blocked outgoing receive" * 65536
        stage_gated_receive(a,b,"shield-outgoing.bin",outgoing)
        follower.locator("#peer-list").get_by_role("button", name="屏蔽 Shield Device B", exact=True).click()
        follower.locator("#action-confirm-accept").click()
        a.locator("#peer-list .device-row").filter(has_text="Shield Device B").get_by_text("已屏蔽",exact=True).wait_for()
        follower.locator("#peer-list .device-row").filter(has_text="Shield Device B").get_by_text("已屏蔽",exact=True).wait_for()
        for name in ("shield-active.bin","shield-queued.bin"):
            row(a,name).locator(".transfer-status").filter(has_text="已取消").wait_for()
        assert a.evaluate("names=>{const e=window.__rtcQueueEvidence(names);return !e.active && e.remaining===0 && e.verified===0}", ["shield-active.bin","shield-queued.bin"])
        b.evaluate("window.__rtcReleaseSource()")
        a.evaluate("window.__rtcReleaseSource()")
        for page in (a,b):
            page.wait_for_function("window.__rtcBenchIdle()",timeout=10000)
        assert b.evaluate("window.__rtcReceiveEvidence().received <= 256 * 1024")
        assert b.evaluate("window.__rtcQueueEvidence(['shield-outgoing.bin']).verified") == 0
        assert a.locator("#peer-list .device-row").count()==2
        assert "已屏蔽" in a.locator("#peer-live-status").text_content()
        # New metadata cannot cross the shield, but C can receive from both.
        pa=b"new from A"; pb=b"new from B"
        share(a,"shield-a-new.bin",pa); share(b,"shield-b-new.bin",pb)
        verify_receive(c,"shield-a-new.bin",pa)
        verify_receive(c,"shield-b-new.bin",pb)
        assert row(a,"shield-b-new.bin").count()==0
        assert row(b,"shield-a-new.bin").count()==0
        verify_ordinary_download(a,row(a,"shield-saved.bin"),"shield-saved.bin",saved_payload)
        print("SHIELD_LOCAL_ISOLATION", flush=True)

        # Authenticated refresh of the blocked member, then same-profile
        # owner closes. Neither event may silently lift the local policy.
        b.reload()
        b.locator("#enter-room").click()
        b.locator("#room-screen").wait_for(state="visible", timeout=30000)
        for page in pages:
            native_ready(page)
        a.locator("#peer-list .device-row").filter(has_text="Shield Device B").get_by_text("已屏蔽",exact=True).wait_for()
        assert "新设备已加入配对：Shield Device B" not in a.locator("#toast-message").text_content()
        assert row(b,"shield-a-new.bin").count()==0
        a.close()
        native_ready(follower)
        follower.locator("#peer-list .device-row").filter(has_text="Shield Device B").get_by_text("已屏蔽",exact=True).wait_for()
        # Foreground mobile peer UI in English, including the action and status.
        follower.locator("#room-language").click()
        block_button(follower,"Unblock Shield Device B").wait_for()
        assert "Blocked" in follower.locator("#peer-live-status").text_content()
        assert follower.evaluate("document.documentElement.scrollWidth <= innerWidth")
        follower.locator("#share-tab").click()
        share(follower,"shield-owner-fresh.bin",b"fresh after owner takeover")
        verify_receive(c,"shield-owner-fresh.bin",b"fresh after owner takeover")
        assert row(b,"shield-owner-fresh.bin").count()==0
        assert row(b,"shield-a-new.bin").count()==0
        new_payload=b"fresh after authenticated reconnect"
        share(b,"shield-resumed.bin",new_payload)
        verify_receive(c,"shield-resumed.bin",new_payload)
        assert row(follower,"shield-resumed.bin").count()==0
        follower.locator("#receive-tab").click()
        verify_ordinary_download(follower,row(follower,"shield-saved.bin"),"shield-saved.bin",saved_payload)
        block_button(follower,"Unblock Shield Device B").click()
        block_button(follower,"Block Shield Device B").wait_for(timeout=20000)
        row(follower,"shield-resumed.bin").wait_for(timeout=20000)
        assert follower.evaluate("names=>{const e=window.__rtcQueueEvidence(names);return !e.active && e.remaining===0 && e.verified===0}", ["shield-active.bin","shield-queued.bin"])
        verify_receive(follower,"shield-resumed.bin",new_payload,label="Receive")
        assert not errors,errors
        print("PASS: native ordinary 3-peer local block, both held send/receive halted and queue revoked, verified saves retained, three unaffected peer downloads, reconnect and mirrored takeover, safe unblocking", flush=True)
    finally:
        for context in contexts:
            context.close()


def app_attempt(browser, *, midpath=None):
    contexts = [browser.new_context(accept_downloads=True) for _ in range(2)]
    pages = []
    errors = []
    try:
        for context in contexts:
            context.route("**/static/app.js", lambda route: inject_observation(
                route, boundary=midpath in (midpath_boundary_attempt, midpath_bidirectional_attempt)))
            page = context.new_page()
            page.on("pageerror", lambda err: errors.append(str(err)))
            page.goto(BASE + ("/" if midpath is unanswered_drain_attempt else "/?qa=1"))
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
                if midpath:
                    marker = {
                        midpath_boundary_attempt: "MIDPATH_BOUNDARY_RTC_STAGE",
                        midpath_bidirectional_attempt: "MIDPATH_BIDIRECTIONAL_RTC_STAGE",
                    }.get(midpath, "MIDPATH_RTC_STAGE")
                    print(marker, json.dumps({"stage": "peers-not-ready", "endpoints": [
                        page.evaluate("() => window.__rtcCurrentMidPath()") for page in pages]}), flush=True)
                print("BLOCKED: actual same-host application path did not become ready; no production policy override and no payload claim")
                return "blocked"
            a.wait_for_timeout(200)
        assert all(row["peers"][0]["native"] and row["peers"][0]["verified"] and
                   row["peers"][0]["remoteReady"] for row in evidence), evidence
        print("APP_RTC_READY", json.dumps(evidence, ensure_ascii=False))
        if midpath:
            outcome = midpath(a, b)
            assert not errors, errors
            return outcome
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
        receive_stall_attempt(a, b)
        unanswered_drain_attempt(a, b)
        ordinary_buffer_benchmark(a, b)
        assert not errors, errors
        print("PASS: actual app signalling, verified native RTC, streamed OPFS commit and normal download", json.dumps(result))
        return "passed"
    finally:
        for context in contexts:
            context.close()


with sync_playwright() as p:
    binary = os.getenv("CHROMIUM_BINARY")
    browser = p.chromium.launch(headless=True, **({"executable_path": binary} if binary else {}))
    if os.getenv("SAMEWAVE_LOCAL_SHIELD_ONLY"):
        shield_attempt(browser)
        browser.close()
        raise SystemExit(0)
    if os.getenv("SAMEWAVE_ORDINARY_DRAIN_REPLACEMENT_ONLY"):
        result = app_attempt(browser, midpath=unanswered_drain_attempt)
        print("ORDINARY_DRAIN_REPLACEMENT_RTC_RESULT", result, flush=True)
        browser.close()
        assert result == "passed", "six-file ordinary drain acceptance requires a strictly verified native channel"
        raise SystemExit(0)
    if os.getenv("SAMEWAVE_ORDINARY_SEGMENTED_RESUME_ONLY"):
        result = app_attempt(browser, midpath=signal_close_attempt)
        print("ORDINARY_SEGMENTED_RESUME_RTC_RESULT", result, flush=True)
        browser.close()
        assert result == "passed", "no strictly verified native ordinary resume observed"
        raise SystemExit(0)
    if os.getenv("SAMEWAVE_MIDPATH_BIDIRECTIONAL_ONLY"):
        print("MIDPATH_BIDIRECTIONAL_RTC_RESULT", app_attempt(browser, midpath=midpath_bidirectional_attempt), flush=True)
        browser.close()
        raise SystemExit(0)
    if os.getenv("SAMEWAVE_MIDPATH_BOUNDARY_ONLY"):
        print("MIDPATH_BOUNDARY_RTC_RESULT", app_attempt(browser, midpath=midpath_boundary_attempt), flush=True)
        browser.close()
        raise SystemExit(0)
    if os.getenv("SAMEWAVE_MIDPATH_ONLY"):
        print("MIDPATH_RTC_RESULT", app_attempt(browser, midpath=midpath_recovery_attempt), flush=True)
        browser.close()
        raise SystemExit(0)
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
    print("MIDPATH_BOUNDARY_RTC_RESULT", app_attempt(browser, midpath=midpath_boundary_attempt), flush=True)
    print("MIDPATH_BIDIRECTIONAL_RTC_RESULT", app_attempt(browser, midpath=midpath_bidirectional_attempt), flush=True)
    print("MIDPATH_RTC_RESULT", app_attempt(browser, midpath=midpath_recovery_attempt), flush=True)
    print("APP_RTC_RESULT", app_attempt(browser))
    browser.close()
