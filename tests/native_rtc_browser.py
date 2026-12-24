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
  window.__rtcSaved=async jobName=>{
    const saved=await handle.getFile();
    const job=state.jobs.find(j=>j.streamSaved && (!jobName || j.name===jobName));
    // Bounded readback from the actual OPFS file; Python hashlib computes
    // the expected digest from the independently generated source.
    const digest=await sha256Hex(saved);
    return {bytes:saved.size,digest,saved:!!job?.streamSaved,
      metrics:job?.streamMetrics||null,url:job?.url||null,chunks:job?.chunks.length};
  };
  window.__rtcRemove=()=>root.removeEntry(name);
};

window.__rtcQuotaPicker=async()=>{
  const root=await navigator.storage.getDirectory(), name='rtc-quota-prior.bin';
  const handle=await root.getFileHandle(name,{create:true});
  const initial=await handle.createWritable();
  await initial.write(new TextEncoder().encode('prior destination'));
  await initial.close();
  let successfulWrites=0, aborted=0;
  window.showSaveFilePicker=async()=>({createWritable:async options=>{
    const writable=await handle.createWritable(options);
    return {async write(bytes){
      if(successfulWrites)throw new DOMException('fixture quota','QuotaExceededError');
      await writable.write(bytes);
      successfulWrites++;
    }, close:()=>writable.close(),async abort(){await writable.abort();aborted++;}};
  }});
  window.__rtcQuotaReport=async(name)=>{
    const job=state.jobs.find(j=>j.name===name);
    return {metrics:job?.streamMetrics,streamMode:!!job?.streamMode,
      status:job?.status,url:job?.url,
      prior:await (await handle.getFile()).text(),successfulWrites,aborted};
  };
  window.__rtcQuotaRemove=()=>root.removeEntry(name);
  renderRoomFiles();
};
window.__rtcPinStream=()=>{
  const job=state.active, s=job?.streamSession;
  if(!s?.started) throw Error('stream not started');
  window.__rtcStreamPin={job,s,peer:s.peer,channel:s.channel,ws:state.ws};
};
window.__rtcStreamResumeEvidence=name=>{
  const p=window.__rtcStreamPin, job=state.jobs.find(j=>j.name===name);
  const peer=job && state.peers.get(job.peerId);
  return {sameJob:job===p.job, sameWriter:p.s.done?.status==='saved',
    newSocket:state.ws!==p.ws,newPeer:peer!==p.peer,newChannel:peer?.channel!==p.channel,
    verified:!!peer?.ready&&!!peer.verified,native:peer?.channel instanceof RTCDataChannel,
    resumedBytes:job?.resumedBytes,resumeCount:job?.resumeCount,saved:job?.streamSaved,
    recovering:job?.recovering,phase:p.s.receiver.phase,
    senderReportedScanBytes:p.s.prefixScannedBytes,prefixExtensionMs:p.s.prefixExtensionMs,
    stallRecoveries:job?.stallRecoveryCount,lastStall:job?.streamMetrics?.lastStall||p.s.lastStall};
};
// Drop exactly one ordered stream-end in the fault fixture. Leave all
// application peer verification, timers, payload frames and storage real.
window.__rtcDropOneStreamEnd=()=>{
  const peer=[...state.peers.values()][0], channel=peer?.channel;
  if(!peer?.ready||!peer.verified||!(channel instanceof RTCDataChannel)) throw Error('no verified native channel');
  const send=channel.send.bind(channel);
  window.__rtcDroppedStreamEnd=0;
  channel.send=data=>{
    if(typeof data==='string'&&JSON.parse(data).kind==='stream-end'&&!window.__rtcDroppedStreamEnd){
      window.__rtcDroppedStreamEnd=1;
      return;
    }
    return send(data);
  };
};
window.__rtcSeedDestination=async()=>{
  const root=await navigator.storage.getDirectory();
  const handle=await root.getFileHandle('rtc-app-fixture.bin',{create:true});
  const w=await handle.createWritable();
  await w.write('prior committed contents');
  await w.close();
};
window.__rtcWatchStreamSource=name=>{
  const file=[...state.outbound.values()].flatMap(files=>[...files.values()])
    .find(f=>f.name===name);
  const peer=[...state.peers.values()][0], channel=peer.channel;
  if (!file || !peer.ready || !peer.verified) throw Error('stream probe needs verified peer and source');
  const slice=file.slice.bind(file);
  const before=peer.transferEvents?.['stream-credit:received']||0;
  let reads=0,bytes=0,maxRead=0;
  file.slice=(start,end)=>{
    const part=slice(start,end);
    reads++;bytes+=part.size;maxRead=Math.max(maxRead,part.size);
    return part;
  };
  window.__rtcStreamSourceResult=()=>{
    file.slice=slice;
    return {reads,bytes,maxRead,credits:(peer.transferEvents?.['stream-credit:received']||0)-before,
      sameChannel:state.peers.get(peer.id)===peer && peer.channel===channel && peer.ready && peer.verified};
  };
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
window.__rtcBatchReport=()=>diagnosticsSnapshot().receive;
window.__rtcTransferReport=()=>diagnosticsSnapshot();
window.__rtcDrainSnapshot=()=>diagnosticsSnapshot().peers[0].transfer;
window.__rtcClosedTransfers=()=>diagnosticsSnapshot().closedTransferHistory;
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


def interrupted_batch_attempt(a, b):
    # R10 + R11 on loopback. The first interruption emulates browser offline
    # and closes the signaling socket. The second catches file 2 in flight
    # with file 1 already verified and files 3–6 still waiting.
    prefix = 256 * 1024
    fixtures = [(f"double-break-{i}.bin", bytes([i]) * size) for i, size in
                enumerate([3*prefix+1, 2*prefix+17, 8193, 32768, 1, 0], start=1)]
    names = [name for name, _ in fixtures]
    a.evaluate("names => window.__rtcObserveBatch(names)", names)
    _, pinned = stage_gated_receive(a, b, *fixtures[0], fixtures[1:])
    a.evaluate("name => window.__rtcGateSource(name)", names[1])
    for index in (0, 1):
        if index:
            a.wait_for_function("() => window.__rtcSourceHeld()", timeout=45000)
            b.wait_for_function("""() => {
              const e=window.__rtcReceiveEvidence();
              return e.receiving && e.received===256*1024 && e.native && e.verified;
            }""", timeout=8000)
            pinned = b.evaluate("window.__rtcPinReceive()")
        queue = b.evaluate("names => window.__rtcQueueEvidence(names)", names)
        assert queue["verified"] == index and queue["remaining"] == 5-index, queue
        assert pinned["received"] == prefix and queue["active"], (pinned, queue)
        try:
            if index == 0:
                b.context.set_offline(True)
                offline = time.monotonic()
            b.evaluate("window.__rtcCloseSignal()")
            b.wait_for_function("count => window.__rtcReceiveEvidence().disconnects > count",
                                arg=pinned["disconnects"], timeout=8000)
            if index == 0:
                time.sleep(max(0, offline + 10 - time.monotonic()))
                assert not b.evaluate("window.__rtcEvidence().signal")
        finally:
            try:
                a.evaluate("window.__rtcReleaseSource()")
            finally:
                if index == 0:
                    b.context.set_offline(False)
        b.wait_for_function("name => window.__rtcResumeEvidence(name).saved",
                            arg=names[index], timeout=45000)
        resume = b.evaluate("name => window.__rtcResumeEvidence(name)", names[index])
        assert all(resume[k] for k in ("sameJob","newSocket","newPeer","native","verified")), resume
        assert resume["resumedBytes"] == prefix and resume["resumeCount"] == 1, resume

    for name, data in fixtures:
        row = b.locator("#incoming-requests .file-row").filter(has_text=name)
        verify_ordinary_download(b, row, name, data)
    requests = a.evaluate("window.__rtcEndBatch()")
    assert requests == [[1,0],[1,prefix],[2,0],[2,prefix],[3,0],[4,0],[5,0],[6,0]], requests
    report = b.evaluate("window.__rtcBatchReport()")
    records = report["recent"]
    assert len(records) == 6 and report["omittedJobs"] == report["totalJobs"] - 6, report
    assert all(r["phase"] == "verified" and r["saveReady"] and r["receivedAllBytes"]
               and r["failure"] is None for r in records), records
    for key in ("connectionRestarts", "resumeCount"):
        assert [r[key] for r in records] == [1,1,0,0,0,0], records
    assert [r["resumedBytes"] for r in records] == [prefix,prefix,0,0,0,0], records
    final = b.evaluate("names => window.__rtcQueueEvidence(names)", names)
    assert final["total"] == final["unique"] == final["verified"] == 6, final
    assert final["remaining"] == 0 and not final["active"], final
    print("BATCH_R10_R11", json.dumps({"scope":"same-host-native-chromium",
          "requests":requests, "downloadsByteAndSha256Verified":6}), flush=True)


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
    records = b.evaluate("window.__rtcBatchReport().recent")
    assert [r["connectionRestarts"] for r in records] == [1,0,0,0,0,0], records
    assert all(r["phase"] == "verified" and r["saveReady"] for r in records), records
    print("DRAIN_REPLACEMENT_BATCH", json.dumps({"requests": requests, "verified": 6,
          "drainRequests": 3, "acks": 0, **evidence}), flush=True)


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


def stream_quota_ordinary_attempt(a, b):
    name, other_name = "quota-ordinary.bin", "unrelated-copy.txt"
    payload, other = b"S"*(1024*1024+18)+b"{", b"unrelated retained download"
    a.locator("#send-files").set_input_files([
        {"name":name,"mimeType":"application/octet-stream","buffer":payload},
        {"name":other_name,"mimeType":"text/plain","buffer":other},
    ])
    incoming=b.locator("#incoming-requests .file-row")
    row=incoming.filter(has=b.get_by_text(name,exact=True))
    other_row=incoming.filter(has=b.get_by_text(other_name,exact=True))
    button=other_row.get_by_role("button",name="接收",exact=True)
    button.click(timeout=15000)
    other_link=other_row.locator("a.download-link")
    other_link.wait_for(timeout=15000)
    prior_url=other_link.get_attribute("href")
    b.evaluate("window.__rtcQuotaPicker()")
    try:
        row.get_by_role("button",name="检测流式支持",exact=True).click(timeout=15000)
        row.get_by_role("button",name="接收并保存（测试）",exact=True).click(timeout=15000)
        retry=row.get_by_role("button",name="改用普通接收",exact=True)
        retry.wait_for(timeout=30000)
        failed=b.evaluate("name=>window.__rtcQuotaReport(name)",name)
        assert failed["prior"]=="prior destination" and failed["successfulWrites"]==1 and failed["aborted"]==1,failed
        metrics=failed["metrics"]
        assert metrics["localFailure"]=={"stage":"write","code":"storage-quota"} and metrics["writtenBytes"]>0,failed
        assert metrics["cleanupState"]=="confirmed" and not metrics["channelBarrierPending"] and not failed["url"],failed
        assert other_link.get_attribute("href")==prior_url
        b.set_viewport_size({"width":390,"height":844})
        # Mobile opens on Share; activate the actual Receive tab after resizing.
        b.locator("#receive-tab").click(timeout=10000)
        assert b.locator("#receive-tab").get_attribute("aria-selected")=="true"
        zh_hint=row.get_by_text("将从头接收，可能占用更多内存。",exact=True)
        zh_hint.wait_for(state="visible",timeout=10000)
        b.locator("#room-language").click(timeout=10000)
        en_hint=row.get_by_text("Starts from the beginning and may use more memory.",exact=True)
        en_hint.wait_for(state="visible",timeout=10000)
        row.get_by_role("button",name="Use ordinary Receive instead",exact=True).wait_for(state="visible",timeout=10000)
        assert row.evaluate("node=>node.scrollWidth <= node.clientWidth + 2"), "390 px row overflows in English"
        b.locator("#room-language").click(timeout=10000)
        zh_hint.wait_for(state="visible",timeout=10000)
        assert row.evaluate("node=>node.scrollWidth <= node.clientWidth + 2"), "390 px row overflows in Chinese"
        retry.click(timeout=15000)
        row.locator("a.download-link").wait_for(timeout=30000)
        result=b.evaluate("name=>window.__rtcQuotaReport(name)",name)
        assert not result["streamMode"] and result["prior"]=="prior destination"
        assert other_link.get_attribute("href")==prior_url
        verify_ordinary_download(b,row,name,payload)
        verify_ordinary_download(b,other_row,other_name,other)
        print("STREAM_QUOTA_ORDINARY_NATIVE",json.dumps({"writtenBeforeFailure":metrics["writtenBytes"],
              "cleanupConfirmed":True,"priorDestinationPreserved":True,"unrelatedDownloadPreserved":True,
              "ordinaryBytes":len(payload),"ordinarySha256":hashlib.sha256(payload).hexdigest()}),flush=True)
        return "passed"
    finally:
        b.evaluate("window.__rtcQuotaRemove()")

def stream_resume_attempt(a, b):
    # Use native RTC, actual signaling reconnect and one authorized OPFS
    # transaction. No prefix reread or Blob retention on the receiver.
    name = "native-stream-resume.bin"
    offset = 64 * 1024 * 1024
    block = bytes(range(256)) * 4096
    expected = hashlib.sha256()
    with tempfile.TemporaryDirectory(prefix="samewave-native-resume-") as directory:
        fixture = Path(directory) / name
        with fixture.open("wb") as output:
            for i in range(67):
                piece = bytes([i]) + block[1:]
                output.write(piece)
                expected.update(piece)
            tail = b"stream-tail-fixture"
            output.write(tail)
            expected.update(tail)
        size = fixture.stat().st_size
        a.locator("#send-files").set_input_files(str(fixture))
        a.locator("#sent-files").get_by_text(name, exact=True).wait_for(timeout=8000)
        a.evaluate("([name,offset])=>window.__rtcGateSource(name,offset)", [name,offset])
        b.evaluate("window.__rtcPickerFixture()")
        b.evaluate("window.__rtcSeedDestination()")
        row = b.locator("#incoming-requests .file-row").filter(has_text=name)
        row.wait_for(timeout=15000)
        detect = row.get_by_role("button", name="检测流式支持", exact=True)
        if detect.count(): detect.click(timeout=8000)
        row.get_by_role("button", name="接收并保存（测试）", exact=True).click()
        a.wait_for_function("() => window.__rtcSourceHeld()", timeout=60000)
        b.wait_for_function("offset => window.__rtcReceiveEvidence().received===offset",arg=offset,timeout=60000)
        b.evaluate("window.__rtcPinStream()")
        original = b.evaluate("name=>window.__rtcSaved(name)",name)
        assert original["digest"]==hashlib.sha256(b"prior committed contents").hexdigest(),original
        try:
            b.evaluate("window.__rtcCloseSignal()")
            b.wait_for_function("""name => {
              const e=window.__rtcStreamResumeEvidence(name);
              return e.recovering && e.phase==='paused';
            }""",arg=name,timeout=8000)
        finally:
            a.evaluate("window.__rtcReleaseSource()")
        row.locator(".transfer-status.saved").filter(has_text="已保存").wait_for(timeout=100000)
        result = b.evaluate("name=>window.__rtcSaved(name)",name)
        evidence = b.evaluate("name=>window.__rtcStreamResumeEvidence(name)",name)
        assert all(evidence[k] for k in ("sameJob","sameWriter","newSocket","newPeer","newChannel","verified","native","saved")),evidence
        assert evidence["resumedBytes"]==offset and evidence["resumeCount"]==1,evidence
        assert result["bytes"]==size and result["digest"]==expected.hexdigest(),result
        assert 16*1024*1024 <= evidence["senderReportedScanBytes"] < offset,evidence
        assert result["metrics"]["peakPendingBytes"]<=512*1024 and result["chunks"]==0 and result["url"] is None,result
        b.evaluate("window.__rtcRemove()")
        print("STREAM_RESUME_NATIVE",json.dumps({"evidence":evidence,"result":result}),flush=True)
        return "passed"


def stream_end_stall_attempt(a, b):
    # Suppress only the old end marker after actual data transfer. Do not
    # fabricate the idle timer, writer state, source bytes or path approval.
    transport = b.evaluate("window.__rtcEvidence().peers[0]")
    if transport["attempt"] >= 4:
        print("STREAM_STALL_RTC_BLOCKED", "initial verified link exhausted ICE retry budget", flush=True)
        return "blocked"
    name = "native-stream-missing-end.bin"
    offset = 4 * 1024 * 1024
    payload = bytes(range(251)) * 21000 + b"!"
    a.locator("#send-files").set_input_files(
        [{"name":name,"mimeType":"application/octet-stream","buffer":payload}])
    a.locator("#sent-files").get_by_text(name, exact=True).wait_for(timeout=8000)
    a.evaluate("([name,offset])=>window.__rtcGateSource(name,offset)", [name,offset])
    a.evaluate("window.__rtcDropOneStreamEnd()")
    b.evaluate("window.__rtcPickerFixture()")
    b.evaluate("window.__rtcSeedDestination()")
    row = b.locator("#incoming-requests .file-row").filter(has_text=name)
    row.wait_for(timeout=15000)
    detect = row.get_by_role("button", name="检测流式支持", exact=True)
    if detect.count(): detect.click(timeout=8000)
    row.get_by_role("button", name="接收并保存（测试）", exact=True).click()
    a.wait_for_function("() => window.__rtcSourceHeld()",timeout=30000)
    b.wait_for_function("offset=>window.__rtcReceiveEvidence().received===offset",arg=offset,timeout=30000)
    b.evaluate("window.__rtcPinStream()")
    a.evaluate("window.__rtcReleaseSource()")
    a.wait_for_function("() => window.__rtcDroppedStreamEnd===1",timeout=15000)
    b.wait_for_function("size=>window.__rtcReceiveEvidence().received===size",arg=len(payload),timeout=15000)
    original = b.evaluate("name=>window.__rtcSaved(name)",name)
    assert original["digest"]==hashlib.sha256(b"prior committed contents").hexdigest(),original
    try:
        row.locator(".transfer-status.saved, .transfer-status.failed").wait_for(timeout=125000)
        assert row.locator(".transfer-status.saved").count()==1,row.inner_text()
        result = b.evaluate("name=>window.__rtcSaved(name)",name)
        e = b.evaluate("name=>window.__rtcStreamResumeEvidence(name)",name)
        assert all(e[k] for k in ("sameJob","sameWriter","newPeer","newChannel","verified","native","saved")),e
        assert not e["newSocket"] and e["resumedBytes"]==len(payload) and e["resumeCount"]==1,e
        assert e["stallRecoveries"]==1 and e["lastStall"]["kind"]=="awaiting-end",e
        assert e["lastStall"]["pendingBytes"]==0,e
        assert result["bytes"]==len(payload) and result["digest"]==hashlib.sha256(payload).hexdigest(),result
        assert result["metrics"]["peakPendingBytes"]<=512*1024 and result["chunks"]==0 and result["url"] is None,result
        print("STREAM_STALL_NATIVE",json.dumps({"evidence":e,"result":result}),flush=True)
        return "passed"
    except Exception:
        for label,page in (("sender",a),("receiver",b)):
            print("STREAM_STALL_NATIVE_FAILURE",label,json.dumps(page.evaluate("window.__rtcTransferReport()")),flush=True)
        raise
    finally:
        b.evaluate("window.__rtcRemove()")


def requested_large_stream_sizes():
    sizes = [int(x) for x in os.getenv("SAMEWAVE_NATIVE_STREAM_MIB", "100,500,1024").split(",")]
    assert all(size in (100, 500, 1024, 2048, 4096) for size in sizes), sizes
    return sizes


def log_large_stream_storage(page, size_mib, stage):
    try:
        estimate = page.evaluate("() => navigator.storage.estimate()")
        print("LARGE_NATIVE_STREAM_STORAGE", size_mib, stage,
              json.dumps({"quota":estimate.get("quota"),"usage":estimate.get("usage")}), flush=True)
    except Exception:
        print("LARGE_NATIVE_STREAM_STORAGE_UNAVAILABLE", size_mib, stage, flush=True)


def large_stream_attempt(a, b, *, sizes):
    # Real application sender, native verified RTC and transactional OPFS.
    # The OS picker is replaced only by an authorized temporary OPFS handle.
    # Generate and verify large files in bounded chunks; never materialize a
    # whole 1 GiB file in the Playwright or readback process.
    block = bytes(range(256)) * 4096
    with tempfile.TemporaryDirectory(prefix="samewave-stream-native-") as directory:
        for sequence, size_mib in enumerate(sizes):
            size = size_mib * len(block) + 19
            name = f"native-stream-{size_mib}MiB-{sequence+1}.bin"
            fixture = Path(directory) / name
            expected = hashlib.sha256()
            with fixture.open("wb") as source:
                for i in range(size_mib):
                    # Distinguish block offsets and the final partial frame.
                    piece = bytes([(i+sequence) % 251]) + block[1:]
                    source.write(piece)
                    expected.update(piece)
                tail = b"stream-tail-fixture"
                assert len(tail) == 19
                source.write(tail)
                expected.update(tail)
            a.locator("#send-files").set_input_files(str(fixture))
            b.evaluate("window.__rtcPickerFixture()")
            row = b.locator("#incoming-requests .file-row").filter(has_text=name)
            row.wait_for(timeout=15000)
            detect = row.get_by_role("button", name="检测流式支持", exact=True)
            if detect.count():
                detect.click(timeout=15000)
            a.evaluate("name=>window.__rtcWatchStreamSource(name)", name)
            receive = row.get_by_role("button", name="接收并保存（测试）", exact=True)
            receive.wait_for(timeout=15000)
            log_large_stream_storage(b, size_mib, "before")
            started = time.monotonic()
            try:
                receive.click(timeout=15000)
                row.locator(".transfer-status.saved, .transfer-status.failed").wait_for(
                    timeout=240000 * max(1, (size_mib+1023)//1024))
                assert row.locator(".transfer-status.saved").count()==1,row.inner_text()
                elapsed = time.monotonic() - started
                counters = a.evaluate("window.__rtcStreamSourceResult()")
                saved = b.evaluate("name=>window.__rtcSaved(name)", name)
                assert saved["saved"] and saved["bytes"] == size and saved["digest"] == expected.hexdigest(), saved
                assert saved["url"] is None and saved["chunks"] == 0, saved
                assert saved["metrics"]["peakPendingBytes"] <= 512 * 1024, saved
                frames = (size + 16383) // 16384
                metrics = saved["metrics"]
                assert metrics["stagingCapacityBytes"] == 512 * 1024 and metrics["stagingOwnedBytes"] == 0, saved
                assert 0 < metrics["maxWriteBytes"] <= 128 * 1024, saved
                assert 0 < metrics["writeCalls"] <= frames, saved
                assert counters["sameChannel"] and counters["bytes"] == size, counters
                assert 0 < counters["maxRead"] <= 256 * 1024 and counters["reads"] < frames, counters
                assert 0 < counters["credits"] <= (frames + 3) // 4 + int(elapsed * 4) + 2, counters
                print("LARGE_NATIVE_STREAM", json.dumps({
                    "sizeMiB": size_mib, "sourceBytes": size, "elapsedMs": round(elapsed * 1000),
                    "MiBps": round(size / 1048576 / elapsed, 3), "frames": frames,
                    "peakPending": metrics["peakPendingBytes"], "sequence": sequence+1,
                    "writeCalls": metrics["writeCalls"], "maxWriteBytes": metrics["maxWriteBytes"],
                    "stagingOwnedBytes": metrics["stagingOwnedBytes"],
                    "readback": True, **counters,
                }), flush=True)
                log_large_stream_storage(b, size_mib, "after")
            except Exception:
                log_large_stream_storage(b, size_mib, "failure")
                for label, page in (("sender", a), ("receiver", b)):
                    try:
                        print("LARGE_NATIVE_STREAM_FAILURE", size_mib, label,
                              json.dumps(page.evaluate("window.__rtcTransferReport()")), flush=True)
                    except Exception as diagnostic_error:
                        print("LARGE_NATIVE_STREAM_DIAGNOSTICS_UNAVAILABLE", label,
                              type(diagnostic_error).__name__, flush=True)
                raise
            finally:
                b.evaluate("window.__rtcRemove()")
                fixture.unlink()
    return "passed"


def app_attempt(browser, *, midpath=None, receiver_context=None):
    contexts = [browser.new_context(accept_downloads=True),
                receiver_context or browser.new_context(accept_downloads=True)]
    pages = []
    errors = []
    try:
        for context in contexts:
            context.route("**/static/app.js", lambda route: inject_observation(
                route, boundary=midpath in (midpath_boundary_attempt, midpath_bidirectional_attempt)))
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
        stream_resume_attempt(a, b)
        heartbeat_fault_attempt(a, b)
        signal_close_attempt(a, b)
        interrupted_batch_attempt(a, b)
        receive_stall_attempt(a, b)
        unanswered_drain_attempt(a, b)
        ordinary_buffer_benchmark(a, b)
        assert not errors, errors
        print("PASS: actual app signalling, verified native RTC, streamed OPFS commit and normal download", json.dumps(result))
        return "passed"
    finally:
        for context in contexts:
            if context is not receiver_context:
                context.close()


def isolated_large_stream_attempts(playwright, browser, binary):
    # A Playwright new_context() is off-the-record; its OPFS quota can be
    # much smaller or fluctuate with runner resources. Use a fresh, normal,
    # disposable receiver profile per size, not the user's actual profile
    # and not an artificially increased quota. Keep earlier ordinary
    # receive Blobs, previous offers and storage files out of this test.
    repeat = int(os.getenv("SAMEWAVE_LARGE_STREAM_REPEAT", "1"))
    assert 1 <= repeat <= 4, repeat
    for size_mib in requested_large_stream_sizes():
        with tempfile.TemporaryDirectory(prefix="samewave-normal-profile-") as profile:
            receiver_context = playwright.chromium.launch_persistent_context(
                profile, headless=True, accept_downloads=True,
                **({"executable_path":binary} if binary else {}))
            try:
                result = app_attempt(browser,
                    midpath=lambda a,b:large_stream_attempt(a,b,sizes=[size_mib]*repeat),
                    receiver_context=receiver_context)
                print("LARGE_NATIVE_STREAM_RTC_RESULT",size_mib,result,flush=True)
                if os.getenv("SAMEWAVE_REQUIRE_LARGE_STREAM_PASS"):
                    assert result == "passed", "Large-stream acceptance blocked; no verified native transfer"
            finally:
                receiver_context.close()


with sync_playwright() as p:
    binary = os.getenv("CHROMIUM_BINARY")
    browser = p.chromium.launch(headless=True, **({"executable_path": binary} if binary else {}))
    if os.getenv("SAMEWAVE_ORDINARY_SEGMENTED_RESUME_ONLY"):
        result = app_attempt(browser, midpath=signal_close_attempt)
        print("ORDINARY_SEGMENTED_RESUME_RTC_RESULT", result, flush=True)
        browser.close()
        assert result == "passed", "no strictly verified native ordinary resume observed"
        raise SystemExit(0)
    if os.getenv("SAMEWAVE_LARGE_STREAM_ONLY"):
        isolated_large_stream_attempts(p,browser,binary)
        browser.close()
        raise SystemExit(0)
    if os.getenv("SAMEWAVE_STREAM_QUOTA_FALLBACK_ONLY"):
        result=app_attempt(browser, midpath=stream_quota_ordinary_attempt)
        print("STREAM_QUOTA_ORDINARY_RTC_RESULT",result,flush=True)
        browser.close()
        assert result=="passed", "quota fallback native acceptance did not run on a verified channel"
        raise SystemExit(0)
    if os.getenv("SAMEWAVE_STREAM_STALL_ONLY"):
        print("STREAM_STALL_RTC_RESULT", app_attempt(browser, midpath=stream_end_stall_attempt), flush=True)
        browser.close()
        raise SystemExit(0)
    if os.getenv("SAMEWAVE_STREAM_RESUME_ONLY"):
        print("STREAM_RESUME_RTC_RESULT", app_attempt(browser, midpath=stream_resume_attempt), flush=True)
        browser.close()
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
    print("STREAM_STALL_RTC_RESULT", app_attempt(browser, midpath=stream_end_stall_attempt), flush=True)
    print("APP_RTC_RESULT", app_attempt(browser))
    isolated_large_stream_attempts(p,browser,binary)
    browser.close()
