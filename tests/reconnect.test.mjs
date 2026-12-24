import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import { createHash } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { readFileSync } from 'node:fs';
import { isHostCandidateLine, inspectSelectedPath as inspectRealPath } from '../public/route-policy.js';
import { sha256Hex as realSha256Hex, isSha256Hex as realIsSha256Hex, verifySha256 as realVerifySha256, WEBCRYPTO_BLOB_LIMIT, createIncrementalSha256, snapshotSha256Hex } from '../public/checksum.js';

import { createRoomShareLink, parseRoomShareHash, normalizeRoomCode } from '../public/room-code.js';
import * as streamProtocol from '../public/stream-protocol.js';
import { createStreamReceiver, streamStorageErrorCode, STREAM_WRITE_BATCH_BYTES } from '../public/stream-receive.js';

const appSource = readFileSync(new URL('../public/app.js', import.meta.url), 'utf8')
  .split('\n').filter(line => !line.startsWith('import ')).join('\n');

// Exercise the real room controller against DOM/WebSocket stubs, without network access.
function harness({debug = false, realRoutePolicy = false, realChecksum = false, qa = false, compactDom = false, hash = '', rememberedCode = null, storedSession, storedMirrorCode, storageFailures = []} = {}) {
  const debugMessages = [];
  const savedBlobs = [];
  const revokedUrls = [];
  const testConsole = {
    log: (...args) => debugMessages.push(args),
    error: (...args) => console.error(...args),
    warn: (...args) => console.warn(...args),
  };
  const elements = new Map();
  const newElement = id => ({
        hidden: id === 'room-screen' || id === 'diagnostics-panel',
        textContent: '', value: '', className: '', dataset: {}, style: {}, handlers: {},
        classList: { add() {}, remove() {}, contains() { return false; } },
        append() {}, replaceChildren() {},
        addEventListener(type, callback) { (this.handlers[type] ??= []).push(callback); },
        emit(type, event = {}) { for (const handler of this.handlers[type] ?? []) handler(event); },
        setAttribute() {}, removeAttribute() {}, focus() {}, blur() {}, select() {},
  });
  const element = id => {
    if (compactDom && typeof id === 'symbol') return newElement(id);
    if (!elements.has(id)) elements.set(id, newElement(id));
    return elements.get(id);
  };
  const timers = new Map();
  const intervals = new Map();
  let nextIntervalId = 0;
  let nextTimer = 0;
  const storage = new Map();
  if (rememberedCode) storage.set('lan-room-session', JSON.stringify({code:rememberedCode,id:'old-id',token:'old-token'}));
  if (storedSession !== undefined) storage.set('lan-room-session', storedSession);
  if (storedMirrorCode !== undefined) storage.set('lan-room-mirror-code', storedMirrorCode);
  const checkStorage = (operation, key) => {
    if (key === 'lan-room-session' && storageFailures.includes(operation))
      throw Error('session storage denied');
  };
  const sessionStorage = {
    getItem: key => { checkStorage('get', key); return storage.get(key) ?? null; },
    setItem: (key, value) => { checkStorage('set', key); storage.set(key, value); },
    removeItem: key => { checkStorage('remove', key); storage.delete(key); },
  };
  class FakeWebSocket {
    static CONNECTING = 0;
    static OPEN = 1;
    static CLOSING = 2;
    static CLOSED = 3;
    static sockets = [];
    constructor() {
      this.readyState = 0;
      this.listeners = new Map();
      this.sent = [];
      FakeWebSocket.sockets.push(this);
    }
    addEventListener(type, listener) {
      const list = this.listeners.get(type) ?? [];
      list.push(listener);
      this.listeners.set(type, list);
    }
    emit(type, event = {}) {
      for (const listener of this.listeners.get(type) ?? []) listener(event);
    }
    open() { this.readyState = 1; this.emit('open'); }
    send(data) { this.sent.push(JSON.parse(data)); }
    close() { this.readyState = 3; this.emit('close'); }
  }
  class FakeRTCPeerConnection {
    static instances = [];
    constructor() {
      this.connectionState = 'new';
      this.iceConnectionState = 'new';
      this.iceGatheringState = 'new';
      this.signalingState = 'stable';
      this.localDescription = null;
      this.remoteDescription = null;
      this.candidates = [];
      FakeRTCPeerConnection.instances.push(this);
    }
    createDataChannel() { return {readyState:'connecting',bufferedAmount:0,send(){}}; }
    async createOffer() { return {type:'offer', sdp:'offer-sdp'}; }
    async createAnswer() { return {type:'answer', sdp:'answer-sdp'}; }
    async setLocalDescription(value) {
      this.localDescription = value;
      this.signalingState = value.type === 'offer' ? 'have-local-offer' : 'stable';
    }
    async setRemoteDescription(value) {
      this.remoteDescription = value;
      this.signalingState = 'stable';
    }
    async addIceCandidate(candidate) { this.candidates.push(candidate); }
    close() { this.connectionState = 'closed'; this.signalingState='closed'; }
  }
  const context = vm.createContext({
    window: { localStorage: sessionStorage,
      addEventListener(type, callback) { (this.handlers ??= {})[type] = callback; },
    },
    document: {
      addEventListener(type, callback) { (this.handlers ??= {})[type] = callback; },
      getElementById: element,
      createElement: tag => element(Symbol(tag)),
      createElementNS(namespace, tag) { const node = this.createElement(tag); node.namespaceURI = namespace; return node; },
      createTextNode: value => ({textContent: value}),
    },
    sessionStorage,
    location: {
      protocol: 'https:', host: 'test.example', origin:'https://test.example', pathname:'/', hash,
      search: debug ? '?debug=1' : qa ? '?qa=1' : '',
      href: debug ? 'https://test.example/?debug=1'
        : qa ? 'https://test.example/?qa=1' : 'https://test.example/',
    },
    history: {state:null,replaceState(_state,_title,_url) { context.location.hash=''; }},
    WebSocket: FakeWebSocket,
    RTCPeerConnection: FakeRTCPeerConnection,
    isHostCandidateLine,
    inspectSelectedPath: realRoutePolicy ? inspectRealPath : async () => ({
      allowed: true, code: 'masked-host-p2p',
      reason: '已建立 host P2P 连接', localAddressKind: 'hidden',
      remoteAddressKind: 'private-ipv4',
      localCandidateType: 'host', remoteCandidateType: 'host',
    }),
    setTimeout: (cb, ms) => { const id = ++nextTimer; timers.set(id, {cb, ms}); return id; },
    clearTimeout: id => timers.delete(id),
    setInterval: (cb, ms) => { const id=++nextIntervalId; intervals.set(id,{cb,ms}); return id; },
    clearInterval: id => intervals.delete(id),
    queueMicrotask,
    fetch: async () => { throw Error('no test network'); },
    navigator: {userAgent: 'TestBrowser'}, crypto: {randomUUID: () => 'test-uuid'},
    Blob, ArrayBuffer, Map, Set, Date, Promise, console: testConsole,
    URL: {createObjectURL: blob => { savedBlobs.push(blob); return 'blob:test-file'; }, revokeObjectURL(url) { revokedUrls.push(url); }},
    WEBCRYPTO_BLOB_LIMIT, createIncrementalSha256, snapshotSha256Hex, performance, ...streamProtocol, createStreamReceiver, streamStorageErrorCode,
    sha256Hex: realChecksum ? realSha256Hex : async () => 'a'.repeat(64),
    isSha256Hex: realChecksum ? realIsSha256Hex : value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value),
    verifySha256: realChecksum ? realVerifySha256 : async (blob, hash) => blob.size === 5 && hash === 'a'.repeat(64),
    DEVICE_NAME_KEY: 'device-key',
    getOrCreateDeviceName: () => 'Amber Fox',
    generateDeviceName: () => 'Amber Fox',
    deviceAvatar: () => 'radial-gradient(circle, #fff, #aaa)',
    normalizeRoomCode, createRoomShareLink, parseRoomShareHash,
    generateRandomRoomCode: () => '5832',
  });
  vm.runInContext(appSource, context, {filename:'app.js'});
  const run = expression => vm.runInContext(expression, context);
  return {state: run('state'), run, timers, intervals, elements, FakeWebSocket, FakeRTCPeerConnection, debugMessages, savedBlobs, revokedUrls,
    // Keep controller timing assertions independent of presentation-only timers.
    get transportTimers() { return new Map([...timers].filter(([id]) =>
      id !== run('toastTimer') && id !== run('receiveProgressRenderTimer'))); },
  };
}
const join = async (t, socket, generation='gen-1') => {
  socket.open();
  await t.run('handleServer({type:"welcome",code:"5832",id:"local-id",token:"local-token",generation:"' + generation + '",name:"Amber Fox",peers:[]})');
};
const fireNextTimer = t => {
  const [id, timer] = t.transportTimers.entries().next().value;
  t.timers.delete(id);
  timer.cb();
};

// Recovery now also owns per-job deadlines; explicitly fire the socket retry.
const fireReconnectTimer = t => {
  const id=t.run('reconnectTimer'), timer=t.timers.get(id);
  assert.ok(timer,'expected scheduled signal reconnect');
  t.timers.delete(id);
  timer.cb();
};

// Link two VM peers through an ordered fake DataChannel. No network, but the
// actual application controller and WebCrypto checksum code run unmodified.
async function linkedFilePeers({tamperBinary = () => false, realRoutePolicy = false,
  captureBinary = true, compactDom = false, observeFrame = () => {}, senderQa = false, receiverQa = false} = {}) {
  const sender=harness({realChecksum:true,realRoutePolicy,compactDom,qa:senderQa});
  const receiver=harness({realChecksum:true,realRoutePolicy,compactDom,qa:receiverQa});
  for (const t of [sender,receiver]) {
    t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
    await join(t,t.FakeWebSocket.sockets[0]);
  }
  await sender.run('createPeer("receiver","Phone",true,"receiver-generation",3)');
  await receiver.run('createPeer("sender","Desktop",false,"sender-generation",3)');
  const a=sender.state.peers.get('receiver');
  const b=receiver.state.peers.get('sender');
  const receiverChannel={label:'room-files',ordered:true,readyState:'open',bufferedAmount:0,send(){}};
  b.pc.ondatachannel({channel:receiverChannel});
  a.channel.readyState='open';
  a.channel.bufferedAmount=0;
  a.ready=true; b.ready=true;
  a.remoteReady=true; b.remoteReady=true;
  a.verified=true; b.verified=true;
  a.pc.connectionState='connected'; b.pc.connectionState='connected';
  a.pc.iceConnectionState='connected'; b.pc.iceConnectionState='connected';
  const senderMessages=[],receiverMessages=[];
  a.channel.send=data=>{
    if (captureBinary || typeof data === 'string') senderMessages.push(data);
    observeFrame(data);
    const transferred=tamperBinary(data) ? new Uint8Array(data.byteLength).fill(88).buffer : data;
    setImmediate(()=>receiverChannel.onmessage({data:transferred}));
  };
  receiverChannel.send=data=>{
    receiverMessages.push(data);
    setImmediate(()=>a.channel.onmessage({data}));
  };
  return {sender,receiver,a,b,senderMessages,receiverMessages};
}
async function flushUntil(predicate, maxMs=2000) {
  const deadline=Date.now()+maxMs;
  while(Date.now()<deadline){
    if(predicate())return;
    await new Promise(resolve=>setTimeout(resolve,5));
  }
  assert.fail('file-transfer condition was not reached within the test deadline');
}

test('malformed P2P controls and ambiguous catalogs are ignored without breaking a valid receive', async () => {
  const t=await linkedFilePeers();
  const source=new Blob(['hello']);
  const file={id:'f1',name:'valid.txt',size:source.size};
  const catalog=files=>({kind:'file-list',offerId:'offer-validated',files});
  for(const value of [null,42,'ready',[],{},catalog([null]),catalog([file,null]),
    catalog([{...file,size:-1}]),catalog([file,{...file,name:'other.txt'}])]){
    await t.receiver.run('receiveChannel(state.peers.get("sender"),'+JSON.stringify(JSON.stringify(value))+')');
    assert.equal(t.receiver.state.offers.size,0,'malformed catalog must be rejected atomically');
    assert.equal(t.receiver.state.jobs.length,0);
    assert.equal(t.b.ready,true,'invalid control must not revoke a valid channel');
  }
  t.sender.state.outbound.set('offer-validated',new Map([['f1',source]]));
  t.sender.state.ownOffers.push({offerId:'offer-validated',files:[file]});
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>t.receiver.state.offers.has('sender:offer-validated'));
  t.receiver.run('acceptFile(state.offers.get("sender:offer-validated"),state.offers.get("sender:offer-validated").files[0])');
  await flushUntil(()=>t.receiver.state.jobs[0]?.status==='校验通过，点击保存');
  assert.equal(t.receiver.state.jobs[0].received,source.size);
  assert.equal(await t.receiver.state.jobs[0].blob.text(),'hello');
});

test('shared catalog missed before reciprocal P2P ready is replayed after receiver verification', async () => {
  const t=await linkedFilePeers();
  const source=new Blob(['catalog should arrive after security verification']);
  t.sender.state.outbound.set('offer-early',new Map([['f1',source]]));
  t.sender.state.ownOffers.push({offerId:'offer-early',files:[
    {id:'f1',name:'test.txt',size:source.size}
  ]});
  // The uploader considers this link P2P-ready before the receiving browser
  // has finished validating its own route, which can happen in real devices.
  t.b.ready=false;
  t.b.verified=false;
  t.b.remoteReady=false;
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>t.senderMessages.some(x=>typeof x==='string' &&
    JSON.parse(x).kind==='file-list'));
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(t.receiver.state.offers.size,0,'unverified receiver must not expose the catalog');
  assert.ok(t.a.syncedOffers.has('offer-early'),'sender already considers catalog delivered');
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogsIgnoredBeforeReady'),1);
  assert.equal(t.sender.run('diagnosticsSnapshot().localSharedFiles'),1);
  assert.equal(t.receiver.run('diagnosticsSnapshot().visibleRemoteFiles'),0);

  await t.receiver.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"ready",hostHostVerified:true}))');
  await flushUntil(()=>t.b.ready===true);
  await flushUntil(()=>t.receiver.state.offers.has('sender:offer-early'));
  assert.equal(t.receiver.state.offers.get('sender:offer-early').files[0].name,'test.txt');
  assert.equal(t.receiver.state.offers.size,1,'replay must not create duplicate offers');
  assert.equal(t.receiver.run('diagnosticsSnapshot().visibleRemoteFiles'),1);
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogRequestsSent'),1);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.catalogRequestsReceived'),1);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.catalogsSent'),2);
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogsReceived'),2);
  await t.sender.run('receiveChannel(state.peers.get("receiver"),JSON.stringify({kind:"file-list-request"}))');
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.catalogsSent'),2,
    'repeated catalog requests do not amplify file metadata transfers');
  assert.ok(!JSON.stringify(t.receiver.run('diagnosticsSnapshot()')).includes('test.txt'),
    'ordinary catalog diagnostics never reveal the filename');
});

test('MULTI-03: dropped B catalog after transient A disconnect is recovered on a verified live path', async () => {
  const t=await linkedFilePeers();
  // Before the network transition, the receiver already spent its one-time
  // catalog request and the sender has already served it once.
  t.receiver.run('requestSharedOffers(state.peers.get("sender"))');
  await flushUntil(()=>t.a.catalogReplayDone === true && t.b.catalogRequested === true);
  // linkedFilePeers starts with a manually established, mutually verified link.
  // Record the original ready handshake state that the physical snapshot shows.
  t.b.localReadySent=true;
  t.b.readyAt=Date.now();
  const originalPeers=t.receiver.FakeRTCPeerConnection.instances.length;
  const originalOffers=t.receiver.FakeWebSocket.sockets[0].sent.filter(m=>m.signal?.type==='offer').length;
  t.b.pc.connectionState='disconnected';
  t.b.pc.onconnectionstatechange();
  assert.equal(t.b.ready,false);
  assert.equal(t.b.verified,true);
  assert.equal(t.b.remoteReady,true);

  const source=new Blob(['B uploaded after a temporary channel outage']);
  t.sender.state.outbound.set('offer-b-new',new Map([['b-file',source]]));
  t.sender.state.ownOffers.push({offerId:'offer-b-new',files:[
    {id:'b-file',name:'B_reply_1MiB.bin',size:source.size}
  ]});
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogsIgnoredBeforeReady')===1);
  assert.equal(t.receiver.run('diagnosticsSnapshot().visibleRemoteFiles'),0);
  assert.equal(t.a.syncedOffers.has('offer-b-new'),true,'sender believes late catalog was sent');

  t.b.pc.connectionState='connected';
  t.b.pc.onconnectionstatechange();
  await flushUntil(()=>t.b.ready && t.receiver.state.offers.has('sender:offer-b-new'));
  assert.equal(t.b.reason,'文件直连就绪');
  assert.equal(t.receiver.state.offers.size,1,'deduplicate catalogs after recovery');
  assert.equal(t.receiver.run('diagnosticsSnapshot().visibleRemoteFiles'),1);
  assert.equal(t.a.catalogReplayDone,true,'initial replay has already been used');
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogRefreshRequestsSent'),1);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.catalogRefreshRequestsReceived'),1);
  assert.equal(t.receiver.FakeRTCPeerConnection.instances.length,originalPeers,'do not renegotiate ICE');
  assert.equal(t.receiver.FakeWebSocket.sockets[0].sent.filter(m=>m.signal?.type==='offer').length,
    originalOffers,'no new SDP offers');

  const sentBefore=t.sender.run('diagnosticsSnapshot().peers[0].transfer.catalogsSent');
  await t.sender.run('receiveChannel(state.peers.get("receiver"),JSON.stringify({kind:"file-list-request",refreshSeq:1}))');
  await t.sender.run('receiveChannel(state.peers.get("receiver"),JSON.stringify({kind:"file-list-request"}))');
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.catalogsSent'),sentBefore,
    'duplicate refresh and legacy requests cannot amplify file catalogs');
  const offer=t.receiver.state.offers.get('sender:offer-b-new');
  t.receiver.run('acceptFile(state.offers.get("sender:offer-b-new"),state.offers.get("sender:offer-b-new").files[0])');
  await flushUntil(()=>t.receiver.state.jobs[0]?.status==='校验通过，点击保存');
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(source));
});


for (const arrival of ['before','late-catalog-first','late-timer-first','send-unavailable']) {
test('recovery diagnostics: asymmetric RTC and matching catalog '+arrival,async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  t.a.pc.getStats=async()=>goodPathStats();
  t.b.pc.getStats=async()=>goodPathStats();
  t.b.localReadySent=true;
  t.a.localReadySent=true;
  t.a.readyAt=Date.now();
  const original=new Blob(['original matching file']);
  const other=new Blob(['same display metadata!']);
  assert.equal(other.size,original.size);
  for(const [offerId,contents] of [['PRIVATE_OFFER',original],['PRIVATE_DECOY',other]]){
    t.sender.state.outbound.set(offerId,new Map([['PRIVATE_FILE_ID',contents]]));
    t.sender.state.ownOffers.push({offerId,files:[{id:'PRIVATE_FILE_ID',name:'PRIVATE_FILE.txt',size:contents.size}]});
  }
  // Seed the old zero-byte receive just before full signal recovery clears its
  // old peer; the linked controller peers model the replacement path.
  const wall=1700000000000;
  t.receiver.run('window.now='+wall+';window.elapsed=0;performance={now:()=>635000000+window.elapsed};'+
    'Date=class extends Date{static now(){return window.now;}}');
  const tick=ms=>t.receiver.run('window.elapsed='+ms+';window.now='+String(wall+ms));
  const recovery=()=>t.receiver.run('diagnosticsSnapshot().receive.recent[0].recovery');
  const job={peerId:'sender',offerId:'PRIVATE_OFFER',fileId:'PRIVATE_FILE_ID',name:'PRIVATE_FILE.txt',
    size:original.size,received:0,chunks:[],status:'等待发送端',url:null,cancelled:false};
  t.receiver.state.jobs.push(job);
  t.receiver.state.active=job;
  t.receiver.run('suspendReceivesForSignalRecovery()');
  assert.equal(job.peerRecoveryUntil,wall+90000);
  assert.equal(job.peerRecoveryCount,1);

  // Delay real file-list packets produced by the sender controller. The
  // send/receive logic, route policy and digest are not replaced.
  const transmit=t.a.channel.send;
  const catalogs=new Map();
  t.a.channel.send=data=>{
    const msg=typeof data==='string' ? JSON.parse(data) : null;
    if(msg?.kind==='file-list') catalogs.set(msg.offerId,data);
    else transmit(data);
  };
  // Some authentic controls arrive before the receiver has local approval.
  t.b.ready=false;
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  const ds=(side)=>side.run('diagnosticsSnapshot().peers[0].transfer');
  tick(450);
  transmit(catalogs.get('PRIVATE_OFFER'));
  await flushUntil(()=>ds(t.receiver).catalogsIgnoredBeforeReady===1);
  assert.equal(recovery().matchingCatalogMs,null);
  assert.equal(recovery().lastBlocked.reason,'peer-unready');
  assert.equal(recovery().lastBlocked.elapsedMs,400);
  catalogs.clear();

  t.a.pc.connectionState='disconnected'; t.a.pc.iceConnectionState='disconnected';
  t.a.pc.onconnectionstatechange();
  assert.equal(t.a.verified,true,'historical verification can remain true');
  assert.equal(t.a.ready,false);
  tick(1250);
  await t.receiver.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"ready",hostHostVerified:true}))');
  assert.equal(t.b.ready,true,'the receiver did not observe the same RTC event');
  assert.equal(recovery().readyMs,1200);
  assert.equal(recovery().matchingCatalogMs,null);
  await flushUntil(()=>ds(t.sender).ignoredBeforeReady===1);
  assert.equal(catalogs.size,0,'sender must not serve the request while unready');
  assert.equal(ds(t.receiver).requestsSent,0);

  t.a.pc.connectionState='connected'; t.a.pc.iceConnectionState='connected';
  t.a.pc.onconnectionstatechange();
  await flushUntil(()=>t.a.ready && catalogs.size===2);
  tick(2450);
  // An early duplicate with the same name, file id and size, but a different
  // offer id, can make catalogsReceived=2 and still must not restore intent.
  transmit(catalogs.get('PRIVATE_DECOY'));
  transmit(catalogs.get('PRIVATE_DECOY'));
  await flushUntil(()=>ds(t.receiver).catalogsReceived===3);
  assert.equal(t.receiver.state.offers.size,1);
  assert.equal(ds(t.receiver).requestsSent,0);
  assert.equal(job.recovering,true);
  assert.equal(recovery().matchingCatalogMs,null);
  assert.equal(recovery().lastBlocked.reason,'different-offer');

  // Exercise either ordering of expiry vs late catalog, and one real
  // failed enqueue. A counted catalog is not evidence of a request.
  const late=arrival.startsWith('late-');
  if(arrival==='late-timer-first'){
    tick(90000);
    const key=job.handoffRetryTimer;
    const timer=t.receiver.timers.get(key);
    t.receiver.timers.delete(key);
    timer.cb();
    assert.equal(recovery().terminal.reason,'recovery-timeout');
    assert.equal(recovery().matchingCatalogMs,null);
  }
  tick(late ? 90101 : 89999);
  if(arrival==='send-unavailable') t.b.channel.readyState='closed';
  transmit(catalogs.get('PRIVATE_OFFER'));
  transmit(catalogs.get('PRIVATE_OFFER'));
  await flushUntil(()=>ds(t.receiver).catalogsReceived===5);
  if(arrival==='before'){
    await flushUntil(()=>Boolean(job.url));
    assert.equal(ds(t.receiver).requestsSent,1);
    assert.equal(ds(t.sender).requestsReceived,1);
    assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
    assert.equal(job.resumeCount||0,0,'zero-byte restart, not prefix resume');
    assert.equal(recovery().requestEnqueuedMs,89900);
    assert.equal(recovery().terminal.reason,'verified');
  }else{
    assert.equal(job.status,late ? '失败：连接恢复超时，请手动重试' : '失败：文件请求发送失败');
    assert.equal(recovery().requestEnqueuedMs,null);
    assert.equal(recovery().terminal.reason,late ? 'recovery-timeout' : 'request-failed');
    assert.equal(ds(t.receiver).requestsSent,0);
    assert.equal(ds(t.sender).requestsReceived,0);
    assert.equal(t.receiver.savedBlobs.length,0);
  }
  assert.equal(t.receiver.state.jobs.length,1,'duplicate authentic catalogs never queue a second job');
  assert.equal(job.handoffRetryTimer,null);
  assert.equal(recovery().matchingCatalogMs,late ? 90100 : 89900);
  assert.equal(recovery().terminal.elapsedMs,arrival==='late-timer-first' ? 90000 : late ? 90100 : 89900);
  if(arrival==='late-catalog-first') assert.equal(recovery().lastBlocked.reason,'deadline-passed');
  const exported=JSON.parse(JSON.stringify(recovery()));
  assert.deepEqual(Object.keys(exported),['readyMs','matchingCatalogMs','requestEnqueuedMs','lastBlocked','terminal']);
  const dump=JSON.stringify(exported);
  for(const secret of ['PRIVATE_','5832','local-token','local-id','sender-generation',
    '192.168.15.4','170000000','635000000','started','prefixSha256']) assert.ok(!dump.includes(secret));
  console.log('RTC_RECOVERY_EVIDENCE '+JSON.stringify({arrival,...exported}));
});
}

test('MULTI-03: a P2P link returning to connected cannot restore file transport over an unsafe selected path', async () => {
  const t=await linkedFilePeers();
  t.receiver.run('requestSharedOffers(state.peers.get("sender"))');
  await flushUntil(()=>t.a.catalogReplayDone===true);
  t.b.localReadySent=true;
  t.b.readyAt=Date.now();
  const requestsBefore=t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogRequestsSent');
  t.b.pc.connectionState='disconnected';
  t.b.pc.onconnectionstatechange();
  assert.equal(t.b.ready,false);
  t.receiver.run('inspectSelectedPath = async () => ({allowed:false,code:"relay",reason:"Unsafe selected relay path"})');
  t.b.pc.connectionState='connected';
  t.b.pc.onconnectionstatechange();
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(t.b.ready,false,'a stale previous approval must never restore transfer');
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogRequestsSent'),requestsBefore,
    'no refresh over a denied selected route');
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogRefreshRequestsSent'),0);
  assert.notEqual(t.b.reason,'文件直连就绪');
  // A late duplicate ready is NOT a new local selected-path approval.
  await t.receiver.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"ready",hostHostVerified:true}))');
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(t.b.ready,false,'duplicate peer ready must not bypass unsafe recovery checks');
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogRefreshRequestsSent'),0);
});

test('receive queue transfers multiple batches serially with real SHA-256, including an empty file', async () => {
  const t=await linkedFilePeers();
  const big=new Blob([new Uint8Array(40001).fill(91)]);
  const empty=new Blob([]);
  const last=new Blob(['third file']);
  t.sender.state.outbound.set('offer-a',new Map([['f1',big],['f2',empty]]));
  t.sender.state.outbound.set('offer-b',new Map([['f3',last]]));
  const first={peerId:'sender',offerId:'offer-a',files:[
    {id:'f1',name:'large.bin',size:big.size,status:'pending'},
    {id:'f2',name:'empty.txt',size:0,status:'pending'}]};
  const second={peerId:'sender',offerId:'offer-b',files:[
    {id:'f3',name:'third.txt',size:last.size,status:'pending'}]};
  t.receiver.state.offers.set('sender:offer-a',first);
  t.receiver.state.offers.set('sender:offer-b',second);
  t.receiver.run('acceptFile(state.offers.get("sender:offer-a"), state.offers.get("sender:offer-a").files[0])');
  t.receiver.run('acceptFile(state.offers.get("sender:offer-a"), state.offers.get("sender:offer-a").files[1])');
  t.receiver.run('acceptFile(state.offers.get("sender:offer-b"), state.offers.get("sender:offer-b").files[0])');
  assert.equal(t.receiver.state.jobs.length,3);
  assert.equal(t.receiver.state.queue.length,2);
  await flushUntil(()=>t.receiver.state.jobs.every(x=>x.status==='校验通过，点击保存'));
  assert.equal(t.receiver.state.active,null);
  assert.equal(t.receiver.state.queue.length,0);
  assert.equal(t.receiver.savedBlobs.length,3);
  for(const [i,source] of [big,empty,last].entries())
    assert.equal(await realSha256Hex(t.receiver.savedBlobs[i]),await realSha256Hex(source));
  const sent=t.receiverMessages.filter(x=>typeof x==='string').map(x=>JSON.parse(x));
  assert.deepEqual(sent.map(x=>x.fileId),['f1','f2','f3']);
  const starts=t.senderMessages.filter(x=>typeof x==='string' && JSON.parse(x).kind==='file-start').map(x=>JSON.parse(x));
  assert.deepEqual(starts.map(x=>x.fileId),['f1','f2','f3']);
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.startsReceived'),3);
});

// Opt in and run only this test in a fresh process for each measurement.
// Linux maxRSS covers the receiving controller through Blob construction.
// Keep the independent readback outside the measurement.
if (process.env.SAMEWAVE_RECEIVE_MIB) {
  test('ordinary receive memory probe',async()=>{
    const sizeMiB=Number(process.env.SAMEWAVE_RECEIVE_MIB);
    assert.ok([100,500,1024].includes(sizeMiB));
    const t=harness({realChecksum:true,compactDom:true});
    const size=sizeMiB*1024*1024;
    const digest=createHash('sha256');
    const fixture=new Uint8Array(16384);
    for(let i=0;i<size/16384;i++)digest.update(fixture.fill(i%251));
    const hex=digest.digest('hex');
    t.run(`state.code='5832';window.p={id:'sender',ready:true,verified:true};
      state.active={peerId:'sender',offerId:'offer',fileId:'f',name:'large.bin',size:${size},received:0,
        status:'传输中',chunks:[],resumeEligible:true,receiveHash:createIncrementalSha256()};
      state.jobs=[state.active];
      for(let i=0;i<${size/16384};i++){
        const data=new ArrayBuffer(16384);
        new Uint8Array(data).fill(i%251);
        handleBinary(window.p,data);
      }`);
    const job=t.state.active;
    assert.equal(job.received,size);
    assert.ok(t.run('canRetainReceivePrefix(state.active)'));
    const raw=job.chunks.filter(c=>c instanceof ArrayBuffer).length;
    const parts=job.chunks.length;
    await t.run(`receiveChannel(window.p,JSON.stringify({kind:'file-end',offerId:'offer',fileId:'f',sha256:'${hex}'}))`);
    const peakMiB=process.resourceUsage().maxRSS/1024;
    assert.equal(t.savedBlobs[0].size,size);
    assert.equal(job.chunks.length,0);
    const actual=createHash('sha256');
    for await(const bytes of t.savedBlobs[0].stream())actual.update(bytes);
    assert.equal(actual.digest('hex'),hex);
    console.log('ORDINARY_RECEIVE_MEMORY '+JSON.stringify({sizeMiB,raw,parts,peakMiB,readback:true}));
  });
}

// Real application chunking and WebCrypto over ordered fake DataChannels.
// Do not retain every binary frame or every discarded DOM stub in the harness.
// Report sampled process metrics only; they include both simulated endpoints
// and Node/test overhead, not browser/device RAM or actual LAN performance.
for (const sizeMiB of [33, 64, 100]) {
  test(`large-file baseline: ${sizeMiB} MiB transfers and verifies independent SHA-256`, async () => {
    const MiB=1024*1024;
    const baseline=process.memoryUsage();
    const peak={rss:baseline.rss,arrayBuffers:baseline.arrayBuffers,heapUsed:baseline.heapUsed};
    const sample=()=>{
      const mem=process.memoryUsage();
      for(const key of Object.keys(peak)) peak[key]=Math.max(peak[key],mem[key]);
    };
    let wireBytes=0, frames=0, maxFrame=0, firstByteAt=null, lastByteAt=null;
    const t=await linkedFilePeers({captureBinary:false,compactDom:true,observeFrame(data){
      if(!(data instanceof ArrayBuffer)) return;
      const now=performance.now();
      firstByteAt??=now; lastByteAt=now;
      wireBytes+=data.byteLength; frames+=1; maxFrame=Math.max(maxFrame,data.byteLength);
      if(frames%128===0)sample();
    }});
    const fixture=new Uint8Array(MiB);
    for(let i=0;i<fixture.length;i++) fixture[i]=(i*31+Math.floor(i/251))%256;
    const expected=createHash('sha256');
    for(let i=0;i<sizeMiB;i++) expected.update(fixture);
    const expectedHex=expected.digest('hex');
    const source=new Blob(Array(sizeMiB).fill(fixture),{type:'application/octet-stream'});
    sample();
    await t.sender.run(`shareFiles([{name:'large.bin',size:${source.size},type:'application/octet-stream'}])`);
    assert.equal(t.sender.state.ownOffers.length,1,'32 MiB must not be a hard sharing limit');
    const offer=t.sender.state.ownOffers[0];
    assert.equal(offer.files[0].size,source.size);
    let sourceReads=0, sourceReadBytes=0, maxSourceRead=0;
    const singlePassSource={size:source.size,
      slice(start,end){sourceReads++; const part=source.slice(start,end);sourceReadBytes+=part.size;
        maxSourceRead=Math.max(maxSourceRead,part.size);return part;},
      arrayBuffer(){throw Error('large source must not be reread');}};
    t.sender.state.outbound.get(offer.offerId).set(offer.files[0].id,singlePassSource);
    await flushUntil(()=>t.receiver.state.offers.has('sender:'+offer.offerId));
    const received=t.receiver.state.offers.get('sender:'+offer.offerId);
    assert.equal(received.files[0].size,source.size);
    // Time actual incremental updates/finish, not the overlapping transfer.
    t.sender.run(`{const create=createIncrementalSha256;window.digestMs=0;
      createIncrementalSha256=()=>{const hash=create();return {
        update(bytes){const start=performance.now();try{return hash.update(bytes);}
          finally{window.digestMs+=performance.now()-start;}},
        hex(){const start=performance.now();try{return hash.hex();}
          finally{window.digestMs+=performance.now()-start;}}
      };};
      sha256Hex=async()=>{throw Error('large sender must not make a second checksum pass');};}`);
    t.receiver.run(`{const create=createIncrementalSha256;window.verifyMs=0;window.hashedBytes=0;
      createIncrementalSha256=()=>{const hash=create();return {
        update(bytes){const start=performance.now();window.hashedBytes+=bytes.byteLength;
          try{return hash.update(bytes);}finally{window.verifyMs+=performance.now()-start;}},
        hex(){const start=performance.now();try{return hash.hex();}
          finally{window.verifyMs+=performance.now()-start;}}
      };};
      verifySha256=async()=>{throw Error('large receiver must not make a second checksum pass');};}`);
    const sampling=setInterval(sample,10);
    const started=performance.now();
    try {
      t.receiver.run('acceptFile(state.offers.values().next().value, state.offers.values().next().value.files[0])');
      await flushUntil(()=>t.receiver.state.jobs[0]?.status==='校验通过，点击保存',60000);
      const elapsed=performance.now()-started;
      sample();
      assert.equal(wireBytes,source.size,'exact number of file bytes');
      assert.equal(maxFrame,16*1024,'production chunk limit');
      assert.equal(frames,Math.ceil(source.size/(16*1024)));
      assert.equal(sourceReads,Math.ceil(source.size/(256*1024)),'one bounded source read per path-check interval');
      assert.equal(maxSourceRead,256*1024,'do not read beyond one path-check interval');
      assert.equal(sourceReadBytes,source.size,'source bytes are read exactly once');
      assert.equal(t.receiver.savedBlobs.length,1);
      assert.equal(t.receiver.savedBlobs[0].size,source.size);
      assert.equal(t.receiver.state.jobs[0].chunks.length,0,'completed job retains no original chunk array');
      assert.equal(t.receiver.state.jobs[0].receiveHash,null,'completed job releases incremental state');
      assert.equal(t.receiver.run('window.hashedBytes'),source.size,'hash each accepted byte once');
      const end=t.senderMessages.filter(x=>typeof x==='string').map(x=>JSON.parse(x)).find(x=>x.kind==='file-end');
      assert.equal(end?.sha256,expectedHex,'independent expected digest must match sender');
      const actual=createHash('sha256');
      for await (const chunk of t.receiver.savedBlobs[0].stream()) actual.update(chunk);
      assert.equal(actual.digest('hex'),expectedHex,'independently hash the actual received Blob');
      // The independent verification is outside the measured transfer phase.
      const roundMiB=bytes=>Math.round(bytes/MiB*10)/10;
      console.log('LARGE_FILE_BASELINE '+JSON.stringify({
        sizeMiB,bytes:wireBytes,frames,maxFrameBytes:maxFrame,
        requestToVerifiedMs:Math.round(elapsed),
        firstToLastFrameMs:Math.round(lastByteAt-firstByteAt),
        senderHashMode:'incremental-during-send',sourceReads,sourceReadBytes,maxSourceReadBytes:maxSourceRead,
        senderDigestMs:Math.round(t.sender.run('window.digestMs')),
        lastFrameToVerifiedMs:Math.round(started+elapsed-lastByteAt),
        receiverHashMode:'incremental-during-receive',receiverHashedBytes:t.receiver.run('window.hashedBytes'),
        receiverVerifyMs:Math.round(t.receiver.run('window.verifyMs')),
        sampledProcessRssBaselineMiB:roundMiB(baseline.rss),
        sampledProcessRssPeakMiB:roundMiB(peak.rss),
        sampledArrayBuffersBaselineMiB:roundMiB(baseline.arrayBuffers),
        sampledArrayBuffersPeakMiB:roundMiB(peak.arrayBuffers),
        sha256:expectedHex,scope:'Node ordered fake DataChannel; not LAN or browser RAM'
      }));
      t.receiver.run('releaseDownloadCache(state.jobs[0])');
      assert.equal(t.receiver.state.jobs.length,0);
      assert.equal(received.files[0].status,'pending');
      assert.deepEqual(t.receiver.revokedUrls,['blob:test-file']);
      // The URL stub intentionally holds Blobs for assertions; drop that
      // reference before the next test, just as a revoked real URL would.
      t.receiver.savedBlobs.length=0;
      t.sender.run('leaveRoomLocally()');
      t.receiver.run('leaveRoomLocally()');
    } finally {clearInterval(sampling);}
  });
}

test('three peers: concurrent independent receivers and a second uploader never mix files', async () => {
  const clients={};
  for(const id of ['A','B','C']){
    clients[id]=harness({realChecksum:true});
    clients[id].run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
    await join(clients[id],clients[id].FakeWebSocket.sockets[0]);
  }
  async function link(leftId,rightId){
    const left=clients[leftId],right=clients[rightId];
    await left.run(`createPeer("${rightId}","${rightId}",true,"gen-${rightId}",3)`);
    await right.run(`createPeer("${leftId}","${leftId}",false,"gen-${leftId}",3)`);
    const l=left.state.peers.get(rightId),r=right.state.peers.get(leftId);
    const receiverChannel={label:'room-files',ordered:true,readyState:'open',
      bufferedAmount:0,send(){}};
    r.pc.ondatachannel({channel:receiverChannel});
    l.channel.readyState='open';l.channel.bufferedAmount=0;
    for(const peer of [l,r]){
      peer.ready=true;peer.verified=true;peer.remoteReady=true;
      peer.pc.connectionState='connected';peer.pc.iceConnectionState='connected';
    }
    l.channel.send=data=>setImmediate(()=>receiverChannel.onmessage({data}));
    receiverChannel.send=data=>setImmediate(()=>l.channel.onmessage({data}));
  }
  await link('A','B');
  await link('A','C');
  await link('B','C');

  const filesA=new Map([
    ['a1',new Blob([new Uint8Array(1024*1024+257).fill(65)])],
    ['a2',new Blob([])],
    ['a3',new Blob(['only A offered this file'])],
  ]);
  const filesB=new Map([['b1',new Blob(['only B offered this file'])]]);
  const publish=(client,id,files)=>{
    client.state.outbound.set(id,files);
    client.state.ownOffers.push({offerId:id,files:[...files].map(([fileId,blob])=>({
      id:fileId,name:`${fileId}.txt`,size:blob.size,
    }))});
    client.run('for(const peer of state.peers.values()) syncSharedOffers(peer)');
  };
  publish(clients.A,'offer-a',filesA);
  publish(clients.B,'offer-b',filesB);
  await flushUntil(()=>clients.B.state.offers.has('A:offer-a') &&
    clients.C.state.offers.has('A:offer-a') &&
    clients.A.state.offers.has('B:offer-b') &&
    clients.C.state.offers.has('B:offer-b'));
  assert.equal(clients.C.state.offers.size,2,'C sees both independent uploaders');
  assert.deepEqual(Array.from(clients.C.state.offers.get('A:offer-a').files,x=>x.id),
    ['a1','a2','a3']);

  // Same A file sent simultaneously to B and C; B uploads to A at the same
  // time. Each receiver has its own active job and serial queue.
  clients.C.run('for(const file of state.offers.get("A:offer-a").files) acceptFile(state.offers.get("A:offer-a"),file)');
  clients.B.run('acceptFile(state.offers.get("A:offer-a"),state.offers.get("A:offer-a").files[0])');
  clients.A.run('acceptFile(state.offers.get("B:offer-b"),state.offers.get("B:offer-b").files[0])');
  assert.equal(clients.C.state.queue.length,2);
  assert.equal(clients.B.state.queue.length,0);
  assert.equal(clients.A.state.queue.length,0);
  await flushUntil(()=>clients.C.state.jobs.length===3 &&
    clients.C.state.jobs.every(x=>x.status==='校验通过，点击保存') &&
    clients.B.state.jobs[0]?.status==='校验通过，点击保存' &&
    clients.A.state.jobs[0]?.status==='校验通过，点击保存',5000);

  assert.equal(clients.A.savedBlobs.length,1);
  assert.equal(clients.B.savedBlobs.length,1);
  assert.equal(clients.C.savedBlobs.length,3);
  assert.equal(await realSha256Hex(clients.A.savedBlobs[0]),await realSha256Hex(filesB.get('b1')));
  assert.equal(await realSha256Hex(clients.B.savedBlobs[0]),await realSha256Hex(filesA.get('a1')));
  for(const [index,blob] of Array.from(filesA.values()).entries()){
    assert.equal(await realSha256Hex(clients.C.savedBlobs[index]),await realSha256Hex(blob));
  }
  assert.equal(clients.C.state.queue.length,0);
  for(const id of ['A','B','C'])assert.equal(clients[id].state.active,null);
  assert.equal(clients.A.state.peers.get('B').transferEvents['request-file:received'],1);
  assert.equal(clients.A.state.peers.get('C').transferEvents['request-file:received'],3);
  assert.equal(clients.B.state.peers.get('A').transferEvents['request-file:received'],1);
});

test('QA controls require explicit URL opt-in and are absent from normal room', async () => {
  const html=readFileSync(new URL('../public/index.html',import.meta.url),'utf8');
  assert.doesNotMatch(html,/id="qa-enable"/);
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  assert.equal(t.run('QA_MODE'),false);
  assert.equal(t.elements.get('qa-panel').hidden,true);
  assert.equal(Object.hasOwn(t.run('diagnosticsSnapshot()'),'qa'),false);
  const qa=harness({qa:true});
  qa.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(qa,qa.FakeWebSocket.sockets[0]);
  assert.equal(qa.run('QA_MODE'),true);
  assert.equal(qa.elements.get('qa-panel').hidden,false);
  assert.equal(qa.run('diagnosticsSnapshot().qa.enabled'),true);
  assert.equal(qa.run('diagnosticsSnapshot().qa.armed'),false);
  assert.equal(qa.state.jobs.length,0);
});

test('MULTI-03 QA: three locally armed browsers start their existing receive jobs from one P2P trigger', async () => {
  const clients={};
  for (const id of ['A','B','C']) {
    clients[id]=harness({qa:true,realChecksum:true});
    clients[id].run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
    await join(clients[id],clients[id].FakeWebSocket.sockets[0]);
    assert.equal(clients[id].run('QA_MODE'),true);
    assert.equal(clients[id].elements.get('qa-panel').hidden,false,
      'QA controls appear only when explicitly enabled');
  }
  async function link(leftId,rightId) {
    const left=clients[leftId],right=clients[rightId];
    await left.run(`createPeer("${rightId}","${rightId}",true,"gen-${rightId}",3)`);
    await right.run(`createPeer("${leftId}","${leftId}",false,"gen-${leftId}",3)`);
    const l=left.state.peers.get(rightId),r=right.state.peers.get(leftId);
    const channel={label:'room-files',ordered:true,readyState:'open',bufferedAmount:0,send(){}};
    r.pc.ondatachannel({channel});
    l.channel.readyState='open';l.channel.bufferedAmount=0;
    for (const peer of [l,r]) {
      peer.ready=true;peer.verified=true;peer.remoteReady=true;
      peer.pc.connectionState='connected';peer.pc.iceConnectionState='connected';
    }
    l.channel.send=data=>setImmediate(()=>channel.onmessage({data}));
    channel.send=data=>setImmediate(()=>l.channel.onmessage({data}));
  }
  await link('A','B');
  await link('A','C');
  const sourceA=new Blob([new Uint8Array(1024*256+17).fill(49)]);
  const sourceB=new Blob([new Uint8Array(1024*128+13).fill(82)]);
  function publish(t,offerId,fileId,name,blob) {
    t.state.outbound.set(offerId,new Map([[fileId,blob]]));
    t.state.ownOffers.push({offerId,files:[{id:fileId,name,size:blob.size}]});
    t.run('for(const peer of state.peers.values()) syncSharedOffers(peer)');
  }
  publish(clients.A,'offer-a','a1','A_main.bin',sourceA);
  publish(clients.B,'offer-b','b1','B_reply.bin',sourceB);
  await flushUntil(()=>clients.B.state.offers.has('A:offer-a') &&
    clients.C.state.offers.has('A:offer-a') && clients.A.state.offers.has('B:offer-b'));

  // Three independent opt-ins, no global remote file selection or upload.
  for (const [id,selection] of [
    ['A','B:offer-b:b1'],['B','A:offer-a:a1'],['C','A:offer-a:a1'],
  ]) {
    const t=clients[id];
    t.elements.get('qa-file').value=selection;
    assert.equal(t.run('qaArmSelected()'),true,'user must explicitly arm a local receive');
  }
  assert.equal(clients.A.run('qaStartAll()'),true,'one click from coordinator A');
  await flushUntil(()=>['A','B','C'].every(id=>clients[id].run('qaTimer !== null')));
  for (const id of ['A','B','C']) {
    assert.equal(clients[id].state.jobs.length,0,'no receive before common countdown');
    const t=clients[id];
    const qaTimerId=t.run('qaTimer');
    const timer=t.timers.get(qaTimerId);
    assert.equal(timer.ms,6000,'same short wait on all devices');
    t.timers.delete(qaTimerId);
    timer.cb();
  }
  await flushUntil(()=>['A','B','C'].every(id=>
    clients[id].state.jobs[0]?.status==='校验通过，点击保存'),6000);
  assert.equal(await realSha256Hex(clients.A.savedBlobs[0]),await realSha256Hex(sourceB));
  for (const id of ['B','C']) {
    assert.equal(await realSha256Hex(clients[id].savedBlobs[0]),await realSha256Hex(sourceA));
  }
  for (const id of ['A','B','C']) {
    const report=clients[id].run('diagnosticsSnapshot()');
    assert.equal(report.qa.enabled,true);
    assert.equal(report.qa.armed,false);
    assert.equal(report.qa.triggered,true);
    assert.equal(report.qa.receiveWindows.length,1);
    assert.equal(report.qa.receiveWindows[0].sizeBytes,
      id==='A'?sourceB.size:sourceA.size);
    assert.ok(report.qa.receiveWindows[0].firstByteAfterTriggerMs!==null);
    assert.ok(report.qa.receiveWindows[0].lastByteAfterTriggerMs!==null);
    assert.ok(report.qa.receiveWindows[0].lastByteAfterTriggerMs >=
      report.qa.receiveWindows[0].firstByteAfterTriggerMs,
      'timestamps cover accepted P2P binary chunks');
    assert.ok(!JSON.stringify(report).includes('A_main.bin'),'ordinary QA diagnostics redact filenames');
    assert.ok(!JSON.stringify(report).includes('B_reply.bin'));
    assert.ok(clients[id].FakeWebSocket.sockets[0].sent.every(m=>m.type!=='qa-start'),
      'QA start travels on P2P DataChannel, never via cloud signaling');
  }
});

test('MULTI-03 QA: unarmed, non-QA, stale and duplicate P2P start controls never queue a file', async () => {
  const normal=await linkedFilePeers();
  normal.a.channel.send=()=>{};
  const sender=normal.sender, receiver=normal.receiver;
  await receiver.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"qa-start",delayMs:6000}))');
  assert.equal(receiver.state.jobs.length,0);
  assert.equal(receiver.run('QA_MODE'),false);
  assert.equal(receiver.elements.get('qa-panel').hidden,true,
    'normal room screen does not show test controls');
  assert.equal(receiver.run('qaTimer'),null);

  const qa=harness({qa:true});
  qa.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(qa,qa.FakeWebSocket.sockets[0]);
  await qa.run('createPeer("sender","Desktop",true,"gen-sender")');
  const peer=qa.state.peers.get('sender');
  peer.channel.readyState='open';peer.ready=true;peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  qa.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',
    files:[{id:'f1',name:'test.bin',size:5,status:'pending'}]});
  await qa.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"qa-start",delayMs:6000}))');
  assert.equal(qa.run('qaTimer'),null,'unarmed peer cannot start transfers');
  qa.elements.get('qa-file').value='sender:offer-a:f1';
  assert.equal(qa.run('qaArmSelected()'),true);
  await qa.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"qa-start",delayMs:1000}))');
  assert.equal(qa.run('qaTimer'),null,'invalid countdown ignored');
  peer.ready=false;
  await qa.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"qa-start",delayMs:6000}))');
  assert.equal(qa.run('qaTimer'),null,'revoked peer gate prevents start');
  peer.ready=true;
  await qa.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"qa-start",delayMs:6000}))');
  const originalTimer=qa.run('qaTimer');
  assert.ok(qa.timers.has(originalTimer));
  await qa.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"qa-start",delayMs:6000}))');
  assert.equal(qa.run('qaTimer'),originalTimer,'duplicate must not schedule again');
  qa.run('document.getElementById("leave-room").onclick()');
  assert.equal(qa.run('qaTimer'),null,'Leave cancels an armed countdown');
  assert.equal(qa.timers.has(originalTimer),false);
  assert.equal(qa.state.jobs.length,0);
});

function goodPathStats(remoteType='host') {
  return new Map([
    ['transport',{type:'transport',selectedCandidatePairId:'pair'}],
    ['pair',{type:'candidate-pair',state:'succeeded',nominated:true,
      localCandidateId:'local',remoteCandidateId:'remote'}],
    ['local',{type:'local-candidate',candidateType:'host',address:'192.168.15.4'}],
    ['remote',{type:'remote-candidate',candidateType:remoteType,address:'192.168.15.5'}],
  ]);
}
function routeTimer(t, delay=250) {
  const found=[...t.sender.transportTimers.entries()].find(([, timer])=>timer.ms===delay);
  assert.ok(found,`expected ${delay} ms fail-closed route recheck wait`);
  const [id, timer]=found;
  t.sender.timers.delete(id);
  timer.cb();
}
function offerLargeFile(t) {
  const original=new Blob([new Uint8Array(16*16384+1024).fill(73)]);
  t.sender.state.outbound.set('offer-route',new Map([['big',original]]));
  t.receiver.state.offers.set('sender:offer-route',{
    peerId:'sender',offerId:'offer-route',
    files:[{id:'big',name:'big.bin',size:original.size,status:'pending'}],
  });
  t.receiver.run('acceptFile(state.offers.get("sender:offer-route"),state.offers.get("sender:offer-route").files[0])');
  return original;
}

function offerBatchedSource(t, source) {
  t.sender.state.outbound.set('offer-batched',new Map([['f',source]]));
  t.receiver.state.offers.set('sender:offer-batched',{
    peerId:'sender',offerId:'offer-batched',
    files:[{id:'f',name:'batch.bin',size:source.size,status:'pending'}],
  });
  t.receiver.run('acceptFile(state.offers.get("sender:offer-batched"),state.offers.get("sender:offer-batched").files[0])');
}
test('ordinary batched reads retain exact frame sizes, partial tail, path checks and bytes', async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0;
  t.a.pc.getStats=async()=>{checks++;return goodPathStats();};
  const bytes=new Uint8Array(2*256*1024+123);
  for(let i=0;i<bytes.length;i++) bytes[i]=(i*29+Math.floor(i/253))%256;
  const original=new Blob([bytes]), reads=[];
  offerBatchedSource(t,{size:original.size,slice(start,end){
    reads.push([start,end,checks]);return original.slice(start,end);
  },arrayBuffer:()=>original.arrayBuffer()});
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存');
  assert.deepEqual(reads,[[0,262144,2],[262144,524288,3],[524288,524411,4]]);
  const frames=t.senderMessages.filter(x=>x instanceof ArrayBuffer);
  assert.equal(frames.length,33);
  assert.ok(frames.slice(0,-1).every(x=>x.byteLength===16384));
  assert.equal(frames.at(-1).byteLength,123);
  assert.equal(checks,4,'pre-start plus every 256 KiB checkpoint');
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
});
test('ordinary batch is never read ahead of an unsafe next checkpoint',async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0,reads=0;
  t.a.pc.getStats=async()=>++checks===3?goodPathStats('relay'):goodPathStats();
  const original=new Blob([new Uint8Array(512*1024)]);
  offerBatchedSource(t,{size:original.size,slice(start,end){reads++;return original.slice(start,end);},
    arrayBuffer:()=>original.arrayBuffer()});
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('传输途中路径检查失败'));
  assert.equal(reads,1);
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
  assert.equal(t.receiver.savedBlobs.length,0);
});
for (const outcome of ['cancel','disconnected','short-read']) {
  test('ordinary pending batch cannot send stale or invalid data: '+outcome,async()=>{
    const t=await linkedFilePeers({realRoutePolicy:true});
    t.a.pc.getStats=async()=>goodPathStats();
    let release,reads=0;
    offerBatchedSource(t,{size:512*1024,slice(start,end){
      reads++;assert.equal(start,0);assert.equal(end,256*1024);
      return {arrayBuffer:()=>new Promise(resolve=>{release=resolve;})};
    },arrayBuffer(){throw Error('must not hash an incomplete file');}});
    await flushUntil(()=>Boolean(release)&&t.receiver.state.jobs[0].status==='传输中');
    if(outcome==='cancel'){
      t.receiver.run('cancelJob(state.active)');
      await flushUntil(()=>t.a.sending.get('f')?.cancelled===true);
    }else if(outcome==='disconnected'){
      t.a.pc.connectionState='disconnected';
    }
    release(new ArrayBuffer(outcome==='short-read'?16384:256*1024));
    await flushUntil(()=>t.receiver.state.jobs[0].status.includes(outcome==='cancel'?'已取消':'失败'));
    assert.equal(reads,1);
    assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,0);
    assert.equal(t.receiver.savedBlobs.length,0);
    assert.equal(t.senderMessages.filter(x=>typeof x==='string').map(JSON.parse).filter(x=>x.kind==='file-end').length,0);
  });
}

test('a missing selected-pair getStats sample pauses file bytes, then recovers safely', async () => {
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0;
  t.a.pc.getStats=async()=>++checks===3?new Map():goodPathStats();
  const original=offerLargeFile(t);
  await flushUntil(()=>[...t.sender.transportTimers.values()].some(x=>x.ms===25));
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16,
    'file bytes must pause at the failed checkpoint');
  // The linked fake DataChannel delivers events on the next event-loop turn.
  await flushUntil(()=>t.receiver.state.jobs[0].status==='传输中');
  routeTimer(t,25);
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存');
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathRechecksRetried'),1);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathRechecksRecovered'),1);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathRechecksFailed'),0);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathRecheckScheduledMs'),25);
});

test('intermittent missing selection records can recover quickly or beyond the old retry limit', async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0;
  t.a.pc.getStats=async()=>{
    checks++;
    if(checks>=3 && checks<=7) {
      const report=attestedReflexiveStats();
      report.get('transport').selectedCandidatePairId='missing-record';
      return report;
    }
    return goodPathStats();
  };
  const original=offerLargeFile(t);
  for(const delay of [25,75,150,250,250]){
    await flushUntil(()=>[...t.sender.transportTimers.values()].some(timer=>timer.ms===delay));
    assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
    routeTimer(t,delay);
  }
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存');
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
  const diag=t.sender.run('diagnosticsSnapshot().peers[0].transfer');
  assert.equal(diag.pathRechecksRetried,5);
  assert.equal(diag.pathRecheckScheduledMs,750);
  assert.equal(diag.pathRechecksRecovered,1);
  assert.equal(diag.lastPathRecheckEvidence.kind,'selected-record-missing');
});

test('unsafe path discovered after missing selection aborts without sending extra bytes',async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0;
  t.a.pc.getStats=async()=>{
    checks++;
    return checks<=2?goodPathStats():checks===3?new Map():goodPathStats('relay');
  };
  offerLargeFile(t);
  await flushUntil(()=>[...t.sender.transportTimers.values()].some(timer=>timer.ms===25));
  routeTimer(t,25);
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('传输途中路径检查失败'));
  assert.match(t.receiver.state.jobs[0].status,/non-host/);
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
  assert.equal(t.receiver.savedBlobs.length,0);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathRechecksRetried'),1);
});

// Physical retest evidence: the browser reported its selected nominated
// host/host pair as in-progress, not absent. Never send while it settles.
for (const outcome of ['quick','late','persistent','unsafe','cancelled','not-nominated']) {
  test(`selected nominated host pair settling: ${outcome}`,async()=>{
    const t=await linkedFilePeers({realRoutePolicy:true});
    t.a.localReadySent=true;
    let checks=0;
    const settleSamples=outcome==='quick'?1:outcome==='late'?5:Infinity;
    t.a.pc.getStats=async()=>{
      checks++;
      if(checks<=2 || checks>2+settleSamples) return goodPathStats();
      if(outcome==='unsafe' && checks===4) return goodPathStats('relay');
      const stats=goodPathStats();
      stats.get('local').address='local-device.local';
      stats.get('remote').address='remote-device.local';
      stats.get('pair').state='in-progress';
      if(outcome==='not-nominated') stats.get('pair').nominated=false;
      return stats;
    };
    const original=offerLargeFile(t);
    const delays=outcome==='not-nominated'?[250,250]:[25,75,150,250,250,250,500,500]
      .slice(0, outcome==='quick'||outcome==='unsafe'||outcome==='cancelled'?1:outcome==='late'?5:8);
    for(const delay of delays){
      await flushUntil(()=>[...t.sender.transportTimers.values()].some(timer=>timer.ms===delay));
      assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16,
        'new bytes must stay paused while the selected pair is not approved');
      if(outcome==='cancelled'){
        t.receiver.run('cancelJob(state.jobs[0])');
        await flushUntil(()=>t.a.sending.get('big')?.cancelled===true);
      }
      routeTimer(t,delay);
    }
    const recovered=outcome==='quick'||outcome==='late';
    const expectedStatus=recovered?'校验通过，点击保存':outcome==='cancelled'?'已取消':'传输途中路径检查失败';
    await flushUntil(()=>t.receiver.state.jobs[0].status.includes(expectedStatus));
    const diag=t.sender.run('diagnosticsSnapshot().peers[0].transfer');
    assert.equal(diag.pathRechecksRetried,delays.length);
    assert.equal(diag.pathRecheckScheduledMs,delays.reduce((n,d)=>n+d,0));
    assert.equal(diag.pathRechecksRecovered,recovered?1:0);
    assert.equal(diag.pathRechecksFailed,recovered||outcome==='cancelled'?0:1);
    if(recovered){
      assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
    }else{
      assert.equal(t.receiver.savedBlobs.length,0);
      assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
      if(outcome==='persistent'){
        assert.equal(diag.lastFailedPath.evidence.kind,'selected-pair-not-succeeded');
        assert.equal(diag.lastFailedPath.evidence.pairState,'in-progress');
        assert.equal(diag.lastFailedPath.evidence.nominated,'yes');
      }
      if(outcome==='unsafe') assert.equal(diag.lastFailedPath.code,'non-host');
    }
  });
}

test('an unsafe selected candidate immediately stops transfer without retrying or sending more bytes', async () => {
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0;
  t.a.pc.getStats=async()=>++checks===3?goodPathStats('relay'):goodPathStats();
  offerLargeFile(t);
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('传输途中路径检查失败'));
  assert.match(t.receiver.state.jobs[0].status,/non-host/);
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16,
    'route denial must stop the remaining chunks');
  assert.equal(t.sender.transportTimers.size,1,'no route-check retry timer on unsafe candidate');
  assert.equal(t.receiver.savedBlobs.length,0,'partial received file is never saved');
  assert.equal(t.receiver.run('diagnosticsSnapshot().receive.recent[0].pathFailure.code'),'non-host');
  assert.equal(t.receiver.run('diagnosticsSnapshot().receive.recent[0].pathFailure.checkpoint'),'mid-transfer');
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathRechecksRetried'),0);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathRechecksFailed'),1);
});

test('persistent absent ICE statistics fail closed after a bounded adaptive pause', async () => {
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0;
  t.a.pc.getStats=async()=>++checks>=3?new Map():goodPathStats();
  offerLargeFile(t);
  for (const delay of [25,75,150,250,250,250,500,500]) {
    await flushUntil(()=>[...t.sender.transportTimers.values()].some(x=>x.ms===delay));
    assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
    routeTimer(t,delay);
  }
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('传输途中路径检查失败'));
  assert.match(t.receiver.state.jobs[0].status,/pair-unavailable/);
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
  assert.equal(t.receiver.savedBlobs.length,0);
  const diag=t.sender.run('diagnosticsSnapshot().peers[0].transfer');
  assert.equal(diag.pathRechecksRetried,8);
  assert.equal(diag.pathRecheckScheduledMs,2000);
  assert.equal(diag.pathRechecksRecovered,0);
  assert.equal(diag.pathRechecksFailed,1);
  assert.equal(diag.lastPathRecheckCode,'pair-unavailable');
  assert.equal(t.receiver.run('diagnosticsSnapshot().receive.recent[0].pathFailure.code'),'pair-unavailable');
  assert.equal(t.receiver.run('diagnosticsSnapshot().receive.recent[0].pathFailure.checkpoint'),'mid-transfer');
  const retained = diag.lastFailedPath;
  assert.equal(retained.attempt, t.a.attempt);
  assert.equal(retained.code, 'pair-unavailable');
  assert.equal(retained.evidence.kind, 'selection-not-reported');
  assert.equal(retained.evidence.candidatePairs, 0);
  // The next ICE object resets current counters, but the last failure
  // remains available to ordinary diagnostics for the same generation.
  await t.sender.run('createPeer("receiver","Phone",true,"receiver-generation",4,true)');
  let current = t.sender.run('diagnosticsSnapshot().peers[0].transfer');
  assert.equal(current.pathRechecksFailed, 0);
  assert.equal(current.lastPathRecheckCode, null);
  assert.deepEqual(current.lastFailedPath, retained);
  // A different generation cannot inherit another connection's evidence.
  await t.sender.run('createPeer("receiver","Phone",true,"new-generation",1,true)');
  current = t.sender.run('diagnosticsSnapshot().peers[0].transfer');
  assert.equal(current.lastFailedPath, null);
});

function maskedReflexivePathStats() {
  const stats=goodPathStats('prflx');
  stats.get('local').address='';
  stats.get('remote').address='';
  delete stats.get('pair').nominated;
  return stats;
}

test('mid-transfer prflx recovery requests fresh host/host proof and resumes only after approval', async () => {
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0;
  t.a.pc.getStats=async()=>++checks<=2?goodPathStats():maskedReflexivePathStats();
  t.b.pc.getStats=async()=>{
    const stats=goodPathStats();
    stats.delete('transport');
    stats.get('pair').selected=true;
    delete stats.get('pair').nominated;
    return stats;
  };
  const original=offerLargeFile(t);
  await flushUntil(()=>t.senderMessages.some(x=>typeof x==='string' &&
    JSON.parse(x).kind==='route-proof-request'));
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16,
    'bytes must not continue over an unverified prflx path');
  await flushUntil(()=>t.a.remoteHostPairVerified===true);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathProofRequestsSent'),1);
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.pathProofRepliesReceived'),0);
  routeTimer(t);
  await flushUntil(()=>t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathRechecksRecovered')===1 ||
    [...t.sender.transportTimers.values()].some(timer=>timer.ms===250));
  const check=t.sender.run('diagnosticsSnapshot().peers[0].transfer');
  assert.equal(check.pathRechecksRecovered,1,
    JSON.stringify({check,job:t.receiver.state.jobs[0].status,remoteHostPairVerified:t.a.remoteHostPairVerified}));
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存' ||
    t.receiver.state.jobs[0].status.startsWith('失败'));
  assert.equal(t.receiver.state.jobs[0].status,'校验通过，点击保存',
    JSON.stringify(t.sender.run('diagnosticsSnapshot().peers[0].transfer')));
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathRechecksRecovered'),1);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.lastPathRecheckCode'),'prflx-unverified');
  const evidence=t.sender.run('diagnosticsSnapshot().peers[0].transfer.lastPathRecheckEvidence');
  assert.equal(evidence.remoteHostPairVerified,false);
  assert.equal(evidence.nominated,'missing');
  assert.equal(evidence.selectedByTransport,true);
  assert.ok(!JSON.stringify(evidence).includes('192.168.'),'normal diagnosis contains no network addresses');
});

test('if peer cannot attest host/host, prflx rechecks fail closed with no extra file bytes', async () => {
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0;
  t.a.pc.getStats=async()=>++checks<=2?goodPathStats():maskedReflexivePathStats();
  t.b.pc.getStats=async()=>maskedReflexivePathStats();
  offerLargeFile(t);
  await flushUntil(()=>t.senderMessages.some(x=>typeof x==='string' &&
    JSON.parse(x).kind==='route-proof-request'));
  await flushUntil(()=>t.receiverMessages.some(x=>typeof x==='string' &&
    JSON.parse(x).kind==='route-proof'));
  assert.equal(t.a.remoteHostPairVerified,false);
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
  routeTimer(t);
  await flushUntil(()=>[...t.sender.transportTimers.values()].some(x=>x.ms===250));
  routeTimer(t);
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('传输途中路径检查失败'));
  assert.match(t.receiver.state.jobs[0].status,/prflx-unverified/);
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
  assert.equal(t.receiver.savedBlobs.length,0);
  const diag=t.sender.run('diagnosticsSnapshot().peers[0].transfer');
  assert.equal(diag.pathRechecksRetried,2);
  assert.equal(diag.pathRechecksFailed,1);
  assert.equal(diag.pathProofRequestsSent,1);
  assert.equal(diag.pathProofRepliesReceived,1);
});

// Reproduce the field report: a previously allowed masked host/prflx
// pair remains selected, nominated and reciprocally attested, but its
// stats temporarily return in-progress instead of succeeded.
function attestedReflexiveStats(state = 'succeeded') {
  const stats = maskedReflexivePathStats();
  stats.get('pair').state = state;
  stats.get('pair').nominated = true;
  return stats;
}
test('attested selected prflx in progress can settle beyond the original two rechecks', async () => {
  const t = await linkedFilePeers({realRoutePolicy:true});
  t.a.remoteHostPairVerified = true;
  let checks = 0;
  t.a.pc.getStats = async () => {
    checks++;
    return attestedReflexiveStats(checks >= 2 && checks <= 5 ? 'in-progress' : 'succeeded');
  };
  const original = offerLargeFile(t);
  for (let i = 0; i < 4; i++) {
    await flushUntil(() => [...t.sender.transportTimers.values()].some(timer => timer.ms === 250));
    assert.equal(t.senderMessages.filter(x => x instanceof ArrayBuffer).length, 0,
      'no new payload may be sent while the candidate pair is not succeeded');
    routeTimer(t);
  }
  await flushUntil(() => t.receiver.state.jobs[0].status === '校验通过，点击保存');
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]), await realSha256Hex(original));
  const diag = t.sender.run('diagnosticsSnapshot().peers[0].transfer');
  assert.equal(diag.pathRechecksRetried, 4);
  assert.equal(diag.pathRechecksRecovered, 1);
  assert.equal(diag.pathRechecksFailed, 0);
});

for (const outcome of ['persistent', 'unsafe', 'cancelled']) {
  test(`attested prflx settling remains fail-closed when ${outcome}`, async () => {
    const t = await linkedFilePeers({realRoutePolicy:true});
    t.a.remoteHostPairVerified = true;
    let checks = 0;
    t.a.pc.getStats = async () => {
      checks++;
      if (outcome === 'unsafe' && checks >= 6) return goodPathStats('relay');
      return attestedReflexiveStats(checks <= 2 ? 'succeeded' : 'in-progress');
    };
    offerLargeFile(t);
    const waits = outcome === 'persistent' ? 8 : outcome === 'unsafe' ? 3 : 1;
    for (let i = 0; i < waits; i++) {
      await flushUntil(() => [...t.sender.transportTimers.values()].some(timer => timer.ms === 250));
      assert.equal(t.senderMessages.filter(x => x instanceof ArrayBuffer).length, 16);
      if (outcome === 'cancelled') {
        t.receiver.run('cancelJob(state.jobs[0])');
        await flushUntil(() => t.a.sending.get('big')?.cancelled === true);
      }
      routeTimer(t);
    }
    await flushUntil(() => outcome === 'cancelled' ?
      t.receiver.state.jobs[0].status === '已取消' :
      t.receiver.state.jobs[0].status.includes('传输途中路径检查失败'));
    assert.equal(t.senderMessages.filter(x => x instanceof ArrayBuffer).length, 16);
    assert.equal(t.receiver.savedBlobs.length, 0);
    const diag = t.sender.run('diagnosticsSnapshot().peers[0].transfer');
    assert.equal(diag.pathRechecksRetried, waits);
    assert.equal(diag.pathRechecksFailed, outcome === 'cancelled' ? 0 : 1);
    if (outcome !== 'cancelled') {
      assert.equal(diag.lastPathRecheckCode, outcome === 'unsafe' ? 'non-host' : 'prflx-unverified');
      assert.equal(t.receiver.run('diagnosticsSnapshot().receive.recent[0].failure'), 'path-check-failed');
    }
  });
}

// Reproduce the field-shaped masked pair on either offerer role. The
// transport is simulated here, but the actual room/recovery state machine,
// route gate, resume protocol and checksum code run unmodified.
for (const senderInitiates of [true, false]) {
test(`mid-transfer settling closes the old channel and resumes on a verified replacement (sender initiates: ${senderInitiates})`, async () => {
  const t=await linkedFilePeers({realRoutePolicy:true});
  const senderSocket=t.sender.FakeWebSocket.sockets[0];
  const receiverSocket=t.receiver.FakeWebSocket.sockets[0];
  t.a.initiator=senderInitiates;
  t.b.initiator=!senderInitiates;
  for (const peer of [t.a,t.b]) { peer.readyAt=Date.now(); peer.localReadySent=true; }
  t.a.remoteHostPairVerified=true;
  let checks=0, closed=0;
  t.a.pc.getStats=async()=>attestedReflexiveStats(++checks<=2 ? 'succeeded' : 'in-progress');
  t.b.pc.getStats=async()=>goodPathStats();
  t.a.channel.ordered=true;
  t.a.channel.close=()=>{
    closed++;
    t.a.channel.readyState=t.b.channel.readyState='closing';
    setImmediate(()=>{
      t.a.channel.readyState=t.b.channel.readyState='closed';
      t.a.channel.onclose();
      t.b.channel.onclose();
    });
  };
  const prefix=256*1024, extra=17;
  const original=new Blob([new Uint8Array(prefix).fill(31),new Uint8Array(extra).fill(83)]);
  t.sender.state.outbound.set('offer-midpath',new Map([['f',original]]));
  t.sender.state.ownOffers.push({offerId:'offer-midpath',files:[{id:'f',name:'f.bin',size:original.size}]});
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>t.receiver.state.offers.has('sender:offer-midpath'));
  t.receiver.run('acceptFile(state.offers.get("sender:offer-midpath"),state.offers.get("sender:offer-midpath").files[0])');
  for (let turn=0;turn<8;turn++) {
    await flushUntil(()=>[...t.sender.transportTimers.values()].some(timer=>timer.ms===250));
    assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
    routeTimer(t);
  }
  await flushUntil(()=>t.receiver.state.jobs[0]?.recovering && !t.a.ready);
  const job=t.receiver.state.jobs[0];
  assert.equal(closed,1);
  assert.equal(job.received,prefix);
  assert.equal(t.receiver.savedBlobs.length,0);
  assert.equal(t.receiverMessages.filter(x=>typeof x==='string'&&JSON.parse(x).kind==='request-file').length,1);
  assert.equal(t.senderMessages.filter(x=>typeof x==='string'&&JSON.parse(x).kind==='file-error').length,0);

  // Execute the current initiator's timer and relay the application's
  // actual offer/answer over the two mocked signaling sockets.
  const offerer=senderInitiates?t.sender:t.receiver;
  const responder=senderInitiates?t.receiver:t.sender;
  const oldOffererPeer=senderInitiates?t.a:t.b;
  const offererSocket=senderInitiates?senderSocket:receiverSocket;
  const responderSocket=senderInitiates?receiverSocket:senderSocket;
  const timer=offerer.timers.get(oldOffererPeer.connectTimer);
  assert.equal(timer.ms,5000);
  offerer.timers.delete(oldOffererPeer.connectTimer);
  timer.cb();
  const readSignal=(ws,type)=>ws.sent.find(m=>m.type==='signal'&&m.signal.type===type&&m.signal.attempt===4)?.signal;
  await flushUntil(()=>readSignal(offererSocket,'offer'));
  await responder.run(`handleSignal("${senderInitiates?'sender':'receiver'}","${senderInitiates?'sender':'receiver'}-generation",${JSON.stringify(readSignal(offererSocket,'offer'))})`);
  await flushUntil(()=>readSignal(responderSocket,'answer'));
  await offerer.run(`handleSignal("${senderInitiates?'receiver':'sender'}","${senderInitiates?'receiver':'sender'}-generation",${JSON.stringify(readSignal(responderSocket,'answer'))})`);
  const a=t.sender.state.peers.get('receiver'), b=t.receiver.state.peers.get('sender');
  assert.notEqual(a,t.a);
  assert.notEqual(b,t.b);
  for (const peer of [a,b]) {
    assert.equal(peer.ready,false);
    assert.equal(peer.verified,false);
    peer.pc.getStats=async()=>goodPathStats();
    peer.pc.connectionState='connected';
    peer.pc.iceConnectionState='connected';
  }
  // A late frame on the old channel cannot enter the new job.
  t.b.channel.onmessage({data:new ArrayBuffer(16384)});
  assert.equal(job.received,prefix);
  const outgoing=senderInitiates?a:b, incoming=senderInitiates?b:a;
  incoming.pc.ondatachannel({channel:{label:'room-files',ordered:true,readyState:'open',bufferedAmount:0,send(){}}});
  outgoing.channel.ordered=true;
  outgoing.channel.readyState='open';
  const freshPayload=[],freshRequests=[];
  a.channel.send=data=>{
    if(data instanceof ArrayBuffer) freshPayload.push(data.byteLength);
    setImmediate(()=>b.channel.onmessage({data}));
  };
  b.channel.send=data=>{
    if(typeof data==='string'&&JSON.parse(data).kind==='request-file') freshRequests.push(JSON.parse(data));
    setImmediate(()=>a.channel.onmessage({data}));
  };
  await Promise.all([a.channel.onopen(),b.channel.onopen()]);
  await flushUntil(()=>job.status==='校验通过，点击保存');
  assert.equal(t.receiver.state.jobs[0],job);
  assert.equal(freshRequests.length,1);
  assert.equal(freshRequests[0].offset,prefix);
  assert.equal(freshRequests[0].prefixSha256,await realSha256Hex(original.slice(0,prefix)));
  assert.deepEqual(freshPayload,[extra]);
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
});
}

for (const scenario of ['unsafe-route','before-payload','no-attempt-left']) {
test(`path recovery does not replace the channel for ${scenario}`, async () => {
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0, closes=0;
  t.a.localReadySent=true;
  t.a.readyAt=Date.now();
  t.a.remoteHostPairVerified=true;
  t.a.channel.ordered=true;
  t.a.channel.close=()=>{closes++;};
  if (scenario==='no-attempt-left') t.a.attempt=4;
  t.a.pc.getStats=async()=>{
    checks++;
    if (scenario==='unsafe-route' && checks>=3) return goodPathStats('relay');
    return attestedReflexiveStats(checks<=(scenario==='before-payload'?1:2) ? 'succeeded' : 'in-progress');
  };
  offerLargeFile(t);
  if (scenario!=='unsafe-route') for (let turn=0;turn<8;turn++) {
    await flushUntil(()=>[...t.sender.transportTimers.values()].some(timer=>timer.ms===250));
    routeTimer(t);
  }
  await flushUntil(()=>t.receiver.state.jobs[0]?.status.startsWith('失败：'));
  assert.equal(closes,0);
  assert.equal(t.receiver.savedBlobs.length,0);
  const received=t.senderMessages.filter(x=>x instanceof ArrayBuffer);
  assert.equal(received.length,scenario==='before-payload'?0:16);
  assert.equal(t.senderMessages.filter(x=>typeof x==='string'&&JSON.parse(x).kind==='file-error').length,1);
});
}

test('ordinary Retry snapshot describes the owner drain gate and stale commands never reset queued state', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Desktop",true,"gen-sender")');
  const peer=t.state.peers.get('sender');
  peer.ready=true; peer.channel.readyState='open';
  const sent=[];
  peer.channel.send=data=>sent.push(JSON.parse(data));
  const file={id:'f',name:'f.bin',size:5,status:'failed'};
  const job={peerId:'sender',offerId:'offer-a',fileId:'f',name:'f.bin',size:5,
    status:'失败：传输停滞超时',received:0,chunks:[],url:null,cancelled:false};
  t.state.jobs.push(job);
  t.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',files:[file]});
  const gate=()=>t.run('roomViewSnapshot().peers[0].receiveRetryGate');
  const retry=()=>t.run('retryJob(state.jobs[0])');
  assert.equal(gate(),'ready');
  peer.receiveDrain={failed:false,nonce:'local-test'};
  assert.equal(gate(),'waiting');
  retry();
  peer.receiveDrain.failed=true;
  assert.equal(gate(),'pair-again');
  assert.equal(t.run('roomViewSnapshot().peers[0].receiveDrain'),undefined);
  retry();
  assert.equal(job.status,'失败：传输停滞超时');
  assert.equal(file.status,'failed');
  assert.equal(t.state.queue.length,0);
  assert.equal(sent.length,0);
  delete peer.receiveDrain;
  retry();
  retry();
  assert.equal(sent.filter(x=>x.kind==='request-file').length,1);
  assert.equal(t.state.active,job);
});

test('cancel active file waits for the sender acknowledgement before starting the next queued file', async () => {
  const t=await linkedFilePeers();
  let releaseSlice;
  const blocked={size:5,slice(){return {arrayBuffer:()=>new Promise(resolve=>{releaseSlice=resolve;})};}};
  const next=new Blob(['world']);
  t.sender.state.outbound.set('offer-a',new Map([['f1',blocked],['f2',next]]));
  t.receiver.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',files:[
    {id:'f1',name:'blocked.txt',size:5,status:'pending'},
    {id:'f2',name:'next.txt',size:5,status:'pending'},
  ]});
  t.receiver.run('acceptFile(state.offers.get("sender:offer-a"), state.offers.get("sender:offer-a").files[0])');
  t.receiver.run('acceptFile(state.offers.get("sender:offer-a"), state.offers.get("sender:offer-a").files[1])');
  await flushUntil(()=>t.receiver.state.active?.status==='传输中' && releaseSlice);
  t.receiver.run('cancelJob(state.active)');
  assert.equal(t.receiver.state.jobs[0].status,'正在取消');
  assert.equal(t.receiver.state.jobs[1].status,'排队中');
  assert.equal(t.receiver.state.active?.fileId,'f1');
  await flushUntil(()=>t.a.sending.get('f1')?.cancelled===true);
  releaseSlice(new TextEncoder().encode('hello').buffer);
  await flushUntil(()=>t.receiver.state.jobs[0].status==='已取消' &&
                   t.receiver.state.jobs[1].status==='校验通过，点击保存');
  assert.equal(t.receiver.savedBlobs.length,1);
  assert.equal(await t.receiver.savedBlobs[0].text(),'world');
  const controls=t.senderMessages.filter(x=>typeof x==='string').map(x=>JSON.parse(x).kind);
  assert.ok(controls.includes('file-canceled'));
});

test('cancel just before file-end does not strand the job and same-file retry succeeds', async () => {
  const t=await linkedFilePeers();
  let releaseSlice;
  const content=new Blob(['hello']);
  const slowFile={
    size:5,
    slice(){return {arrayBuffer:()=>new Promise(resolve=>{releaseSlice=resolve;})};},
    arrayBuffer:()=>content.arrayBuffer(),
  };
  t.sender.state.outbound.set('offer-a',new Map([['f1',slowFile]]));
  t.receiver.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',
    files:[{id:'f1',name:'hello.txt',size:5,status:'pending'}]});
  const originalSend=t.b.channel.send;
  let lateCancel;
  t.b.channel.send=data=>{
    if(typeof data==='string' && JSON.parse(data).kind==='cancel-file'){
      lateCancel=()=>originalSend(data);
      return;
    }
    originalSend(data);
  };
  t.receiver.run('acceptFile(state.offers.get("sender:offer-a"), state.offers.get("sender:offer-a").files[0])');
  await flushUntil(()=>t.receiver.state.active?.status==='传输中' && releaseSlice);
  t.receiver.run('cancelJob(state.active)');
  assert.equal(t.receiver.state.jobs[0].status,'正在取消');
  releaseSlice(new TextEncoder().encode('hello').buffer);
  await flushUntil(()=>t.senderMessages.some(x=>typeof x==='string' && JSON.parse(x).kind==='file-end'));
  await flushUntil(()=>t.receiver.state.jobs[0].status==='已取消');
  assert.ok(lateCancel,'cancel control was held to simulate the sender already finishing');
  lateCancel();
  await flushUntil(()=>t.sender.state.peers.get('receiver').sending.size===0);
  t.sender.state.outbound.set('offer-a',new Map([['f1',content]]));
  t.receiver.run('retryJob(state.jobs[0])');
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存');
  assert.equal(await t.receiver.savedBlobs[0].text(),'hello');
});

test('late cancel acknowledgement must not cancel a new attempt for the same file', async () => {
  const t=await linkedFilePeers();
  const content=new Blob(['hello']);
  t.sender.state.outbound.set('offer-a',new Map([['f1',content]]));
  t.receiver.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',
    files:[{id:'f1',name:'hello.txt',size:5,status:'pending'}]});
  const job={peerId:'sender',offerId:'offer-a',fileId:'f1',name:'hello.txt',
    size:5,received:0,chunks:[],status:'已取消',url:null,cancelled:true};
  t.receiver.state.jobs.push(job);
  t.receiver.run('retryJob(state.jobs[0])');
  assert.equal(t.receiver.state.active,job);
  assert.equal(job.cancelled,false);
  t.b.channel.onmessage({data:JSON.stringify({kind:'file-canceled',fileId:'f1'})});
  assert.equal(t.receiver.state.active,job,'stale ack must not finish a non-cancelled retry');
  await flushUntil(()=>job.status==='校验通过，点击保存');
});

test('file-start arriving after cancellation cannot reactivate the cancelled job', async () => {
  const t=await linkedFilePeers();
  t.receiver.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',
    files:[{id:'f1',name:'hello.txt',size:5,status:'pending'}]});
  t.receiver.run('acceptFile(state.offers.get("sender:offer-a"), state.offers.get("sender:offer-a").files[0])');
  t.receiver.run('cancelJob(state.active)');
  assert.equal(t.receiver.state.jobs[0].status,'正在取消');
  t.b.channel.onmessage({data:JSON.stringify({kind:'file-start',offerId:'offer-a',fileId:'f1',size:5})});
  assert.equal(t.receiver.state.jobs[0].status,'正在取消');
});

test('queued cancellation remains retryable, and retry re-enters the sequential queue', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Desktop",true,"gen-sender")');
  const peer=t.state.peers.get('sender');
  peer.ready=true;
  peer.channel.readyState='open';
  const controls=[];
  peer.channel.send=data=>controls.push(JSON.parse(data));
  t.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',files:[
    {id:'f1',name:'one.txt',size:5,status:'pending'},
    {id:'f2',name:'two.txt',size:5,status:'pending'}]});
  t.run('acceptFile(state.offers.get("sender:offer-a"),state.offers.get("sender:offer-a").files[0])');
  t.run('acceptFile(state.offers.get("sender:offer-a"),state.offers.get("sender:offer-a").files[1])');
  assert.equal(t.state.active.fileId,'f1');
  t.run('cancelJob(state.jobs[1])');
  assert.equal(t.state.jobs[1].status,'已取消');
  assert.equal(t.state.queue.length,0);
  t.run('retryJob(state.jobs[1])');
  assert.equal(t.state.jobs[1].status,'排队中');
  assert.equal(t.state.queue.length,1);
  assert.equal(t.state.active.fileId,'f1');
  t.run('finishJob("已取消")');
  await flushUntil(()=>t.state.active?.fileId==='f2');
  assert.deepEqual(controls.map(x=>x.fileId),['f1','f2']);
});

test('cancel during checksum processing finishes immediately and permits retry', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Desktop",true,"gen-sender")');
  const peer=t.state.peers.get('sender');
  peer.ready=true;
  peer.channel.readyState='open';
  const controls=[];
  peer.channel.send=data=>controls.push(JSON.parse(data));
  t.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',
    files:[{id:'f1',name:'one.txt',size:5,status:'pending'}]});
  t.run('acceptFile(state.offers.get("sender:offer-a"),state.offers.get("sender:offer-a").files[0])');
  t.run('state.active.status="校验中"');
  t.run('cancelJob(state.active)');
  assert.equal(t.state.jobs[0].status,'已取消');
  assert.equal(t.state.active,null);
  assert.equal(controls.length,1,'already received file-end; sender cancel is unnecessary');
  t.run('retryJob(state.jobs[0])');
  assert.equal(t.state.active?.fileId,'f1');
  assert.equal(t.state.active?.status,'等待发送端');
});

// Use the actual receiver controller, while holding verification promises to
// deterministically reproduce asynchronous completion after a retry.
async function pendingChecksumHarness() {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Desktop",true,"gen-sender")');
  const peer=t.state.peers.get('sender');
  peer.ready=true;
  peer.channel.readyState='open';
  t.state.offers.set('sender:verify-offer',{peerId:'sender',offerId:'verify-offer',
    files:[{id:'f1',name:'verify.bin',size:5,status:'pending'}]});
  t.run(`window.checks=[];
    verifySha256=(blob,hash,isCurrent)=>new Promise((resolve,reject)=>window.checks.push({resolve,reject,isCurrent}));
    acceptFile(state.offers.get('sender:verify-offer'),state.offers.get('sender:verify-offer').files[0])`);
  const startCheck = async (value) => {
    const p = t.run(`receiveChannel(state.peers.get('sender'),JSON.stringify({
      kind:'file-start',offerId:'verify-offer',fileId:'f1',size:5}))`);
    await p;
    t.run(`{const bytes=new ArrayBuffer(5);new Uint8Array(bytes).fill(${value});
      handleBinary(state.peers.get('sender'),bytes);}`);
    // Returning the promise from an async helper would await the held digest.
    return {completion:t.run(`receiveChannel(state.peers.get('sender'),JSON.stringify({
      kind:'file-end',offerId:'verify-offer',fileId:'f1',sha256:'a'.repeat(64)}))`)};
  };
  return {t,startCheck};
}

for (const oldOutcome of ['success','error']) {
  test(`old checksum ${oldOutcome} cannot complete or fail a retried receive`, async () => {
    const {t,startCheck}=await pendingChecksumHarness();
    const old=await startCheck(65);
    const job=t.state.active;
    assert.equal(job.status,'校验中');
    assert.equal(t.run('window.checks[0].isCurrent()'),true);
    t.run('cancelJob(state.active)');
    assert.equal(t.run('window.checks[0].isCurrent()'),false);
    assert.equal(job.status,'已取消');
    t.run('retryJob(state.jobs[0])');
    const next=await startCheck(66);
    assert.equal(t.state.active,job,'retry intentionally reuses the same job object');
    assert.equal(t.run('window.checks[0].isCurrent()'),false);
    assert.equal(t.run('window.checks[1].isCurrent()'),true);
    assert.equal(job.status,'校验中');
    if(oldOutcome==='success') t.run('window.checks[0].resolve(true)');
    else t.run("window.checks[0].reject(new Error('old digest error'))");
    await old.completion;
    assert.equal(t.state.active,job,'old verification cannot finish current attempt');
    assert.equal(job.status,'校验中');
    assert.equal(t.savedBlobs.length,0,'old bytes must never acquire a Save URL');
    t.run('window.checks[1].resolve(true)');
    await next.completion;
    assert.equal(job.status,'校验通过，点击保存');
    assert.equal(t.savedBlobs.length,1);
    assert.equal(await t.savedBlobs[0].text(),'BBBBB');
  });
}

test('checksum processing releases accumulated chunks and explicit Leave clears pending receive resources', async () => {
  const {t,startCheck}=await pendingChecksumHarness();
  const pending=await startCheck(65);
  const active=t.state.active;
  assert.equal(active.status,'校验中');
  assert.equal(active.chunks.length,0,'once Blob exists, job must no longer retain the chunk list');
  const watchdog=active.timer;
  const waiting={status:'恢复传输受阻',recovering:true,
    chunks:[new ArrayBuffer(4)],handoffRetryTimer:t.run('setTimeout(()=>{},1000)')};
  const retryTimer=waiting.handoffRetryTimer;
  const completed={status:'校验通过，点击保存',chunks:[],blob:new Blob(['saved']),
    url:'blob:cached'};
  t.state.jobs.push(waiting,completed);
  t.run('leaveRoomLocally()');
  assert.equal(t.run('window.checks[0].isCurrent()'),false);
  assert.equal(t.state.jobs.length,0);
  assert.equal(t.state.active,null);
  assert.equal(t.timers.has(watchdog),false);
  assert.equal(t.timers.has(retryTimer),false);
  assert.equal(active.timer,null);
  assert.equal(waiting.handoffRetryTimer,null);
  assert.equal(waiting.chunks.length,0);
  assert.equal(completed.blob,null);
  assert.equal(completed.url,null);
  assert.deepEqual(t.revokedUrls,['blob:cached']);
  t.run('window.checks[0].resolve(true)');
  await pending.completion;
  assert.equal(t.savedBlobs.length,0,'leave must prevent a late Save link');
});

test('sender acknowledges cancellation even if its transfer already finished', async () => {
  const t=await linkedFilePeers();
  t.b.channel.send(JSON.stringify({kind:'cancel-file',fileId:'f1'}));
  await flushUntil(()=>t.senderMessages.some(x=>typeof x==='string' &&
    JSON.parse(x).kind==='file-canceled'));
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.cancelAcksSent'),1);
  await flushUntil(()=>t.receiver.run('diagnosticsSnapshot().peers[0].transfer.cancelAcksReceived')===1);
});

test('a retry before the sender completes its previous file gets an explicit busy error', async () => {
  const t=await linkedFilePeers();
  const source=new Blob(['hello']);
  t.sender.state.outbound.set('offer-a',new Map([['f1',source]]));
  t.a.sending.set('f1',{cancelled:true,cancel(){}});
  t.b.channel.send(JSON.stringify({kind:'request-file',offerId:'offer-a',fileId:'f1'}));
  await flushUntil(()=>t.senderMessages.some(x=>typeof x==='string' &&
    JSON.parse(x).kind==='file-error'));
  assert.match(JSON.parse(t.senderMessages.find(x=>typeof x==='string' &&
    JSON.parse(x).kind==='file-error')).message,/上一笔传输尚未结束/);
});
test('distinct ordinary files cannot interleave on one outgoing channel', async()=>{
  const t=await linkedFilePeers();
  let release;
  const first={size:5,slice(){return {arrayBuffer:()=>new Promise(resolve=>{release=resolve;})};}};
  const second=new Blob(['world']);
  t.sender.state.outbound.set('offer-a',new Map([['f1',first],['f2',second]]));
  t.b.channel.send(JSON.stringify({kind:'request-file',offerId:'offer-a',fileId:'f1'}));
  await flushUntil(()=>typeof release==='function');
  t.b.channel.send(JSON.stringify({kind:'request-file',offerId:'offer-a',fileId:'f2'}));
  await flushUntil(()=>t.senderMessages.some(x=>typeof x==='string' && JSON.parse(x).kind==='file-error'));
  const controls=t.senderMessages.filter(x=>typeof x==='string').map(JSON.parse);
  assert.equal(controls.filter(x=>x.kind==='file-start').length,1);
  assert.equal(controls.find(x=>x.kind==='file-error').fileId,'f2');
  assert.match(controls.find(x=>x.kind==='file-error').message,/上一笔传输尚未结束/);
  assert.equal(t.a.sending.size,1);
  t.a.sending.get('f1').cancel();
  release(new Uint8Array(5).buffer);
  await flushUntil(()=>t.a.sending.size===0);
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,0);
});

test('ignored ordinary frames are classified without revealing file metadata',async()=>{
  const t=await linkedFilePeers();
  const count=()=>t.receiver.run('diagnosticsSnapshot().peers[0].transfer');
  t.receiver.run("handleBinary(state.peers.get('sender'),new ArrayBuffer(2))");
  t.b.ready=false;
  t.receiver.run("handleBinary(state.peers.get('sender'),new ArrayBuffer(2))");
  t.b.ready=true;
  assert.equal(count().binaryIgnored,2);
  assert.equal(count().binaryIgnoredReasons.noActiveJob,1);
  assert.equal(count().binaryIgnoredReasons.notReady,1);
  assert.equal(t.receiver.run("receiveFailureCode({status:'失败：设备连接中断'})"),'transport-interrupted');
  assert.equal(t.receiver.run("receiveFailureCode({status:'失败：数据块超过允许大小'})"),'invalid-chunk');
});

test('checksum failure quarantines corrupted bytes, then retry succeeds with original payload', async () => {
  let corruption=true;
  const t=await linkedFilePeers({tamperBinary:data=>corruption && data instanceof ArrayBuffer});
  const source=new Blob(['Original protected bytes']);
  t.sender.state.outbound.set('offer-a',new Map([['f1',source]]));
  t.receiver.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',
    files:[{id:'f1',name:'payload.txt',size:source.size,status:'pending'}]});
  t.receiver.run('acceptFile(state.offers.get("sender:offer-a"), state.offers.get("sender:offer-a").files[0])');
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('SHA-256 校验失败'));
  assert.equal(t.receiver.state.jobs[0].url,null,'corrupted download must never be exposed');
  assert.equal(t.receiver.savedBlobs.length,0);
  corruption=false;
  t.receiver.run('retryJob(state.jobs[0])');
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存');
  assert.equal(t.receiver.savedBlobs.length,1);
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(source));
});

test('large receive rejects corrupted bytes, releases hash, then retries from byte zero', async () => {
  let corrupt=true;
  const t=await linkedFilePeers({captureBinary:false,compactDom:true,
    tamperBinary:data=>corrupt && data instanceof ArrayBuffer});
  const source=new Blob([new Uint8Array(WEBCRYPTO_BLOB_LIMIT+19).fill(83)]);
  t.sender.state.outbound.set('offer-large',new Map([['f1',source]]));
  t.receiver.state.offers.set('sender:offer-large',{peerId:'sender',offerId:'offer-large',
    files:[{id:'f1',name:'large.bin',size:source.size,status:'pending'}]});
  t.receiver.run("verifySha256=async()=>{throw Error('no second pass')}; acceptFile(state.offers.get('sender:offer-large'),state.offers.get('sender:offer-large').files[0])");
  await flushUntil(()=>t.receiver.state.jobs[0]?.status.includes('SHA-256 校验失败'),20000);
  const job=t.receiver.state.jobs[0];
  assert.equal(job.url,null);
  assert.equal(job.receiveHash,null);
  assert.equal(job.chunks.length,0);
  assert.equal(t.receiver.savedBlobs.length,0);
  corrupt=false;
  t.receiver.run('retryJob(state.jobs[0])');
  await flushUntil(()=>job.status==='校验通过，点击保存',20000);
  assert.equal(job.receiveHash,null);
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(source));
});

test('ordinary receive segments only above the 8 MiB threshold',()=>{
  for(const extra of [0,1]){
    const t=harness({realChecksum:true,compactDom:true});
    t.run(`state.code='5832';
      state.peers.set('sender',{id:'sender',name:'Phone',ready:true,channel:{readyState:'open',send(){}}});
      state.active={peerId:'sender',offerId:'offer',fileId:'f',name:'boundary.bin',
        size:WEBCRYPTO_BLOB_LIMIT+${extra},received:0,status:'传输中',chunks:[],resumeEligible:true,
        receiveHash:${extra ? 'createIncrementalSha256()' : 'null'}};
      state.jobs=[state.active];
      for(let i=0;i<64;i++)handleBinary(state.peers.get('sender'),new ArrayBuffer(16384));`);
    const job=t.state.active;
    assert.equal(job.received,1024*1024);
    assert.equal(job.chunks.length,extra ? 1 : 64);
    assert.equal(extra ? job.chunks[0].size : job.chunks[0].byteLength,extra ? 1024*1024 : 16384);
    assert.equal(t.run('canRetainReceivePrefix(state.active)'),true);
  }
});

test('segment allocation failure drops all parts and waits for sender cancellation',async()=>{
  const t=harness({realChecksum:true,compactDom:true});
  t.run(`state.code='5832';window.sent=[];
    state.peers.set('sender',{id:'sender',name:'Phone',ready:true,channel:{readyState:'open',
      send:x=>window.sent.push(JSON.parse(x))}});
    state.active={peerId:'sender',offerId:'offer',fileId:'f',name:'large.bin',size:WEBCRYPTO_BLOB_LIMIT+1,
      received:0,status:'传输中',chunks:[],resumeEligible:true,receiveHash:createIncrementalSha256()};
    state.jobs=[state.active];
    for(let i=0;i<127;i++)handleBinary(state.peers.get('sender'),new ArrayBuffer(16384));
    Blob=class {constructor(){throw Error('unavailable');}};
    handleBinary(state.peers.get('sender'),new ArrayBuffer(16384));
    handleBinary(state.peers.get('sender'),new ArrayBuffer(16384));`);
  const job=t.state.active;
  assert.equal(job.status,'正在取消');
  assert.equal(job.received,127*16384);
  assert.equal(job.chunks.length,0);
  assert.equal(job.receiveHash,null);
  assert.equal(t.run("window.sent.filter(m=>m.kind==='cancel-file').length"),1);
  await t.run("receiveChannel(state.peers.get('sender'),JSON.stringify({kind:'file-canceled',fileId:'f'}))");
  assert.equal(t.state.active,null);
  assert.equal(t.savedBlobs.length,0);
});

test('large receive cancellation and signal recovery discard incremental state', async () => {
  const t=harness({realChecksum:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Desktop",true,"gen-sender")');
  const peer=t.state.peers.get('sender');peer.ready=true;peer.channel.readyState='open';
  const size=WEBCRYPTO_BLOB_LIMIT+19;
  t.state.offers.set('sender:offer-large',{peerId:'sender',offerId:'offer-large',
    files:[{id:'f1',name:'large.bin',size,status:'pending'}]});
  t.run("acceptFile(state.offers.get('sender:offer-large'),state.offers.get('sender:offer-large').files[0])");
  const job=t.state.active;
  const start=()=>t.run(`receiveChannel(state.peers.get('sender'),JSON.stringify({kind:'file-start',offerId:'offer-large',fileId:'f1',size:${size}}))`);
  await start();
  const firstHash=job.receiveHash;
  assert.ok(firstHash);
  t.run("for(let i=0;i<127;i++)handleBinary(state.peers.get('sender'),new ArrayBuffer(16384))");
  assert.equal(job.chunks.length,64);
  assert.equal(job.chunks[0].size,1024*1024);
  assert.equal(job.chunks.filter(c=>c instanceof ArrayBuffer).length,63);
  t.run('cancelJob(state.active)');
  assert.equal(job.receiveHash,null);
  assert.equal(job.chunks.length,0);
  await t.run("receiveChannel(state.peers.get('sender'),JSON.stringify({kind:'file-canceled',fileId:'f1'}))");
  assert.equal(job.status,'已取消');
  t.run('retryJob(state.jobs[0])');
  await start();
  assert.ok(job.receiveHash);
  assert.notEqual(job.receiveHash,firstHash);
  assert.equal(job.received,0);
  t.run("handleBinary(state.peers.get('sender'),new ArrayBuffer(16384)); suspendReceivesForSignalRecovery()");
  assert.equal(job.receiveHash,null);
  assert.equal(job.chunks.length,0);
  assert.equal(job.received,0);
  assert.equal(job.recovering,true);
  assert.equal(t.state.active,null);
});

test('retry of a withdrawn file is rejected when its offer still has other files', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Desktop",true,"gen-sender")');
  const p=t.state.peers.get('sender');
  p.ready=true; p.channel.readyState='open';
  const sent=[];
  p.channel.send=data=>sent.push(JSON.parse(data));
  t.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',files:[
    {id:'f1',name:'withdrawn.txt',size:5,status:'pending'},
    {id:'f2',name:'still-present.txt',size:5,status:'pending'}]});
  t.run('acceptFile(state.offers.get("sender:offer-a"), state.offers.get("sender:offer-a").files[0])');
  t.run('failActive("模拟失败")');
  t.run('withdrawPeerFile("sender","offer-a","f1")');
  assert.equal(t.state.offers.get('sender:offer-a').files.length,1);
  assert.equal(t.state.jobs[0].status,'已撤回','withdrawal removes stale retry action');
  t.run('state.jobs[0].status="失败：模拟失败"');
  t.run('retryJob(state.jobs[0])');
  assert.equal(t.state.jobs[0].status,'已撤回','stale retry cannot queue a withdrawn file');
  assert.equal(t.state.active,null);
  assert.equal(t.state.queue.length,0);
  assert.equal(sent.length,1,'do not send another request for a withdrawn file');
});

test('manual retry cannot substitute a changed file with the same offer and file IDs', async () => {
  for (const changed of [{name:'replacement.txt',size:5},{name:'original.txt',size:6}]) {
    const t=harness();
    t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
    await join(t,t.FakeWebSocket.sockets[0]);
    await t.run('createPeer("sender","Desktop",true,"gen-sender")');
    const peer=t.state.peers.get('sender');
    peer.ready=true;peer.channel.readyState='open';
    const sent=[];
    peer.channel.send=data=>sent.push(JSON.parse(data));
    const original={id:'f1',name:'original.txt',size:5};
    const catalog=file=>JSON.stringify({kind:'file-list',offerId:'offer-a',files:[file]});
    await t.run('receiveChannel(state.peers.get("sender"),'+JSON.stringify(catalog(original))+')');
    t.run('acceptFile(state.offers.get("sender:offer-a"),state.offers.get("sender:offer-a").files[0]);failActive("模拟失败")');
    const job=t.state.jobs[0];
    assert.equal(sent.filter(x=>x.kind==='request-file').length,1);
    // Recovery can replace the catalog while retaining failed receive records.
    t.state.offers.delete('sender:offer-a');
    await t.run('receiveChannel(state.peers.get("sender"),'+JSON.stringify(catalog({id:'f1',...changed}))+')');
    t.run('retryJob(state.jobs[0])');
    assert.equal(job.status,'已撤回');
    assert.equal(t.state.active,null);
    assert.equal(t.state.queue.length,0);
    assert.equal(sent.filter(x=>x.kind==='request-file').length,1);
    // The new source remains available, but needs a new explicit receive.
    t.run('clearReceiveRecord(state.jobs[0])');
    assert.equal(t.state.jobs.length,0);
    assert.equal(t.state.offers.get('sender:offer-a').files[0].status,'pending');
    t.run('acceptFile(state.offers.get("sender:offer-a"),state.offers.get("sender:offer-a").files[0])');
    assert.equal(t.state.active.name,changed.name);
    assert.equal(t.state.active.size,changed.size);
    assert.equal(sent.filter(x=>x.kind==='request-file').length,2);
  }
});

test('file request acknowledges promptly then transfers a small file over the private channel', async () => {
  const sender=harness();
  const receiver=harness();
  sender.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  receiver.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(sender,sender.FakeWebSocket.sockets[0]);
  await join(receiver,receiver.FakeWebSocket.sockets[0]);

  await sender.run('createPeer("receiver","Phone",true,"generation-r",4)');
  await receiver.run('createPeer("sender","Desktop",false,"generation-s",4)');
  const a=sender.state.peers.get('receiver');
  const b=receiver.state.peers.get('sender');
  const inbound={
    label:'room-files',ordered:true,readyState:'open',bufferedAmount:0,send() {},
  };
  b.pc.ondatachannel({channel:inbound});
  a.channel.readyState='open';
  a.channel.bufferedAmount=0;
  a.ready=true; b.ready=true;
  a.verified=true; b.verified=true;
  a.pc.connectionState='connected'; b.pc.connectionState='connected';
  a.pc.iceConnectionState='connected'; b.pc.iceConnectionState='connected';
  const fromSender=[],fromReceiver=[];
  a.channel.send=data=>{
    fromSender.push(data);
    setImmediate(()=>inbound.onmessage({data}));
  };
  inbound.send=data=>{
    fromReceiver.push(data);
    setImmediate(()=>a.channel.onmessage({data}));
  };
  const file=new Blob(['hello'],{type:'text/plain'});
  sender.state.outbound.set('offer-1',new Map([['file-1',file]]));
  receiver.state.offers.set('sender:offer-1',{
    peerId:'sender',offerId:'offer-1',
    files:[{id:'file-1',name:'hello.txt',size:5,status:'pending'}],
  });
  receiver.run('acceptFile(state.offers.get("sender:offer-1"), state.offers.get("sender:offer-1").files[0])');
  for(let i=0;i<15 && receiver.state.jobs[0].status!=='校验通过，点击保存';i++)
    await new Promise(resolve=>setImmediate(resolve));

  assert.equal(receiver.state.jobs[0].status,'校验通过，点击保存');
  assert.equal(receiver.state.jobs[0].received,5);
  assert.equal(receiver.state.jobs[0].url,'blob:test-file');
  const sentKinds=fromSender.filter(x=>typeof x==='string').map(x=>JSON.parse(x).kind);
  assert.deepEqual(sentKinds,['file-request-ack','file-start','file-end']);
  assert.deepEqual(fromReceiver.filter(x=>typeof x==='string').map(x=>JSON.parse(x).kind),['request-file']);
  const sendDiag=sender.run('diagnosticsSnapshot().peers[0].transfer');
  const receiveDiag=receiver.run('diagnosticsSnapshot().peers[0].transfer');
  assert.equal(sendDiag.requestsReceived,1);
  assert.equal(sendDiag.acksSent,1);
  assert.equal(sendDiag.startsSent,1);
  assert.equal(receiveDiag.requestsSent,1);
  assert.equal(receiveDiag.acksReceived,1);
  assert.equal(receiveDiag.startsReceived,1);
  assert.equal(receiveDiag.errorsReceived,0);
  assert.ok(!JSON.stringify(receiveDiag).includes('hello.txt'),'ordinary counters never reveal filenames');
});

test('receiver distinguishes sender acknowledgement from file-start timeout', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Desktop",true,"gen-sender")');
  const peer=t.state.peers.get('sender');
  peer.ready=true; peer.channel.readyState='open';
  const sent=[];
  peer.channel.send=data=>sent.push(JSON.parse(data));
  t.state.offers.set('sender:offer-1',{
    peerId:'sender',offerId:'offer-1',
    files:[{id:'file-1',name:'hello.txt',size:5,status:'pending'}],
  });
  t.run('acceptFile(state.offers.get("sender:offer-1"), state.offers.get("sender:offer-1").files[0])');
  assert.equal(t.state.active.status,'等待发送端');
  assert.equal(t.timers.get(t.state.active.timer).ms,20000);
  assert.equal(sent[0].kind,'request-file');

  peer.channel.onmessage({data:JSON.stringify({kind:'file-request-ack',offerId:'offer-1',fileId:'file-1'})});
  assert.equal(t.state.active.status,'发送端已响应，等待文件启动');
  assert.equal(t.timers.get(t.state.active.timer).ms,20000);
  assert.equal(t.run('diagnosticsSnapshot().peers[0].transfer.acksReceived'),1);
  const timer=t.timers.get(t.state.active.timer);
  t.timers.delete(t.state.active.timer);
  timer.cb();
  assert.match(t.state.jobs[0].status,/发送端已响应，但未开始发送/);
});

test('failed control-channel send returns an immediate failure instead of waiting for a timeout', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Desktop",true,"gen-sender")');
  const peer=t.state.peers.get('sender');
  peer.ready=true; peer.channel.readyState='open';
  peer.channel.send=()=>{throw new Error('transport send failure');};
  t.state.offers.set('sender:offer-1',{
    peerId:'sender',offerId:'offer-1',
    files:[{id:'file-1',name:'hello.txt',size:5,status:'pending'}],
  });
  t.run('acceptFile(state.offers.get("sender:offer-1"), state.offers.get("sender:offer-1").files[0])');
  assert.match(t.state.jobs[0].status,/文件请求发送失败/);
  assert.equal(t.run('diagnosticsSnapshot().peers[0].transfer.sendErrors'),1);
});

test('ordinary diagnostics distinguish new room, existing-room join and authenticated resume', async () => {
  const makeWelcome = (id,created) => JSON.stringify({
    type:'welcome',code:'5832',id,token:'local-token',generation:'gen-1',
    name:'Amber Fox',peers:[],created,
  });
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const ws=t.FakeWebSocket.sockets[0];
  ws.open();
  await t.run(`handleServer(${makeWelcome('local-id',true)})`);
  assert.equal(t.run('diagnosticsSnapshot().roomEntry'),'created');
  await t.run(`handleServer(${makeWelcome('local-id',false)})`);
  assert.equal(t.run('diagnosticsSnapshot().roomEntry'),'resumed');
  await t.run(`handleServer(${makeWelcome('new-id',false)})`);
  assert.equal(t.run('diagnosticsSnapshot().roomEntry'),'joined');
  await t.run(`handleServer(${makeWelcome('newer-id',true)})`);
  assert.equal(t.run('diagnosticsSnapshot().roomEntry'),'created');
  const diagnostic=JSON.stringify(t.run('diagnosticsSnapshot()'));
  assert.ok(!diagnostic.includes('local-token'));
  assert.ok(!diagnostic.includes('5832'));
});

test('unexpected disconnect can create same-code room with new identity and retained local files', async () => {
  const t = harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const ws1 = t.FakeWebSocket.sockets[0];
  await join(t, ws1);
  t.state.ownOffers.push({offerId:'offer-1', files:[{id:'f1',name:'note.txt',size:4}]});
  const file = {size:4};
  t.state.outbound.set('offer-1', new Map([['f1',file]]));
  const queued = {name:'queued.txt',size:5,received:0,status:'排队中',chunks:[]};
  t.state.queue.push(queued);
  t.state.jobs.push(queued);
  ws1.close();

  assert.equal(t.state.ws,null);
  assert.equal(t.state.code,'5832');
  assert.equal(t.state.ownOffers.length,1);
  assert.equal(t.state.outbound.get('offer-1').get('f1'),file);
  assert.equal(t.state.queue.length,0);
  assert.match(queued.status,/失败/);
  assert.equal(t.elements.get('room-screen').hidden,false);
  assert.equal(t.elements.get('connection-status').textContent,'正在恢复连接');

  assert.equal([...t.transportTimers.values()][0].ms,1000);
  fireNextTimer(t);
  assert.equal(t.FakeWebSocket.sockets.length,2);
  const ws2=t.FakeWebSocket.sockets[1];
  ws2.open();
  assert.equal(ws2.sent[0].code,'5832');
  assert.equal(ws2.sent[0].id,'local-id');
  assert.equal(ws2.sent[0].token,'local-token');
  // If this was the only online room member, the server immediately closed
  // the room; reconnection creates a fresh same-code room with a new identity.
  await t.run('handleServer({type:"welcome",code:"5832",id:"new-id",token:"new-token",generation:"gen-2",name:"Amber Fox",peers:[],created:true})');
  assert.equal(t.state.generation,'gen-2');
  assert.equal(t.state.id,'new-id');
  assert.equal(t.state.token,'new-token');
  assert.equal(t.run('diagnosticsSnapshot().roomEntry'),'created');
  assert.equal(t.elements.get('feedback').textContent, '');
  assert.match(t.elements.get('toast-message').textContent,/建立新连接/);
  assert.equal(t.state.ownOffers.length,1);
  assert.equal(t.state.outbound.get('offer-1').get('f1'),file);
  assert.equal(t.transportTimers.size,0);
  ws2.close();
  assert.equal([...t.transportTimers.values()][0].ms,1000,'successful welcome resets backoff');
});

test('failed reconnects back off and manual exit prevents retries', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const first=t.FakeWebSocket.sockets[0];
  await join(t, first);
  first.close();
  for (const delay of [1000,2000,4000,8000,15000,15000]) {
    const [job] = [...t.transportTimers.values()];
    assert.equal(job?.ms,delay);
    fireNextTimer(t);
    t.FakeWebSocket.sockets.at(-1).close();
  }
  assert.equal(t.transportTimers.size,1);
  t.run('document.getElementById("leave-room").onclick()');
  assert.equal(t.transportTimers.size,0);
  assert.equal(t.state.code,'');
  assert.equal(t.state.leaving,true);
});

test('invalid initial room entry fails without reconnecting', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const ws=t.FakeWebSocket.sockets[0];
  ws.open();
  await t.run('handleServer({type:"error",message:"房间在线设备已达到上限"})');
  assert.equal(ws.readyState,t.FakeWebSocket.CLOSED);
  assert.equal(t.transportTimers.size,0);
  assert.equal(t.state.code,'');
});

test('temporary room-entry rejection during recovery continues backoff', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const first=t.FakeWebSocket.sockets[0];
  await join(t,first);
  first.close();
  fireNextTimer(t);
  const retry=t.FakeWebSocket.sockets[1];
  retry.open();
  await t.run('handleServer({type:"error",message:"请求过于频繁，请稍后重试"})');
  assert.equal(retry.readyState,t.FakeWebSocket.CLOSED);
  assert.equal(t.state.code,'5832');
  assert.equal(t.transportTimers.size,1);
  assert.equal([...t.transportTimers.values()][0].ms,2000);
});

test('cumulative connection timing survives retries and freezes only when P2P is ready', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer")');
  const first=t.state.peers.get('other');
  const initial=Date.now()-42000;
  first.firstAttemptStartedAt=initial;
  assert.equal(t.run('diagnosticsSnapshot().peers[0].timeToReadySeconds'),null);

  fireNextTimer(t);
  await new Promise(resolve=>setImmediate(resolve));
  const second=t.state.peers.get('other');
  assert.equal(second.attempt,2);
  assert.equal(second.firstAttemptStartedAt,initial);
  fireNextTimer(t);
  await new Promise(resolve=>setImmediate(resolve));
  const reversed=t.state.peers.get('other');
  assert.equal(reversed.attempt,3);
  assert.equal(reversed.firstAttemptStartedAt,initial,'reversing offerer must not reset total setup time');

  reversed.pc.connectionState='connected';
  reversed.pc.iceConnectionState='connected';
  const channel={
    label:'room-files',ordered:true,readyState:'open',sent:[],
    send(data){this.sent.push(JSON.parse(data));},
  };
  reversed.pc.ondatachannel({channel});
  await channel.onopen();
  assert.equal(reversed.verified,true);
  assert.equal(reversed.readyAt,null,'a local ready without reciprocal ready is not complete');
  channel.onmessage({data:JSON.stringify({kind:'ready'})});
  assert.equal(reversed.ready,true);
  assert.ok(reversed.readyAt>=initial);
  const diagnostics=t.run('diagnosticsSnapshot().peers[0]');
  assert.equal(diagnostics.attempt,3);
  assert.ok(diagnostics.elapsedSeconds<15,'current attempt timer is short');
  assert.ok(diagnostics.setupElapsedSeconds>=42,'total spans all three ICE attempts');
  assert.equal(diagnostics.setupElapsedSeconds,diagnostics.timeToReadySeconds);
  assert.equal(t.transportTimers.size,0,'ready clears stale ICE retry timers');

  // Rebuilding a previously ready peer is a fresh measurement, not a
  // continuation of the previous connection's setup time.
  await t.run('createPeer("other","Sky Deer",true,"gen-peer",1,true)');
  const fresh=t.state.peers.get('other');
  assert.equal(fresh.readyAt,null);
  assert.ok(fresh.firstAttemptStartedAt>initial);
  const freshDiagnostics=t.run('diagnosticsSnapshot().peers[0]');
  assert.equal(freshDiagnostics.timeToReadySeconds,null);
  assert.ok(freshDiagnostics.setupElapsedSeconds<10);
});

test('normal diagnostics retain all four bounded ICE attempts and final exhaustion', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer")');

  const original=t.state.peers.get('other');
  original.pc.iceConnectionState='failed';
  original.pc.oniceconnectionstatechange();
  assert.equal(t.transportTimers.size,1);
  fireNextTimer(t);
  await new Promise(resolve=>setImmediate(resolve));

  const second=t.state.peers.get('other');
  assert.equal(second.attempt,2);
  assert.equal(second.attemptHistory.length,1);
  assert.equal(second.attemptHistory[0].retryTrigger,'ice-failed');
  assert.equal(second.attemptHistory[0].role,'offerer');
  assert.equal(second.attemptHistory[0].ice,'failed');

  second.pc.iceConnectionState='checking';
  fireNextTimer(t);
  await new Promise(resolve=>setImmediate(resolve));
  const third=t.state.peers.get('other');
  assert.equal(third.attempt,3);
  assert.equal(third.attemptHistory.length,2);
  assert.equal(third.attemptHistory[1].retryTrigger,'timeout');

  await t.run('handleSignal("other","gen-peer",{type:"offer",attempt:3,sdp:"v=0\\r\\nc=IN IP4 192.168.9.2"})');
  fireNextTimer(t);
  assert.deepEqual(socket.sent.at(-1).signal,{type:'retry',attempt:3});
  await t.run('handleSignal("other","gen-peer",{type:"offer",attempt:4,sdp:"v=0\\r\\nc=IN IP4 192.168.9.3"})');
  const fourth=t.state.peers.get('other');
  assert.equal(fourth.attemptHistory.length,3);
  assert.equal(fourth.attemptHistory[2].role,'answerer');
  assert.equal(fourth.attempt,4);
  fireNextTimer(t);

  const diag=t.run('diagnosticsSnapshot().peers[0]');
  assert.equal(diag.iceAttempts.length,4,'one entry per attempt; never unbounded');
  assert.deepEqual(Array.from(diag.iceAttempts,x=>x.attempt),[1,2,3,4]);
  assert.deepEqual(Array.from(diag.iceAttempts,x=>x.role),['offerer','offerer','answerer','answerer']);
  assert.equal(diag.iceAttempts[3].outcome,'exhausted');
  assert.equal(diag.iceAttempts[3].retryTrigger,'timeout');
  assert.equal(diag.timeToReadySeconds,null);
  assert.equal(diag.canTransfer,false);
  assert.ok(diag.iceAttempts.every(x=>x.durationSeconds>=0 && typeof x.durationSeconds==='number'));
  const raw=JSON.stringify(diag.iceAttempts);
  assert.ok(!raw.includes('192.168.'),'redacted attempt history must not include IPs/SDP');
  assert.ok(!raw.includes('5832'),'redacted attempt history must not include room codes');
  assert.ok(!raw.includes('Sky Deer'),'redacted attempt history must not include device names');
});

test('successful reversed attempt is retained as ready without a false exhausted outcome', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer")');
  fireNextTimer(t);
  await new Promise(resolve=>setImmediate(resolve));
  fireNextTimer(t);
  await new Promise(resolve=>setImmediate(resolve));
  const reversed=t.state.peers.get('other');
  reversed.pc.connectionState='connected';
  reversed.pc.iceConnectionState='connected';
  const channel={label:'room-files',ordered:true,readyState:'open',
    send(){}};
  reversed.pc.ondatachannel({channel});
  await channel.onopen();
  channel.onmessage({data:JSON.stringify({kind:'ready'})});
  const diag=t.run('diagnosticsSnapshot().peers[0]');
  assert.equal(diag.iceAttempts.length,3);
  assert.equal(diag.iceAttempts[2].role,'answerer');
  assert.equal(diag.iceAttempts[2].outcome,'ready');
  assert.equal(diag.iceAttempts[2].ice,'connected');
  assert.ok(diag.timeToReadySeconds!==null);
  assert.equal(diag.canTransfer,true);
});

test('two original-offerer failures reverse at attempt 3, with one final reversed retry', async () => {
  const t = harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket = t.FakeWebSocket.sockets[0];
  await join(t, socket);
  await t.run('createPeer("other", "Sky Deer", true, "gen-peer")');
  assert.equal(t.state.peers.get('other').attempt,1);
  assert.deepEqual(socket.sent.at(-1).signal,{type:'offer',attempt:1,sdp:'offer-sdp'});
  assert.equal([...t.transportTimers.values()][0].ms,15000);

  fireNextTimer(t);
  await new Promise(resolve => setImmediate(resolve));
  const peer2=t.state.peers.get('other');
  assert.equal(peer2.attempt,2);
  assert.equal(peer2.initiator,true);
  assert.equal(t.FakeRTCPeerConnection.instances[0].connectionState,'closed');
  await t.run('handleSignal("other","gen-peer",{type:"answer",attempt:1,sdp:"stale"})');
  await t.run('handleSignal("other","gen-peer",{type:"candidate",attempt:1,candidate:{candidate:"candidate:1 1 udp 1 192.168.1.2 7777 typ host"}})');
  assert.equal(peer2.pc.remoteDescription,null);
  assert.equal(peer2.pc.candidates.length,0);
  await t.run('handleSignal("other","gen-peer",{type:"answer",attempt:2,sdp:"fresh"})');
  assert.equal(peer2.pc.remoteDescription.sdp,'fresh');
  // The old-style retry for attempt 2 must not create an incorrect offerer 3.
  await t.run('handleSignal("other","gen-peer",{type:"retry",attempt:2})');
  assert.equal(t.state.peers.get('other'),peer2);

  fireNextTimer(t);
  await new Promise(resolve=>setImmediate(resolve));
  const reversed3=t.state.peers.get('other');
  assert.equal(reversed3.initiator,false,'original offerer swaps roles after two failures');
  assert.equal(reversed3.attempt,3);
  assert.equal(peer2.pc.connectionState,'closed');
  assert.deepEqual(socket.sent.at(-1).signal,{type:'retry',attempt:3});
  await t.run('handleSignal("other","gen-peer",{type:"candidate",attempt:2,candidate:{candidate:"candidate:1 1 udp 1 192.168.1.2 7777 typ host"}})');
  assert.equal(reversed3.pc.candidates.length,0,'stale candidates ignored after role swap');
  await t.run('handleSignal("other","gen-peer",{type:"offer",attempt:3,sdp:"reverse-offer"})');
  assert.equal(reversed3.stage,'answer-sent');

  // The reversed responder can request a retry of the reversed offerer.
  fireNextTimer(t);
  assert.deepEqual(socket.sent.at(-1).signal,{type:'retry',attempt:3});
  await t.run('handleSignal("other","gen-peer",{type:"offer",attempt:4,sdp:"reverse-retry-offer"})');
  const reversed4=t.state.peers.get('other');
  assert.notEqual(reversed4,reversed3);
  assert.equal(reversed4.initiator,false);
  assert.equal(reversed4.attempt,4);
  assert.equal(reversed3.pc.connectionState,'closed');
  assert.equal(reversed4.pc.remoteDescription.sdp,'reverse-retry-offer');
  assert.deepEqual(socket.sent.at(-1).signal,{type:'answer',attempt:4,sdp:'answer-sdp'});
  await t.run('handleSignal("other","gen-peer",{type:"candidate",attempt:3,candidate:{candidate:"candidate:1 1 udp 1 192.168.1.3 7778 typ host"}})');
  assert.equal(reversed4.pc.candidates.length,0,'stale reversed candidates ignored');

  const before=socket.sent.length;
  fireNextTimer(t);
  assert.equal(t.state.peers.get('other'),reversed4);
  assert.equal(socket.sent.length,before,'fourth attempt is the final bounded attempt');
  assert.match(reversed4.reason,/多次尝试未成功/);
});

test('responder requests a new offer after answer-sent hangs in ICE new', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  await t.run('handleServer({type:"peer-online",id:"other",name:"Sky Deer",generation:"gen-peer"})');
  const peer0=t.state.peers.get('other');
  assert.equal(peer0.attempt,0);
  await t.run('handleSignal("other","gen-peer",{type:"offer",attempt:1,sdp:"initial"})');
  const peer1=t.state.peers.get('other');
  assert.equal(peer1.stage,'answer-sent');
  assert.equal(peer1.attempt,1);
  assert.equal(peer1.pc.remoteDescription.sdp,'initial');
  assert.equal(socket.sent.at(-1).signal.attempt,1);

  fireNextTimer(t);
  const request=socket.sent.at(-1);
  assert.equal(request.signal.type,'retry');
  assert.equal(request.signal.attempt,1);
  assert.equal(t.state.peers.get('other'),peer1);

  await t.run('handleSignal("other","gen-peer",{type:"offer",attempt:2,sdp:"retry-offer"})');
  const peer2=t.state.peers.get('other');
  assert.notEqual(peer2,peer1);
  assert.equal(peer1.pc.connectionState,'closed');
  assert.equal(peer2.stage,'answer-sent');
  assert.equal(peer2.attempt,2);
  assert.equal(peer2.pc.remoteDescription.sdp,'retry-offer');
  await t.run('handleSignal("other","gen-peer",{type:"candidate",attempt:1,candidate:{candidate:"candidate:1 1 udp 1 192.168.1.2 4444 typ host"}})');
  assert.equal(peer2.pc.candidates.length,0);
  await t.run('handleSignal("other","gen-peer",{type:"candidate",attempt:2,candidate:{candidate:"candidate:1 1 udp 1 192.168.1.2 4444 typ host"}})');
  assert.equal(peer2.pc.candidates.length,1);
});

test('original answerer offers on attempt 3 and can retry that role once at attempt 4', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  await t.run('handleServer({type:"peer-online",id:"other",name:"Sky Deer",generation:"gen-peer"})');
  await t.run('handleSignal("other","gen-peer",{type:"offer",attempt:2,sdp:"old-offer"})');
  const original=t.state.peers.get('other');
  assert.equal(original.initiator,false);
  assert.equal(original.attempt,2);
  await t.run('handleSignal("other","gen-peer",{type:"retry",attempt:3})');
  const reversed3=t.state.peers.get('other');
  assert.equal(original.pc.connectionState,'closed');
  assert.equal(reversed3.initiator,true);
  assert.equal(reversed3.attempt,3);
  assert.deepEqual(socket.sent.at(-1).signal,{type:'offer',attempt:3,sdp:'offer-sdp'});
  await t.run('handleSignal("other","gen-peer",{type:"answer",attempt:2,sdp:"stale-answer"})');
  assert.equal(reversed3.pc.remoteDescription,null);
  await t.run('handleSignal("other","gen-peer",{type:"answer",attempt:3,sdp:"reverse-answer"})');
  assert.equal(reversed3.pc.remoteDescription.sdp,'reverse-answer');

  // A failed reversed offer retries in the same reversed direction, not a new role swap.
  fireNextTimer(t);
  await new Promise(resolve=>setImmediate(resolve));
  const reversed4=t.state.peers.get('other');
  assert.equal(reversed3.pc.connectionState,'closed');
  assert.equal(reversed4.initiator,true);
  assert.equal(reversed4.attempt,4);
  assert.deepEqual(socket.sent.at(-1).signal,{type:'offer',attempt:4,sdp:'offer-sdp'});
  await t.run('handleSignal("other","gen-peer",{type:"answer",attempt:3,sdp:"stale-reverse-answer"})');
  assert.equal(reversed4.pc.remoteDescription,null);
  await t.run('handleSignal("other","gen-peer",{type:"answer",attempt:4,sdp:"new-reverse-answer"})');
  assert.equal(reversed4.pc.remoteDescription.sdp,'new-reverse-answer');
  const before=socket.sent.length;
  fireNextTimer(t);
  assert.equal(t.state.peers.get('other'),reversed4);
  assert.equal(socket.sent.length,before,'no retry after attempt 4');
});

for (const oldAttempt of [1, 2]) {
  test(`same-generation reverse request supersedes stale ready attempt ${oldAttempt}`, async () => {
    const t = harness();
    t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
    const socket = t.FakeWebSocket.sockets[0];
    await join(t, socket);
    await t.run('handleServer({type:"peer-online",id:"other",name:"Sky Deer",generation:"gen-peer"})');
    await t.run(`handleSignal("other","gen-peer",{type:"offer",attempt:${oldAttempt},sdp:"old-offer"})`);
    const old = t.state.peers.get('other');
    old.pc.connectionState = 'connected';
    old.pc.iceConnectionState = 'connected';
    old.pc.ondatachannel({channel:{label:'room-files',ordered:true,readyState:'open',send(){}}});
    old.ready = true;
    old.verified = true;
    old.remoteReady = true;
    old.remoteHostPairVerified = true;
    // A stale generation must not be able to replace the ready peer.
    await t.run('handleSignal("other","stale-generation",{type:"retry",attempt:3})');
    assert.equal(t.state.peers.get('other'),old);
    // The original offerer has moved to attempt 3 and closed its previous
    // PC, but our local state still reports an open, ready older connection.
    await t.run('handleSignal("other","gen-peer",{type:"retry",attempt:3})');
    const reversed = t.state.peers.get('other');
    assert.notEqual(reversed,old);
    assert.equal(old.pc.connectionState,'closed');
    assert.equal(reversed.attempt,3);
    assert.equal(reversed.initiator,true);
    assert.equal(reversed.ready,false);
    assert.equal(reversed.verified,false);
    assert.equal(reversed.remoteHostPairVerified,false);
    assert.deepEqual(socket.sent.at(-1).signal,{type:'offer',attempt:3,sdp:'offer-sdp'});
    await t.run('handleSignal("other","gen-peer",{type:"retry",attempt:2})');
    await t.run('handleSignal("other","gen-peer",{type:"answer",attempt:2,sdp:"stale"})');
    assert.equal(t.state.peers.get('other'),reversed);
    assert.equal(reversed.pc.remoteDescription,null);
  });
}

test('healthy connected channel awaiting reciprocal ready never triggers reverse offer', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer",2)');
  const peer=t.state.peers.get('other');
  peer.channel.readyState='open';
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  const before=socket.sent.length;
  fireNextTimer(t);
  assert.equal(t.state.peers.get('other'),peer);
  assert.equal(socket.sent.length,before,'never swap when ICE transport is healthy');
});

test('healthy open DataChannel is not replaced when connection timer fires', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer")');
  const peer=t.state.peers.get('other');
  const initialPackets=socket.sent.length;
  peer.channel.readyState='open';
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  fireNextTimer(t);
  assert.equal(t.state.peers.get('other'),peer);
  assert.equal(peer.pc.connectionState,'connected');
  assert.equal(socket.sent.length,initialPackets);
});

test('disconnected ICE transport schedules a bounded early retry', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer")');
  const original=t.state.peers.get('other');
  original.pc.connectionState='disconnected';
  original.pc.onconnectionstatechange();
  assert.equal([...t.transportTimers.values()][0].ms,5000);
  fireNextTimer(t);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(t.state.peers.get('other').attempt,2);
  assert.equal(original.pc.connectionState,'closed');
});

test('disconnected RTC is rebuilt even when DataChannel still reports open', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer")');
  const peer=t.state.peers.get('other');
  peer.channel.readyState='open';
  peer.pc.connectionState='disconnected';
  peer.pc.onconnectionstatechange();
  assert.equal([...t.transportTimers.values()][0].ms,5000);
  fireNextTimer(t);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(t.state.peers.get('other').attempt,2);
  assert.equal(peer.pc.connectionState,'closed');
});

test('full debug mode prints raw credentials, SDP, candidate addresses and file names', async () => {
  const t = harness({debug: true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket = t.FakeWebSocket.sockets[0];
  await join(t, socket);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer")');
  await t.run('handleSignal("other","gen-peer",{type:"answer",attempt:1,sdp:"v=0\\r\\nc=IN IP4 10.12.34.56\\r\\n"})');
  await t.run('handleSignal("other","gen-peer",{type:"candidate",attempt:1,candidate:{candidate:"candidate:1 1 udp 1 192.168.9.4 7777 typ host"}})');
  await t.run('shareFiles([{name:"private-debug-file.txt",size:5,type:"text/plain",lastModified:42}])');
  const dump = JSON.stringify(t.debugMessages);
  assert.match(dump, /\[Samewave debug \+\d+ms\] room\.joined/);
  assert.ok(!dump.includes('LAN Room debug'));
  assert.match(dump, /room.joined/);
  assert.match(dump, /local-token/);
  assert.match(dump, /5832/);
  assert.match(dump, /offer-sdp/);
  assert.ok(dump.includes('10.12.34.56'));
  assert.ok(dump.includes('192.168.9.4'));
  assert.ok(dump.includes('private-debug-file.txt'));
});

test('default mode does not log room credentials or raw SDP', async () => {
  const t = harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket = t.FakeWebSocket.sockets[0];
  await join(t, socket);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer")');
  assert.equal(t.debugMessages.length, 0);
});

test('debug copy report includes SDP, room credentials and live ICE pair check counters', async () => {
  const t=harness({debug:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const ws=t.FakeWebSocket.sockets[0];
  await join(t,ws);
  await t.run('createPeer("phone","Phone",true,"gen-phone")');
  await t.run('handleSignal("phone","gen-phone",{type:"answer",attempt:1,sdp:"v=0\\r\\nc=IN IP4 10.12.34.56\\r\\n"})');
  await t.run('handleSignal("phone","gen-phone",{type:"candidate",attempt:1,candidate:{candidate:"candidate:1 1 udp 1 192.168.9.4 7777 typ host"}})');
  const peer=t.state.peers.get('phone');
  peer.pc.getStats=async()=>new Map([
    ['local-a',{type:'local-candidate',id:'local-a',candidateType:'host',address:'192.168.9.3',port:7000}],
    ['remote-a',{type:'remote-candidate',id:'remote-a',candidateType:'host',address:'192.168.9.4',port:7777}],
    ['pair-a',{type:'candidate-pair',id:'pair-a',localCandidateId:'local-a',remoteCandidateId:'remote-a',state:'in-progress',requestsSent:3,requestsReceived:0,responsesSent:0,responsesReceived:0}],
    ['transport-a',{type:'transport',id:'transport-a',selectedCandidatePairId:null}],
  ]);
  const report=await t.run('buildDiagnosticsReport()');
  assert.equal(report.fullDebug,true);
  assert.equal(report.room.code,'5832');
  assert.equal(report.room.token,'local-token');
  assert.equal(report.detailedPeers[0].acceptedCandidates,1);
  assert.equal(report.detailedPeers[0].rejectedCandidates,0);
  assert.equal(report.detailedPeers[0].iceSummary.candidatePairs[0].requestsSent,3);
  assert.equal(report.detailedPeers[0].iceSummary.candidatePairs[0].responsesReceived,0);
  assert.equal(report.detailedPeers[0].iceSummary.localCandidates[0].address,'192.168.9.3');
  assert.equal(report.detailedPeers[0].iceSummary.remoteCandidates[0].address,'192.168.9.4');
  assert.ok(JSON.stringify(report.events).includes('10.12.34.56'));
  assert.ok(JSON.stringify(report).includes('candidate:1 1 udp 1 192.168.9.4'));
});

test('ordinary copy diagnostics does not expose SDP, room token or ICE addresses', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const ws=t.FakeWebSocket.sockets[0];
  await join(t,ws);
  await t.run('createPeer("phone","Phone",true,"gen-phone")');
  const peer=t.state.peers.get('phone');
  peer.pc.getStats=async()=>new Map([
    ['local-a',{type:'local-candidate',id:'local-a',address:'192.168.9.3'}],
  ]);
  const report=await t.run('buildDiagnosticsReport()');
  const serialized=JSON.stringify(report);
  assert.equal(report.fullDebug,undefined);
  assert.equal(report.detailedPeers,undefined);
  assert.equal(report.events,undefined);
  assert.ok(!serialized.includes('local-token'));
  assert.ok(!serialized.includes('5832'));
  assert.ok(!serialized.includes('192.168.9.3'));
});

test('ordinary ICE diagnosis identifies suspected mDNS failure without exposing private data', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("phone","Phone",true,"gen-phone")');
  const peer=t.state.peers.get('phone');
  peer.acceptedCandidates=1;
  peer.remoteCandidateCount=1;
  peer.pc.iceConnectionState='failed';
  peer.pc.localDescription={
    type:'offer',sdp:'v=0\r\na=candidate:1 1 udp 123 local-secret.local 5222 typ host\r\n'
  };
  peer.pc.remoteDescription={
    type:'answer',sdp:'v=0\r\na=candidate:2 1 udp 123 remote-secret.local 6000 typ host\r\nc=IN IP4 10.1.2.3\r\n'
  };
  peer.pc.getStats=async()=>new Map([
    ['local',{type:'local-candidate',id:'local',candidateType:'host',address:'192.168.9.3'}],
    ['transport',{type:'transport',id:'transport'}],
  ]);
  const report=await t.run('buildDiagnosticsReport()');
  const diagnosis=report.peers[0].iceDiagnosis;
  assert.equal(diagnosis.code,'mdns-resolution-or-candidate-pair-suspected');
  assert.equal(diagnosis.remoteMdnsLines,1);
  assert.equal(diagnosis.candidatesAcceptedByApi,1);
  assert.equal(diagnosis.candidatePairsReported,0);
  const serialized=JSON.stringify(report);
  for(const sensitive of ['5832','local-token','Amber Fox','192.168.9.3','10.1.2.3','remote-secret.local','local-secret.local']) {
    assert.ok(!serialized.includes(sensitive), 'redacted report leaked: '+sensitive);
  }

  peer.pc.getStats=async()=>{throw Error('browser denied stats at 192.168.9.3');};
  const unavailable=await t.run('buildDiagnosticsReport()');
  assert.equal(unavailable.peers[0].iceDiagnosis.code,'stats-unavailable');
  assert.ok(!JSON.stringify(unavailable).includes('192.168.9.3'));
});

test('rejected remote ICE candidate is counted and propagated', async () => {
  const t=harness({debug:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("phone","Phone",true,"gen-phone")');
  const peer=t.state.peers.get('phone');
  await t.run('handleSignal("phone","gen-phone",{type:"answer",attempt:1,sdp:"remote-answer"})');
  peer.pc.addIceCandidate=async()=>{throw new Error('candidate was rejected');};
  await assert.rejects(
    t.run('handleSignal("phone","gen-phone",{type:"candidate",attempt:1,candidate:{candidate:"candidate:1 1 udp 1 192.168.9.4 7777 typ host"}})'),
    /candidate was rejected/
  );
  const report=await t.run('buildDiagnosticsReport()');
  assert.equal(report.detailedPeers[0].acceptedCandidates,0);
  assert.equal(report.detailedPeers[0].rejectedCandidates,1);
  assert.ok(report.events.some(item=>item.event==='webrtc.addIceCandidate.failed'));
});

test('PC ICE new with accepted Firefox mDNS candidates but no pairs is classified as suspected, not proven', async () => {
  const h=harness({debug:true});
  h.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(h,h.FakeWebSocket.sockets[0]);
  await h.run('createPeer("phone","Phone",false,"gen-phone")');
  const p=h.state.peers.get('phone');
  p.attempt=3;
  p.acceptedCandidates=2;
  p.rejectedCandidates=0;
  p.remoteCandidateCount=2;
  p.pc.iceConnectionState='new';
  p.pc.localDescription={
    type:'answer',
    sdp:'v=0\r\na=candidate:1 1 udp 123 9a88.local 63559 typ host\r\n'
  };
  p.pc.remoteDescription={
    type:'offer',
    sdp:'v=0\r\na=candidate:0 1 udp 111 abc123.local 60326 typ host\r\na=candidate:1 1 tcp 100 abc123.local 9 typ host tcptype active\r\n'
  };
  p.pc.getStats=async()=>new Map([
    ['lc',{type:'local-candidate',id:'lc',candidateType:'host',port:63559}],
    ['transport',{type:'transport',id:'transport',iceState:'new',packetsSent:0,packetsReceived:0}],
  ]);
  const report=await h.run('buildDiagnosticsReport()');
  const d=report.detailedPeers[0].iceDiagnosis;
  assert.equal(d.code,'mdns-resolution-or-candidate-pair-suspected');
  assert.equal(d.remoteMdnsLines,2);
  assert.equal(d.localMdnsLines,1);
  assert.equal(d.candidatesAcceptedByApi,2);
  assert.equal(d.remoteCandidateStatsReported,0);
  assert.equal(d.candidatePairsReported,0);
  assert.ok(d.caveat.includes('不保证'));
});

test('reported ICE checks without responses are distinguished from absent pairs', () => {
  const h=harness({debug:true});
  const pc={iceConnectionState:'checking',localDescription:{sdp:'v=0'},
    remoteDescription:{sdp:'v=0'}};
  const d=h.run('diagnoseIce({pc: '+JSON.stringify(pc)+',acceptedCandidates:1,remoteCandidateCount:1}, '+JSON.stringify([
    {type:'remote-candidate',id:'r'},
    {type:'candidate-pair',id:'pair',state:'in-progress',requestsSent:5,responsesReceived:0},
  ])+')');
  assert.equal(d.code,'checks-without-response');
  assert.equal(d.reportedCheckCounters.requestsSent,5);
  assert.equal(d.reportedCheckCounters.responsesReceived,0);
});

test('missing browser response counter does not imply unanswered checks', () => {
  const h=harness();
  const pc={iceConnectionState:'checking',localDescription:{sdp:'v=0'},
    remoteDescription:{sdp:'v=0'}};
  const d=h.run('diagnoseIce({pc: '+JSON.stringify(pc)+'}, '+JSON.stringify([
    {type:'candidate-pair',id:'pair',requestsSent:5,state:'in-progress'},
  ])+')');
  assert.equal(d.code,'candidate-pair-reported');
});

test('connected ICE is reported as connected even when stats omit candidate pairs', () => {
  const h=harness();
  const d=h.run('diagnoseIce({pc:{iceConnectionState:"connected",localDescription:null,remoteDescription:null}}, [])');
  assert.equal(d.code,'ice-connected');
});

// Observe every badge assignment synchronously. A final-state snapshot alone
// misses the false zero published by dropPeer during a forced replacement.
function captureDeviceCounts(t) {
  const badge = t.elements.get('device-count');
  let value = badge.textContent;
  const writes = [];
  Object.defineProperty(badge, 'textContent', {
    get: () => value,
    set(next) { value = next; writes.push(next); },
    configurable: true,
  });
  return writes;
}

for (const initiator of [true, false]) {
  test(`same-generation RTC replacement keeps device visible and unready: ${initiator ? 'timeout offerer' : 'newer offer answerer'}`, async () => {
    const t = harness();
    t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
    const ws = t.FakeWebSocket.sockets[0];
    await join(t, ws);
    await t.run(`createPeer("phone","Phone",${initiator},"gen-phone",1)`);
    const old = t.state.peers.get('phone');
    if (!initiator) old.pc.ondatachannel({channel: {
      label:'room-files', ordered:true, readyState:'open', send() {},
    }});
    old.channel.readyState = 'open';
    old.pc.connectionState = 'connected';
    old.ready = old.verified = old.remoteReady = true;
    t.run('renderPeers()');
    assert.equal(t.elements.get('device-count').textContent, '1 台');
    const catalog = {kind:'file-list', offerId:'offer-rtc', files:[
      {id:'original', name:'example.txt', size:5},
      {id:'queued', name:'next.txt', size:4},
    ]};
    await t.run(`receiveChannel(state.peers.get("phone"), ${JSON.stringify(JSON.stringify(catalog))})`);
    t.run(`const oldOffer = state.offers.get("phone:offer-rtc");
      oldOffer.files.forEach(file => acceptFile(oldOffer, file))`);
    const job = t.state.active;
    const writes = captureDeviceCounts(t);
    if (initiator) {
      old.ready = false;
      old.pc.connectionState = 'disconnected';
      const timer = t.timers.get(old.connectTimer);
      assert.equal(timer.ms, 15000);
      t.timers.delete(old.connectTimer);
      timer.cb();
      assert.ok(writes.length);
      await flushUntil(() => ws.sent.some(m => m.type === 'signal' &&
        m.signal.type === 'offer' && m.signal.attempt === 2));
    } else {
      await t.run('handleSignal("phone","gen-phone",{type:"offer",attempt:2,sdp:"new-offer"})');
      assert.ok(ws.sent.some(m => m.type === 'signal' &&
        m.signal.type === 'answer' && m.signal.attempt === 2));
    }
    assert.ok(writes.length);
    assert.ok(writes.every(value => value === '1 台'), JSON.stringify(writes));

    const fresh = t.state.peers.get('phone');
    assert.notEqual(fresh, old);
    assert.equal(fresh.attempt, 2);
    assert.equal(old.pc.connectionState, 'closed');
    assert.equal(old.ready, false);
    assert.equal(fresh.ready, false);
    assert.equal(fresh.verified, false);
    assert.equal(t.run('peerReadinessText(state.peers.get("phone"))'), '正在恢复直连');
    assert.equal(t.run('receiveRetryGate(state.peers.get("phone"))'), 'waiting');
    assert.equal(t.state.active, null);
    assert.equal(job.recovering, true);
    assert.equal(t.state.jobs[1].recovering, true);
    assert.equal(t.state.offers.has('phone:offer-rtc'), false);
    await t.run(`receiveChannel(state.peers.get("phone"), ${JSON.stringify(JSON.stringify(catalog))})`);
    assert.equal(t.state.offers.has('phone:offer-rtc'), false);
    assert.equal(t.state.active, null);

    if (!initiator) fresh.pc.ondatachannel({channel: {
      label:'room-files', ordered:true, readyState:'open', send() {},
    }});
    const sent = [];
    fresh.channel.readyState = 'open';
    fresh.channel.send = data => sent.push(JSON.parse(data));
    fresh.pc.connectionState = 'connected';
    fresh.pc.iceConnectionState = 'connected';
    await fresh.channel.onopen();
    assert.equal(fresh.verified, true);
    assert.equal(fresh.ready, false);
    assert.equal(t.state.active, null);
    assert.equal(sent.some(m => m.kind === 'request-file'), false);
    await t.run('receiveChannel(state.peers.get("phone"), JSON.stringify({kind:"ready"}))');
    assert.equal(fresh.ready, true);
    await t.run(`receiveChannel(state.peers.get("phone"), ${JSON.stringify(JSON.stringify(catalog))})`);
    assert.equal(t.state.active, job);
    assert.deepEqual(sent.filter(m => m.kind === 'request-file').map(m => m.fileId), ['original']);
  });
}

test('same-generation RTC replacement constructor failure removes stale readiness', async () => {
  const t = harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t, t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("phone","Phone",false,"gen-phone",1)');
  const old = t.state.peers.get('phone');
  old.ready = old.verified = true;
  t.run('renderPeers(); RTCPeerConnection = class { constructor() { throw Error("test RTC unavailable"); } }');
  const writes = captureDeviceCounts(t);
  await assert.rejects(t.run('createPeer("phone","Phone",false,"gen-phone",2,true)'), /test RTC unavailable/);
  assert.equal(old.pc.connectionState, 'closed');
  assert.equal(old.ready, false);
  assert.equal(t.state.peers.size, 0);
  assert.deepEqual(writes, ['0 台']);
  assert.equal(t.run('receiveRetryGate(state.peers.get("phone"))'), 'offline');
});

test('same-generation RTC replacement does not hide exhaustion or real departure', async () => {
  const t = harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t, t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("phone","Phone",true,"gen-phone",1)');
  await t.run('createPeer("phone","Phone",true,"gen-phone",PEER_MAX_ATTEMPTS,true)');
  const peer = t.state.peers.get('phone');
  const writes = captureDeviceCounts(t);
  const timer = t.timers.get(peer.connectTimer);
  t.timers.delete(peer.connectTimer);
  timer.cb();
  assert.equal(t.state.peers.get('phone'), peer);
  assert.equal(t.run('peerReadinessText(state.peers.get("phone"))'), '直连暂不可用');
  assert.equal(t.run('receiveRetryGate(state.peers.get("phone"))'), 'unavailable');
  assert.deepEqual(writes, ['1 台']);

  await t.run('handleServer({type:"peer-online",id:"phone",name:"Phone",generation:"new-generation"})');
  const restarted = t.state.peers.get('phone');
  assert.equal(restarted.generation, 'new-generation');
  assert.equal(restarted.ready, false);
  assert.equal(peer.pc.connectionState, 'closed');
  await t.run('handleServer({type:"peer-offline",id:"phone",generation:"gen-phone"})');
  assert.equal(t.state.peers.get('phone'), restarted);
  await t.run('handleServer({type:"peer-offline",id:"phone",generation:"new-generation"})');
  assert.equal(t.state.peers.size, 0);
  assert.equal(t.elements.get('device-count').textContent, '0 台');
});


test('connected DataChannel without reciprocal ready reports pending handshake, never renegotiates ICE', async () => {
  const t=harness({debug:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const ws=t.FakeWebSocket.sockets[0];
  await join(t,ws);
  await t.run('createPeer("phone","Phone",false,"gen-phone")');
  const peer=t.state.peers.get('phone');
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  const channel={
    label:'room-files',ordered:true,readyState:'open',sent:[],
    send(data){this.sent.push(JSON.parse(data));},
  };
  peer.pc.ondatachannel({channel});
  await channel.onopen();
  assert.equal(peer.verified,true);
  assert.equal(peer.localReadySent,true);
  assert.equal(peer.remoteReady,false);
  assert.equal(peer.ready,false);
  assert.deepEqual(channel.sent,[{kind:'ready'}]);
  assert.match(peer.reason,/等待对端/);
  assert.equal(t.run('diagnosticsSnapshot().peers[0].localReadySent'),true);
  assert.equal(t.run('diagnosticsSnapshot().peers[0].canTransfer'),false);

  const oldCount=t.FakeRTCPeerConnection.instances.length;
  const signalingSent=ws.sent.length;
  fireNextTimer(t);
  assert.match(peer.reason,/尚未收到对端/);
  assert.equal(t.state.peers.get('phone'),peer);
  assert.equal(t.FakeRTCPeerConnection.instances.length,oldCount);
  assert.equal(ws.sent.length,signalingSent);
  assert.ok(t.debugMessages.some(args=>String(args[0]).includes('datachannel.ready.timeout')));

  const report=await t.run('buildDiagnosticsReport()');
  assert.equal(report.detailedPeers[0].handshake.localPathVerified,true);
  assert.equal(report.detailedPeers[0].handshake.localReadySent,true);
  assert.equal(report.detailedPeers[0].handshake.remoteReadyReceived,false);

  channel.onmessage({data:JSON.stringify({kind:'ready'})});
  assert.equal(peer.remoteReady,true);
  assert.equal(peer.ready,true);
  assert.equal(peer.reason,'文件直连就绪');
  assert.equal(t.run('diagnosticsSnapshot().peers[0].canTransfer'),true);
});

for (const outcome of ['late-success','persistent','unsafe','ready-send-failed']) {
  test(`initial open channel can recover bounded transient path failures: ${outcome}`,async()=>{
    const t=harness({realRoutePolicy:true});
    t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
    const ws=t.FakeWebSocket.sockets[0];
    await join(t,ws);
    await t.run('createPeer("phone","Phone",true,"gen-phone")');
    const peer=t.state.peers.get('phone');
    peer.pc.connectionState='connected';
    peer.pc.iceConnectionState='connected';
    let stats=outcome==='unsafe'?goodPathStats('relay'):outcome==='ready-send-failed'?goodPathStats():new Map();
    peer.pc.getStats=async()=>stats;
    const sent=[];
    peer.channel.readyState='open';
    peer.channel.send=data=>{
      if(outcome==='ready-send-failed')throw Error('channel send failed');
      sent.push(JSON.parse(data));
    };
    peer.remoteReady=true;
    const pcCount=t.FakeRTCPeerConnection.instances.length;
    const open=peer.channel.onopen();
    for(let i=0;i<20;i++){
      await flushUntil(()=>[...t.transportTimers.values()].some(timer=>timer.ms===600));
      const [id,timer]=[...t.transportTimers].find(([,timer])=>timer.ms===600);
      t.timers.delete(id);timer.cb();
    }
    await open;
    assert.equal(peer.ready,false);
    assert.equal(peer.localReadySent,false);
    assert.equal(peer.verified,false);
    assert.equal(sent.length,0);
    const diag=()=>t.run('diagnosticsSnapshot().peers[0]');
    assert.equal(diag().readyPathRetryable,outcome!=='unsafe');
    if(outcome==='unsafe'){
      assert.equal(diag().route.code,'non-host');
      assert.equal(t.run('peerReadinessText(state.peers.get("phone"))'),'直连检查未通过');
      fireNextTimer(t);
    }else{
      assert.equal([...t.transportTimers.values()][0].ms,5000);
      assert.notEqual(t.run('peerReadinessText(state.peers.get("phone"))'),'直连检查未通过');
      if(outcome==='late-success')stats=goodPathStats();
      const retries=outcome==='late-success'?1:3;
      for(let i=0;i<retries;i++){
        fireNextTimer(t);
        await new Promise(resolve=>setImmediate(resolve));
      }
      if(outcome==='late-success'){
        assert.equal(peer.ready,true);
        assert.equal(peer.localReadySent,true);
        assert.equal(diag().route.code,'private-ipv4-host-pair');
        assert.equal(sent.filter(p=>p.kind==='ready').length,1);
      }else{
        assert.equal(peer.ready,false);
        assert.equal(peer.localReadySent,false);
        assert.equal(peer.verified,false);
        assert.equal(sent.length,0);
        assert.equal(diag().readyPathRechecks,3);
        assert.equal(t.run('peerReadinessText(state.peers.get("phone"))'),'直连检查未通过');
      }
    }
    assert.equal(t.FakeRTCPeerConnection.instances.length,pcCount);
    assert.equal(t.transportTimers.size,0,'bounded checks stop');
  });
}

test('previously ready peer recovers a transient selected-path denial without new ICE negotiation',async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  t.b.localReadySent=true;
  t.b.readyAt=Date.now();
  const pcCount=t.receiver.FakeRTCPeerConnection.instances.length;
  let stats=new Map();
  t.b.pc.getStats=async()=>stats;
  t.b.pc.connectionState='disconnected';
  t.b.pc.onconnectionstatechange();
  t.b.pc.connectionState='connected';
  t.b.pc.onconnectionstatechange();
  await flushUntil(()=>t.receiver.run('diagnosticsSnapshot().peers[0].readyPathRetryable')===true);
  assert.equal(t.b.ready,false);
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].route.code'),'pair-unavailable');
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].lastReadyPathEvidence.kind'),'selection-not-reported');
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogRefreshRequestsSent'),0);
  stats=goodPathStats();
  fireNextTimer(t.receiver);
  await flushUntil(()=>t.b.ready);
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.catalogRefreshRequestsSent'),1);
  assert.equal(t.receiver.FakeRTCPeerConnection.instances.length,pcCount);
  assert.equal(t.receiver.transportTimers.size,0);
});

test('early remote ready is accepted after local path verification and local ready send', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("phone","Phone",false,"gen-phone")');
  const peer=t.state.peers.get('phone');
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  const channel={
    label:'room-files',ordered:true,readyState:'open',sent:[],
    send(data){this.sent.push(JSON.parse(data));},
  };
  peer.pc.ondatachannel({channel});
  channel.onmessage({data:JSON.stringify({kind:'ready'})});
  assert.equal(peer.remoteReady,true);
  assert.equal(peer.ready,false);
  assert.equal(t.run('diagnosticsSnapshot().peers[0].timeToReadySeconds'),null);
  await channel.onopen();
  assert.equal(peer.localReadySent,true);
  assert.equal(peer.ready,true);
  assert.notEqual(t.run('diagnosticsSnapshot().peers[0].timeToReadySeconds'),null);
  assert.equal(t.transportTimers.size,0);
  assert.deepEqual(channel.sent,[{kind:'ready'},{kind:'file-list-request'}]);
});

test('phone selected host/prflx is gated until PC ready then completes reciprocal handshake', async () => {
  const t = harness({debug:true, realRoutePolicy:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("pc","Desktop",true,"gen-pc")');
  const peer=t.state.peers.get('pc');
  const stats = new Map([
    ['transport',{type:'transport',selectedCandidatePairId:'pair',iceState:'connected',dtlsState:'connected'}],
    ['pair',{type:'candidate-pair',state:'succeeded',nominated:true,localCandidateId:'local',remoteCandidateId:'remote'}],
    ['local',{type:'local-candidate',candidateType:'host',address:'192.168.31.125'}],
    ['remote',{type:'remote-candidate',candidateType:'prflx',address:''}],
  ]);
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  peer.pc.getStats=async()=>stats;
  const channel=peer.channel;
  channel.readyState='open';
  channel.sent=[];
  channel.send=data=>channel.sent.push(JSON.parse(data));

  // App must not authorize the prflx exception before the other endpoint
  // signals that it has verified its own path.
  const pendingOpen=channel.onopen();
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(peer.remoteReady,false);
  assert.equal(peer.verified,false);
  assert.equal(peer.localReadySent,false);
  assert.equal(peer.ready,false);
  assert.equal(channel.sent.length,0);

  channel.onmessage({data:JSON.stringify({kind:'ready'})});
  for (let n=0;n<8 && !peer.ready;n++) await new Promise(resolve=>setImmediate(resolve));
  assert.equal(peer.remoteReady,true);
  assert.equal(peer.verified,true);
  assert.equal(peer.localReadySent,true);
  assert.equal(peer.ready,true);
  assert.equal(peer.routeInfo.code,'masked-host-prflx-p2p');
  assert.deepEqual(channel.sent,[{kind:'ready'},{kind:'file-list-request'}]);
  assert.equal(t.run('diagnosticsSnapshot().peers[0].canTransfer'),true);
  assert.equal((await t.run('inspectPeerPath(state.peers.get("pc"))')).allowed,true,
    'transfer-time recheck must use same approved path policy');
  const report=await t.run('buildDiagnosticsReport()');
  assert.equal(report.detailedPeers[0].handshake.transferReady,true);
  // Resolve any outstanding onopen async verification in the stub if present.
  for(const [id,entry] of [...t.timers]) if(entry.ms===600){t.timers.delete(id); entry.cb();}
  await pendingOpen;
});

test('connected host/host sends a route-verified ready attestation without candidate addresses', async () => {
  const t=harness({realRoutePolicy:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("phone","Phone",true,"gen-phone")');
  const peer=t.state.peers.get('phone');
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  peer.pc.getStats=async()=>new Map([
    ['t',{type:'transport',selectedCandidatePairId:'p'}],
    ['p',{type:'candidate-pair',state:'succeeded',nominated:true,localCandidateId:'l',remoteCandidateId:'r'}],
    ['l',{type:'local-candidate',candidateType:'host',address:'desktop.local'}],
    ['r',{type:'remote-candidate',candidateType:'host',address:'phone.local'}],
  ]);
  const channel=peer.channel;
  channel.readyState='open';
  channel.sent=[];
  channel.send=data=>channel.sent.push(JSON.parse(data));
  await channel.onopen();
  assert.equal(peer.localReadySent,true);
  assert.equal(peer.verified,true);
  assert.equal(peer.remoteReady,false);
  assert.deepEqual(channel.sent,[{kind:'ready',hostHostVerified:true}]);
  assert.ok(!JSON.stringify(channel.sent).includes('desktop.local'));
});

test('fully masked host/prflx stays blocked for legacy ready, then unlocks after host/host attestation', async () => {
  const t=harness({realRoutePolicy:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("pc","Desktop",true,"gen-pc")');
  const peer=t.state.peers.get('pc');
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  const stats=new Map([
    ['t',{type:'transport',selectedCandidatePairId:'p'}],
    ['p',{type:'candidate-pair',state:'succeeded',nominated:true,localCandidateId:'l',remoteCandidateId:'r'}],
    ['l',{type:'local-candidate',candidateType:'host',address:''}],
    ['r',{type:'remote-candidate',candidateType:'prflx',address:''}],
  ]);
  peer.pc.getStats=async()=>stats;
  const channel=peer.channel;
  channel.readyState='open';
  channel.sent=[];
  channel.send=data=>channel.sent.push(JSON.parse(data));
  const openPromise=channel.onopen();
  await Promise.resolve();
  assert.equal(peer.verified,false);
  assert.equal(channel.sent.length,0);
  channel.onmessage({data:JSON.stringify({kind:'ready'})});
  for(let n=0;n<5;n++) await new Promise(resolve=>setImmediate(resolve));
  assert.equal(peer.remoteReady,true);
  assert.equal(peer.remoteHostPairVerified,false);
  assert.equal(peer.verified,false,'a legacy ready is not proof of host/host');
  assert.equal(channel.sent.length,0);
  channel.onmessage({data:JSON.stringify({kind:'ready',hostHostVerified:true})});
  for(let n=0;n<10 && !peer.ready;n++) await new Promise(resolve=>setImmediate(resolve));
  assert.equal(peer.remoteHostPairVerified,true);
  assert.equal(peer.verified,true);
  assert.equal(peer.localReadySent,true);
  assert.equal(peer.ready,true);
  assert.equal(peer.routeInfo.code,'masked-host-prflx-reciprocal-p2p');
  assert.deepEqual(channel.sent,[{kind:'ready'},{kind:'file-list-request'}]);
  assert.equal(t.run('diagnosticsSnapshot().peers[0].remoteHostPairVerified'),true);
  assert.equal((await t.run('inspectPeerPath(state.peers.get("pc"))')).allowed,true);
  stats.get('r').candidateType='relay';
  assert.equal((await t.run('inspectPeerPath(state.peers.get("pc"))')).allowed,false);
  stats.get('r').candidateType='prflx';
  stats.get('r').address='8.8.8.8';
  assert.equal((await t.run('inspectPeerPath(state.peers.get("pc"))')).allowed,false);
  for(const [id,entry] of [...t.timers]) if(entry.ms===600){t.timers.delete(id);entry.cb();}
  await openPromise;
});

test('file-time path rechecks still reject switched-to-relay or public prflx paths', async () => {
  const t=harness({realRoutePolicy:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("pc","Desktop",true,"gen-pc")');
  const peer=t.state.peers.get('pc');
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  peer.channel.readyState='open';
  peer.remoteReady=true;
  const stats = new Map([
    ['t',{type:'transport',selectedCandidatePairId:'p'}],
    ['p',{type:'candidate-pair',state:'succeeded',nominated:true,localCandidateId:'l',remoteCandidateId:'r'}],
    ['l',{type:'local-candidate',candidateType:'host',address:'192.168.31.125'}],
    ['r',{type:'remote-candidate',candidateType:'prflx',address:''}],
  ]);
  peer.pc.getStats=async()=>stats;
  assert.equal((await t.run('inspectPeerPath(state.peers.get("pc"))')).allowed,true);
  stats.get('r').candidateType='relay';
  assert.equal((await t.run('inspectPeerPath(state.peers.get("pc"))')).allowed,false);
  stats.get('r').candidateType='srflx';
  assert.equal((await t.run('inspectPeerPath(state.peers.get("pc"))')).allowed,false);
  stats.get('r').candidateType='prflx';
  stats.get('r').address='8.8.8.8';
  assert.equal((await t.run('inspectPeerPath(state.peers.get("pc"))')).allowed,false);
  stats.get('r').address='192.168.32.5';
  assert.equal((await t.run('inspectPeerPath(state.peers.get("pc"))')).allowed,false);
});

test('R05: a verified open channel reannounces ready twice without renegotiating ICE', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const ws=t.FakeWebSocket.sockets[0];
  await join(t,ws);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer",4)');
  const peer=t.state.peers.get('other');
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  const packets=[];
  peer.channel.readyState='open';
  peer.channel.send=data=>packets.push(JSON.parse(data));
  await peer.channel.onopen();
  assert.equal(peer.verified,true);
  assert.equal(peer.remoteReady,false);
  assert.equal(packets.filter(p=>p.kind==='ready').length,1);
  const initialOffers=ws.sent.filter(m=>m.signal?.type==='offer').length;

  fireNextTimer(t); // current 15 s timeout must not silently strand P2P handshake
  await flushUntil(()=>packets.some(p=>p.kind==='ready' && p.requestReciprocal===true));
  assert.equal(peer.ready,false,'no file bytes until reciprocal ready is received');
  assert.equal([...t.transportTimers.values()][0]?.ms,5000,'one bounded follow-up');
  fireNextTimer(t);
  await flushUntil(()=>packets.filter(p=>p.kind==='ready').length===3);
  assert.equal(t.transportTimers.size,0,'bounded retries must stop after two reannouncements');
  assert.equal(ws.sent.filter(m=>m.signal?.type==='offer').length,initialOffers);
  const diag=t.run('diagnosticsSnapshot().peers[0]');
  assert.equal(diag.readyRetriesSent,2);
  assert.equal(diag.canTransfer,false);

  await t.run('receiveChannel(state.peers.get("other"),JSON.stringify({kind:"ready",hostHostVerified:true}))');
  assert.equal(peer.ready,true);
  assert.equal(t.transportTimers.size,0);
});

test('R05: a duplicate ready can request one verified echo without a ping-pong loop', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer")');
  const peer=t.state.peers.get('other');
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  const packets=[];
  peer.channel.readyState='open';
  peer.channel.send=data=>packets.push(JSON.parse(data));
  await peer.channel.onopen();
  await t.run('receiveChannel(state.peers.get("other"),JSON.stringify({kind:"ready"}))');
  const firstCount=packets.filter(p=>p.kind==='ready').length;
  await t.run('receiveChannel(state.peers.get("other"),JSON.stringify({kind:"ready",requestReciprocal:true}))');
  await flushUntil(()=>packets.filter(p=>p.kind==='ready').length===firstCount+1);
  const echoes=packets.filter(p=>p.kind==='ready');
  assert.equal(echoes.at(-1).requestReciprocal,undefined,'echo never requests its own echo');
  await t.run('receiveChannel(state.peers.get("other"),JSON.stringify({kind:"ready",requestReciprocal:true}))');
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(packets.filter(p=>p.kind==='ready').length,firstCount+1);
  assert.equal(t.run('diagnosticsSnapshot().peers[0].readyEchoesSent'),1);
});

test('R05: unsafe current path rejects ready retransmissions without opening transfer', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("other","Sky Deer",true,"gen-peer")');
  const peer=t.state.peers.get('other');
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  const packets=[];
  peer.channel.readyState='open';
  peer.channel.send=data=>packets.push(JSON.parse(data));
  await peer.channel.onopen();
  assert.equal(packets.filter(p=>p.kind==='ready').length,1);
  t.run('inspectSelectedPath = async () => ({allowed:false,reason:"unsafe currently selected path",code:"relay"})');
  fireNextTimer(t);
  await flushUntil(()=>t.transportTimers.size===1 && [...t.transportTimers.values()][0].ms===5000);
  fireNextTimer(t);
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(packets.filter(p=>p.kind==='ready').length,1,'never reattest unsafe path');
  assert.equal(peer.ready,false);
  assert.equal(t.transportTimers.size,0);
  await t.run('receiveChannel(state.peers.get("other"),JSON.stringify({kind:"ready",requestReciprocal:true}))');
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(packets.filter(p=>p.kind==='ready').length,1,'unsafe path also rejects echo');
});

test('R06 idle solo room: silent WebSocket is detected and recreated without losing staged files', async () => {
  const t=harness();
  t.run('window.heartbeatNow=0;performance={now:()=>window.heartbeatNow};connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const first=t.FakeWebSocket.sockets[0];
  await join(t,first);
  assert.equal(t.intervals.size,1,'idle joined room must have a heartbeat watchdog');
  const offered={size:5};
  t.state.ownOffers.push({offerId:'offer-1',files:[{id:'f1',name:'sample.txt',size:5}]});
  t.state.outbound.set('offer-1',new Map([['f1',offered]]));
  const beat=[...t.intervals.values()][0];
  assert.equal(beat.ms,20000);
  t.run('window.heartbeatNow=20000');
  beat.cb();
  const sent=first.sent.at(-1);
  assert.equal(sent.type,'keepalive');
  assert.equal(typeof sent.seq,'number');
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.pending'),true);
  // A black-holed network can leave native WebSocket OPEN and never emit close.
  first.close=()=>{first.readyState=first.constructor.CLOSING;};
  t.run('window.heartbeatNow=40000');
  beat.cb();
  assert.equal(t.state.ws,first,'one missed ACK alone cannot revoke a healthy RTC session');
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.retryPending'),true);
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.firstMisses'),1);
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.timeouts'),0);
  const retry=first.sent.at(-1);
  assert.notEqual(retry.seq,sent.seq);
  // Timer catch-up must not consume the new probe's response window.
  t.run('window.heartbeatNow=40001');
  beat.cb();
  assert.equal(t.state.ws,first);
  t.run('window.heartbeatNow=60000');
  beat.cb();
  assert.equal(t.state.ws,null,'watchdog must not depend on native close');
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.lastDisconnectDetail.confirmationPending'),true);
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.lastDisconnectDetail.firstProbeSeconds'),40);
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.timeouts'),1);
  assert.equal(t.state.ownOffers.length,1);
  assert.equal(t.state.outbound.get('offer-1').get('f1'),offered);
  assert.equal(t.intervals.size,0,'do not keep old watchdog alive');
  assert.equal([...t.transportTimers.values()][0].ms,1000);
  fireNextTimer(t);
  const next=t.FakeWebSocket.sockets.at(-1);
  next.open();
  assert.equal(next.sent[0].id,'local-id');
  await t.run('handleServer({type:"welcome",code:"5832",id:"new-id",token:"new-token",generation:"gen-2",name:"Amber Fox",peers:[],created:true})');
  assert.equal(t.run('diagnosticsSnapshot().roomEntry'),'created');
  assert.equal(t.run('diagnosticsSnapshot().localSharedFiles'),1);
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.timeouts'),1);
  assert.deepEqual(JSON.parse(JSON.stringify(t.run('diagnosticsSnapshot().signalHistory'))), [
    {event:'entry',value:'joined'},
    {event:'disconnect',value:'keepalive-timeout'},
    {event:'entry',value:'created'},
  ], 'one ordinary diagnostic must show idle solo room recreation after timeout');
  assert.equal(t.intervals.size,1);
  first.emit('message',{data:JSON.stringify({type:'keepalive-ack',seq:sent.seq})});
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.acksReceived'),0,'stale ack ignored');
});

test('early heartbeat interval rechecks at the precise deadline without waiting another interval',async()=>{
  const t=harness();
  t.run('window.heartbeatNow=0;performance={now:()=>window.heartbeatNow};connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  const beat=[...t.intervals.values()].find(x=>x.ms===20000).cb;
  t.run('window.heartbeatNow=20000');beat();
  const original=socket.sent.at(-1).seq;
  t.run('window.heartbeatNow=39999');beat();
  assert.equal(socket.sent.at(-1).seq,original);
  assert.equal(t.state.ws,socket);
  const correction=t.run('signalKeepaliveRecheckTimer');
  assert.equal(t.timers.get(correction).ms,1,'do not skip an entire 20s interval');
  t.run('window.heartbeatNow=40000');
  t.timers.get(correction).cb();
  const retry=socket.sent.at(-1).seq;
  assert.notEqual(retry,original);
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.retryPending'),true);
  assert.equal(t.run('signalKeepaliveRecheckTimer'),null);
  // A second early tick must again wait the exact remaining window.
  t.run('window.heartbeatNow=59999');beat();
  const second=t.run('signalKeepaliveRecheckTimer');
  assert.equal(t.timers.get(second).ms,1);
  assert.equal(t.state.ws,socket);
  // Manual Leave cancels both the periodic watchdog and its short correction.
  t.run('leaveRoomLocally()');
  assert.equal(t.intervals.size,0);
  assert.equal(t.timers.has(second),false);
  assert.equal(t.run('signalKeepaliveRecheckTimer'),null);
});

test('delayed original or confirmation ACK preserves the same verified channel and active receive',async()=>{
  for(const replyTo of ['original','retry']){
    const t=harness();
    t.run('window.heartbeatNow=0;performance={now:()=>window.heartbeatNow};connect({type:"enter",code:"5832",name:"Amber Fox"})');
    const socket=t.FakeWebSocket.sockets[0];
    await join(t,socket);
    await t.run('createPeer("sender","Desktop",true,"sender-generation")');
    const peer=t.state.peers.get('sender');
    peer.ready=true;peer.verified=true;peer.channel.readyState='open';
    peer.pc.connectionState='connected';peer.pc.iceConnectionState='connected';
    t.state.offers.set('sender:heartbeat-offer',{peerId:'sender',offerId:'heartbeat-offer',files:[{id:'file',name:'live.bin',size:32768,status:'pending'}]});
    t.run("acceptFile(state.offers.get('sender:heartbeat-offer'),state.offers.get('sender:heartbeat-offer').files[0])");
    await t.run("receiveChannel(state.peers.get('sender'),JSON.stringify({kind:'file-start',offerId:'heartbeat-offer',fileId:'file',size:32768}))");
    const job=t.state.active;
    const tick=[...t.intervals.values()].find(x=>x.ms===20000).cb;
    t.run('window.heartbeatNow=20000');tick();
    const original=socket.sent.at(-1).seq;
    t.run("handleBinary(state.peers.get('sender'),new ArrayBuffer(16384))");
    assert.equal(job.received,16384);
    // Simulate a late watchdog callback under load; retry gets a full window.
    t.run('window.heartbeatNow=45000');tick();
    const retry=socket.sent.at(-1).seq;
    assert.notEqual(retry,original);
    assert.equal(t.state.ws,socket);
    assert.equal(t.state.peers.get('sender'),peer);
    assert.equal(t.state.active,job);
    assert.equal(peer.ready,true);
    assert.equal(job.received,16384);
    const pending=t.run('diagnosticsSnapshot().signalKeepalive');
    assert.equal(pending.retryPending,true);
    assert.equal(pending.retryProbes,1);
    assert.equal(pending.maxWatchdogDelayMs,5000);
    assert.equal(pending.disconnects,0);
    t.run('window.heartbeatNow=45001');tick();
    assert.equal(t.state.ws,socket,'early callback cannot close the retry');
    socket.emit('message',{data:JSON.stringify({type:'keepalive-ack'})});
    socket.emit('message',{data:JSON.stringify({type:'keepalive-ack',seq:retry+99})});
    assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.retryPending'),true);
    t.run('window.heartbeatNow=46000');
    const seq=replyTo==='original'?original:retry;
    socket.emit('message',{data:JSON.stringify({type:'keepalive-ack',seq})});
    socket.emit('message',{data:JSON.stringify({type:'keepalive-ack',seq:replyTo==='original'?retry:original})});
    const healthy=t.run('diagnosticsSnapshot().signalKeepalive');
    assert.equal(healthy.pending,false);
    assert.equal(healthy.retryPending,false);
    assert.equal(healthy.acksReceived,1,'the redundant response cannot settle another round');
    assert.equal(healthy.recoveredAfterMiss,1);
    assert.equal(healthy.lastAckRttMs,replyTo==='original'?26000:1000);
    assert.equal(healthy.timeouts,0);
    assert.equal(t.state.signalErrors,0);
    t.run("handleBinary(state.peers.get('sender'),new ArrayBuffer(16384))");
    assert.equal(job.received,32768);
    assert.equal(t.state.active,job);
    assert.equal(t.state.peers.get('sender'),peer);
    assert.equal(peer.pc.connectionState,'connected');
    // Explicit exit must cancel the watchdog and not keep the old transport.
    t.run('leaveRoomLocally()');
    assert.equal(t.intervals.size,0);
    assert.equal(t.state.peers.size,0);
  }
});

test('actual socket close still tears down old peers during heartbeat confirmation',async()=>{
  const t=harness();
  t.run('window.heartbeatNow=0;performance={now:()=>window.heartbeatNow};connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  await t.run('createPeer("sender","Desktop",true,"sender-generation")');
  const peer=t.state.peers.get('sender');
  peer.ready=true;
  const tick=[...t.intervals.values()].find(x=>x.ms===20000).cb;
  t.run('window.heartbeatNow=20000');tick();
  t.run('window.heartbeatNow=40000');tick();
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.retryPending'),true);
  socket.close();
  assert.equal(t.state.ws,null);
  assert.equal(t.state.peers.size,0);
  assert.equal(peer.pc.connectionState,'closed');
  const health=t.run('diagnosticsSnapshot().signalKeepalive');
  assert.equal(health.retryPending,false);
  assert.equal(health.timeouts,0);
  assert.equal(health.disconnects,1);
  assert.equal(health.lastDisconnect,'socket-close');
  assert.equal(health.lastDisconnectDetail.confirmationPending,true);
});

test('R05: redacted bounded signal history distinguishes consecutive joined and resumed entries', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  const first=t.FakeWebSocket.sockets[0];
  first.close();
  fireNextTimer(t);
  const second=t.FakeWebSocket.sockets.at(-1);
  second.open();
  await t.run('handleServer({type:"welcome",code:"5832",id:"local-id",token:"local-token",generation:"gen-2",name:"Amber Fox",peers:[],created:false})');
  assert.equal(t.run('diagnosticsSnapshot().roomEntry'),'resumed');
  second.close();
  fireNextTimer(t);
  const third=t.FakeWebSocket.sockets.at(-1);
  third.open();
  await t.run('handleServer({type:"welcome",code:"5832",id:"new-id",token:"SECRET-SESSION-TOKEN",generation:"gen-3",name:"Private Display Name",peers:[],created:false})');
  const snapshot=t.run('diagnosticsSnapshot()');
  assert.equal(snapshot.roomEntry,'joined');
  assert.deepEqual(JSON.parse(JSON.stringify(snapshot.signalHistory)), [
    {event:'entry',value:'joined'},
    {event:'disconnect',value:'socket-close'},
    {event:'entry',value:'resumed'},
    {event:'disconnect',value:'socket-close'},
    {event:'entry',value:'joined'},
  ]);
  const text=JSON.stringify(snapshot.signalHistory);
  for (const secret of ['5832','local-id','new-id','local-token','SECRET-SESSION-TOKEN',
    'Private Display Name','192.168.1.4']) {
    assert.equal(text.includes(secret),false,'ordinary timeline must never expose room or identity details');
  }
  t.run(`for(let i=0;i<26;i++) noteSignalTransition('disconnect',
    i%2===0 ? 'keepalive-timeout' : 'sensitive 192.168.1.4 SECRET-SESSION-TOKEN')`);
  const bounded=t.run('diagnosticsSnapshot().signalHistory');
  assert.equal(bounded.length,12,'diagnostic events must remain strictly bounded');
  assert.equal(bounded.at(-1).value,'other','unrecognized reasons must be converted to fixed enum');
  assert.ok(!JSON.stringify(bounded).includes('192.168.'));
  assert.ok(!JSON.stringify(bounded).includes('SECRET'));
});

test('R06: repeated offline WebSocket closes retain earlier room transitions in redacted diagnostics', () => {
  const t=harness();
  t.run(`noteSignalTransition('entry','created');
    for(let i=0;i<24;i++) noteSignalTransition('disconnect','socket-close');
    noteSignalTransition('entry','resumed');
    for(let i=0;i<16;i++) noteSignalTransition('disconnect','socket-close');
    noteSignalTransition('entry','created');`);
  assert.deepEqual(JSON.parse(JSON.stringify(t.run('diagnosticsSnapshot().signalHistory'))),[
    {event:'entry',value:'created'},
    {event:'disconnect',value:'socket-close',count:24},
    {event:'entry',value:'resumed'},
    {event:'disconnect',value:'socket-close',count:16},
    {event:'entry',value:'created'},
  ], 'offline retry bursts should not evict actual room creations or resumes');
  // Merge only consecutive identical disconnect codes; different error codes
  // and consecutive entries remain distinct evidence.
  t.run(`noteSignalTransition('disconnect','keepalive-timeout');
    noteSignalTransition('disconnect','raw private 192.168.3.42');
    noteSignalTransition('disconnect','raw private 192.168.3.43');
    noteSignalTransition('entry','resumed');
    noteSignalTransition('entry','resumed');`);
  const history=JSON.parse(JSON.stringify(t.run('diagnosticsSnapshot().signalHistory')));
  assert.deepEqual(history.slice(-4),[
    {event:'disconnect',value:'keepalive-timeout'},
    {event:'disconnect',value:'other',count:2},
    {event:'entry',value:'resumed'},
    {event:'entry',value:'resumed'},
  ]);
  assert.equal(history.length,9);
  assert.ok(!JSON.stringify(history).includes('192.168.'));
  t.run(`for(let i=0;i<22;i++){
    noteSignalTransition('entry','joined');
    noteSignalTransition('disconnect','socket-close');
  }`);
  assert.equal(t.run('diagnosticsSnapshot().signalHistory.length'),12,
    'retain a bounded ring of the most recent distinct transitions');
});

test('keepalive acknowledgement bypasses a slow ordered ICE operation',async()=>{
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  t.run(`window.ackTestBlocked=false;window.ackTestRelease=null;
    window.originalHandleServer=handleServer;
    handleServer=async msg=>{
      if(msg.type==='signal'){
        window.ackTestBlocked=true;
        await new Promise(resolve=>{window.ackTestRelease=resolve;});
        return;
      }
      return window.originalHandleServer(msg);
    };`);
  socket.emit('message',{data:JSON.stringify({type:'signal'})});
  await flushUntil(()=>t.run('window.ackTestBlocked'));
  const tick=[...t.intervals.values()][0].cb;
  tick();
  const seq=socket.sent.at(-1).seq;
  socket.emit('message',{data:JSON.stringify({type:'keepalive-ack',seq:seq+100})});
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.pending'),true);
  socket.emit('message',{data:JSON.stringify({type:'keepalive-ack',seq})});
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.pending'),false);
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.acksReceived'),1);
  tick();
  assert.equal(t.state.ws,socket,'slow ICE must not cause a false liveness timeout');
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.timeouts'),0);
  t.run('window.ackTestRelease()');
  await new Promise(resolve=>setImmediate(resolve));
});

test('socket-close preserves safe disconnect detail and old transfer summary across reconnect',async()=>{
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  await t.run('createPeer("private-member-id","Private Device",false,"private-generation")');
  const peer=t.state.peers.get('private-member-id');
  peer.transferEvents={'request-file:received':3,'file-end:sent':2,'file-error:sent':1,
    'route-check-retried':5,'route-check-recovered':4,'route-check-failed':1,'binary-ignored':17};
  peer.routeRecheckScheduledMs=425;
  peer.lastFailedPath={attempt:1,code:'pair-unavailable',evidence:{kind:'selection-not-reported'}};
  t.run("document.visibilityState='hidden';signalLastAckAt=Date.now()-2000;");
  socket.emit('close',{code:1006,wasClean:false,reason:'private-member-id SECRET 192.168.1.4'});
  let report=t.run('diagnosticsSnapshot()');
  assert.equal(report.signal,'disconnected');
  assert.equal(report.peerCount,0);
  assert.equal(report.signalKeepalive.lastDisconnectDetail.cause,'socket-close');
  assert.equal(report.signalKeepalive.lastDisconnectDetail.closeCode,1006);
  assert.equal(report.signalKeepalive.lastDisconnectDetail.wasClean,false);
  assert.equal(report.signalKeepalive.lastDisconnectDetail.visibility,'hidden');
  assert.equal(report.signalKeepalive.lastDisconnectDetail.secondsSinceAck,2);
  assert.equal(report.closedTransferHistory.length,1);
  assert.equal(report.closedTransferHistory[0].cause,'signal-lost');
  assert.equal(report.closedTransferHistory[0].endsSent,2);
  assert.equal(report.closedTransferHistory[0].pathRecheckScheduledMs,425);
  assert.equal(report.closedTransferHistory[0].lastFailedPath.code,'pair-unavailable');
  const evidence=JSON.stringify([report.closedTransferHistory,report.signalKeepalive.lastDisconnectDetail]);
  for(const secret of ['private-member-id','Private Device','private-generation','SECRET','192.168.1.4'])
    assert.ok(!evidence.includes(secret));
  fireNextTimer(t);
  const next=t.FakeWebSocket.sockets.at(-1);
  await join(t,next,'gen-2');
  await t.run('createPeer("new-peer","New Device",false,"new-generation")');
  report=t.run('diagnosticsSnapshot()');
  assert.equal(report.closedTransferHistory[0].pathRechecksRetried,5);
  assert.equal(report.peers[0].transfer.pathRechecksRetried,0);
  t.run("for(let i=0;i<10;i++) rememberClosedTransfer({attempt:1,transferEvents:{'request-file:received':i+1}},'peer-removed')");
  assert.equal(t.run('diagnosticsSnapshot().closedTransferHistory.length'),6);
  t.run('leaveRoomLocally()');
  assert.equal(t.run('diagnosticsSnapshot().closedTransferHistory.length'),0);
});

test('R06 active idle socket replies to keepalive and manual Leave stops watchdog', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  const socket=t.FakeWebSocket.sockets[0];
  await join(t,socket);
  const tick=[...t.intervals.values()][0].cb;
  tick();
  const seq=socket.sent.at(-1).seq;
  await t.run('handleServer({type:"keepalive-ack",seq:'+(seq+100)+'})');
  assert.equal(t.run('diagnosticsSnapshot().signalKeepalive.pending'),true,'wrong ack is ignored');
  await t.run('handleServer({type:"keepalive-ack",seq:'+seq+'})');
  const healthy=t.run('diagnosticsSnapshot().signalKeepalive');
  assert.equal(healthy.acksReceived,1);
  assert.equal(healthy.timeouts,0);
  assert.equal(healthy.pending,false);
  tick();
  assert.equal(socket.sent.at(-1).type,'keepalive');
  assert.equal(t.state.ws,socket,'responsive socket remains connected');
  t.run('document.getElementById("leave-room").onclick()');
  assert.equal(t.intervals.size,0);
  assert.equal(t.transportTimers.size,0);
});


test('device name is edited inline in home and room without standalone name inputs', async () => {
  const html = readFileSync(new URL('../public/index.html', import.meta.url), 'utf8');
  assert.doesNotMatch(html, /id="device-name"|id="room-device-name"|id="name-editor-panel"/);
  assert.match(html, /id="edit-home-device-name"/);
  assert.match(html, /id="edit-device-name"/);
  const t = harness();
  const home = t.elements.get('home-device-label');
  const room = t.elements.get('my-device-label');
  assert.equal(home.textContent, 'Amber Fox');
  assert.equal(room.textContent, 'Amber Fox');

  t.elements.get('edit-home-device-name').onclick();
  assert.equal(home.contentEditable, 'plaintext-only');
  home.textContent = 'Coral Fox';
  home.emit('keydown', {key:'Enter',preventDefault(){}});
  assert.equal(home.contentEditable, 'false');
  assert.equal(t.run('deviceName()'), 'Coral Fox');
  assert.equal(room.textContent, 'Coral Fox');
  assert.equal(t.run('window.localStorage.getItem(DEVICE_NAME_KEY)'), 'Coral Fox');

  t.run('connect({type:"enter",code:"5832",name:deviceName()})');
  await join(t, t.FakeWebSocket.sockets[0]);
  t.elements.get('edit-device-name').onclick();
  room.textContent = 'Peach Panda';
  room.emit('blur');  // Clicking outside commits the in-place edit.
  assert.equal(home.textContent, 'Peach Panda');
  assert.equal(room.textContent, 'Peach Panda');
  assert.equal(t.FakeWebSocket.sockets[0].sent.at(-1).type, 'rename');
  assert.equal(t.FakeWebSocket.sockets[0].sent.at(-1).name, 'Peach Panda');

  const sentCount = t.FakeWebSocket.sockets[0].sent.length;
  t.elements.get('edit-device-name').onclick();
  room.textContent = 'Not saved';
  room.emit('keydown', {key:'Escape',preventDefault(){}});
  assert.equal(room.textContent, 'Peach Panda', 'Escape restores the name');
  assert.equal(t.FakeWebSocket.sockets[0].sent.length, sentCount, 'Escape does not emit rename');

  t.elements.get('edit-device-name').onclick();
  room.textContent = '   ';
  room.emit('keydown', {key:'Enter',preventDefault(){}});
  assert.equal(room.textContent, 'Peach Panda', 'invalid empty name reverts');
  assert.equal(t.FakeWebSocket.sockets[0].sent.length, sentCount, 'invalid name not signaled');
});


test('entry button shows connecting progress, blocks repeat clicks and resets after welcome or failure', async () => {
  const html = readFileSync(new URL('../public/index.html', import.meta.url), 'utf8');
  assert.match(html, /id="entry-loading-icon"/);
  assert.match(html, /id="entry-button-label"/);
  const t = harness();
  const button = t.elements.get('enter-room');
  const icon = t.run("document.getElementById('entry-loading-icon')");
  const label = t.run("document.getElementById('entry-button-label')");
  const initialEntry = t.run("document.getElementById('enter-room').onclick()");
  assert.equal(button.disabled, true, 'button disabled while joining');
  assert.equal(icon.hidden, false, 'spinner visible while joining');
  assert.equal(label.textContent, '正在配对…');
  button.onclick();
  await initialEntry; // The room-tab lease is acquired asynchronously.
  assert.equal(t.FakeWebSocket.sockets.length, 1, 'second click does not create a second socket');
  await join(t, t.FakeWebSocket.sockets[0]);
  assert.equal(button.disabled, false, 'button reset when room welcomes device');
  assert.equal(icon.hidden, true);
  assert.equal(label.textContent, '开始配对');

  const failed = harness();
  await failed.run("document.getElementById('enter-room').onclick()");
  const socket = failed.FakeWebSocket.sockets[0];
  socket.open();
  await failed.run("handleServer({type:'error',message:'房间已满'})");
  socket.emit('close');
  assert.equal(failed.elements.get('enter-room').disabled, false, 'rejected entry restores retry');
  assert.equal(failed.elements.get('entry-loading-icon').hidden, true);
  assert.equal(failed.elements.get('entry-button-label').textContent, '开始配对');
});

test('pairing code Enter validates inline, ignores composition and blocks duplicate entry', async () => {
  const t=harness();
  const input=t.elements.get('room-code-input');
  const button=t.elements.get('enter-room');
  const key={key:'Enter',preventDefault(){}};
  input.value='12';
  input.emit('keydown',key);
  assert.equal(t.elements.get('pairing-code-error').hidden,false);
  assert.equal(t.FakeWebSocket.sockets.length,0);
  input.value='5832';
  input.oninput({target:input});
  assert.equal(t.elements.get('pairing-code-error').hidden,true);
  input.emit('keydown',{...key,isComposing:true});
  assert.equal(t.FakeWebSocket.sockets.length,0);
  input.emit('keydown',key);
  assert.equal(button.disabled,true);
  input.emit('keydown',key);
  await flushUntil(()=>t.FakeWebSocket.sockets.length===1);
  await join(t,t.FakeWebSocket.sockets[0]);
  assert.equal(button.disabled,false);
  assert.equal(t.elements.get('entry-button-label').textContent,'开始配对');
});

test('top status dot distinguishes offline, room-only, partial, waiting and full P2P', () => {
  const css = readFileSync(new URL('../public/styles.css', import.meta.url), 'utf8');
  assert.match(css, /connection-status::before/);
  assert.match(css, /connection-status\[data-state='room'\]::before/);
  assert.match(css, /connection-status\[data-state='waiting'\]::before/);
  assert.match(css, /connection-status\[data-state='ready'\]::before/);
  const t = harness();
  const status = t.run("document.getElementById('connection-status')");
  t.run('showRoom(false)');
  assert.equal(status.dataset.state, 'offline');
  assert.equal(status.textContent, '未连接');
  t.run('showRoom(true)');
  assert.equal(status.dataset.state, 'waiting', 'room is still connecting');
  t.state.ws = {readyState: 1};
  t.state.generation = 'gen-1';
  t.run('updateConnectionSummary()');
  assert.equal(status.dataset.state, 'room');
  assert.equal(status.textContent, '等待其他设备');
  t.run('homeEnglish = true; updateConnectionSummary()');
  assert.equal(status.textContent, 'Waiting for devices');
  t.run('homeEnglish = false; updateConnectionSummary()');
  t.state.peers.set('other', {ready: false});
  t.run('updateConnectionSummary()');
  assert.equal(status.dataset.state, 'waiting');
  assert.equal(status.textContent, '直连未就绪');
  t.state.peers.get('other').ready = true;
  t.state.peers.set('second', {ready: false});
  t.run('updateConnectionSummary()');
  assert.equal(status.dataset.state, 'waiting', 'one ready peer must not claim full readiness');
  assert.equal(status.textContent, '部分设备可直传');
  t.state.peers.get('second').ready = true;
  t.run('updateConnectionSummary()');
  assert.equal(status.dataset.state, 'ready');
  assert.equal(status.textContent, '文件直连就绪');
  t.state.peers.clear();
  t.run('updateConnectionSummary()');
  assert.equal(status.dataset.state, 'room');
  assert.equal(status.textContent, '等待其他设备');
});

test('functional icons use only the pinned local Lucide sprite', () => {
  const html = readFileSync(new URL('../public/index.html', import.meta.url), 'utf8');
  const sprite = readFileSync(new URL('../public/lucide.svg', import.meta.url), 'utf8');
  const ids = new Set([...sprite.matchAll(/<symbol id="([^"]+)"/g)].map(m=>m[1]));
  assert.equal(ids.size,18);
  assert.match(sprite,/Lucide 1\.91\.0/);
  for (const svg of html.matchAll(/<svg\b[^>]*>[\s\S]*?<\/svg>/g)) {
    if (/class="(?:orbit-brand-mark|home-stars)"/.test(svg[0])) continue;
    const name = svg[0].match(/data-lucide="([^"]+)"/)?.[1];
    assert.ok(ids.has(name), 'all functional static SVGs must reference official icons');
    assert.ok(svg[0].includes('href="/static/lucide.svg#' + name + '"'));
    assert.doesNotMatch(svg[0], /<(?:path|circle|rect|line|polyline)\b/);
  }
  const t = harness();
  t.run("document.createElement = tag => ({tag,children:[],attributes:{},className:'',setAttribute(name,value){this.attributes[name]=String(value)},append(...nodes){this.children.push(...nodes)},replaceChildren(...nodes){this.children=[...nodes]}})");
  for(const name of ['file-up','file-down','check','info','circle-x','triangle-exclamation-point']){
    const icon = t.run("lucideIcon(" + JSON.stringify(name) + ")");
    assert.equal(icon.attributes['data-lucide'],name);
    assert.equal(icon.attributes['aria-hidden'],'true');
    assert.equal(icon.children[0].attributes.href,'/static/lucide.svg#'+name);
    assert.ok(ids.has(name));
  }
});

test('room file rows merge receive, transfer progress and saved download without duplicates', () => {
  const html = readFileSync(new URL('../public/index.html', import.meta.url), 'utf8');
  assert.match(html, /id="incoming-requests"/);
  assert.doesNotMatch(html, /id="transfer-jobs"/);
  const t = harness();
  const root = t.run("document.getElementById('incoming-requests')");
  root.children = [];
  root.replaceChildren = (...nodes) => { root.children = [...nodes]; };
  root.append = (...nodes) => { root.children.push(...nodes); };
  t.run("document.createElement = tag => ({tag,children:[],style:{},className:'',textContent:'',attributes:{},setAttribute(name,value){this.attributes[name]=String(value)},append(...nodes){this.children.push(...nodes)},replaceChildren(...nodes){this.children=[...nodes]},addEventListener(){}})");
  t.state.peers.set('p', {id:'p',name:'Peer One',ready:true});
  const offer={peerId:'p',offerId:'o',files:[{id:'f',name:'payload.bin',size:100,status:'pending'}]};
  t.state.offers.set('p:o', offer);

  const view = () => {
    const groups = root.children;
    const rows = groups.flatMap(group => group.children.filter(node => node.className.includes('file-row')));
    const row = rows[0];
    const info = row?.children[1];
    const action = row?.children[2]?.children[0];
    return {groups:groups.length,rows:rows.length,name:info?.children[0]?.textContent,
      state:info?.children[1]?.textContent,progress:info?.children[2]?.children[0]?.style.width,
      progressAttributes:info?.children[2]?.attributes,
      iconNamespace:row?.children[0]?.children[0]?.namespaceURI,
      iconHidden:row?.children[0]?.attributes?.['aria-hidden'],
      action:action?.textContent,download:action?.download,
      zeroByteNotice:info?.children.some(node=>node.textContent?.includes('空文件（0 B）'))};
  };
  t.run('renderRoomFiles()');
  assert.equal(view().groups, 1);
  assert.equal(view().rows, 1);
  assert.equal(view().name, 'payload.bin');
  assert.equal(view().iconNamespace, 'http://www.w3.org/2000/svg');
  assert.equal(view().iconHidden, 'true');
  assert.equal(view().action, '接收');

  offer.files[0].status='queued';
  const job={peerId:'p',offerId:'o',fileId:'f',name:'payload.bin',size:100,
    received:50,chunks:[],status:'传输中',url:null,cancelled:false};
  t.state.jobs.push(job); t.state.active=job;
  t.run('renderRoomFiles()');
  assert.equal(view().rows, 1);
  assert.equal(view().progress, '50%');
  assert.equal(view().progressAttributes.role, 'progressbar');
  assert.equal(view().progressAttributes['aria-valuenow'], '50');
  assert.equal(view().action, '取消');

  job.received=100; job.status='校验通过，点击保存'; job.url='blob:saved';
  offer.files[0].status='complete'; t.state.active=null;
  t.run('renderRoomFiles()');
  assert.equal(view().rows, 1);
  assert.equal(view().action, '保存');
  assert.equal(view().download, 'payload.bin');
  assert.equal(view().zeroByteNotice, false, 'ordinary files have no empty-file warning');
  job.size = 0; job.received = 0;
  t.run('renderRoomFiles()');
  assert.equal(view().zeroByteNotice, true, 'verified empty download warns about platform save limitations');
  assert.equal(view().progress, undefined, 'verified files no longer show a redundant completed progress bar');
  assert.match(view().state, /可保存/);
  assert.equal(view().action, '保存', 'empty file remains available for browsers that support it');
  t.state.offers.clear();
  t.run('renderRoomFiles()');
  assert.equal(view().rows, 1, 'saved file stays reachable after offer disappears');
  assert.equal(view().action, '保存');
});


test('room title retains one invitation action and the full selectable pairing code', async () => {
  const html = readFileSync(new URL('../public/index.html', import.meta.url), 'utf8');
  const title = html.match(/<div class="room-title-line">([\s\S]*?)<\/div>/)?.[1] ?? '';
  const actions = html.match(/<div class="room-actions">([\s\S]*?)<\/div>/)?.[1] ?? '';
  assert.match(title, /id="room-name"/);
  assert.match(title, /id="copy-room-link"/);
  assert.match(title, /aria-label="复制邀请链接"/);
  assert.equal((title.match(/<button\b/g) ?? []).length, 1);
  assert.doesNotMatch(title, /class="chip ready"|>在线</);
  assert.doesNotMatch(actions, /id="copy-room-link"/);
  assert.match(actions, /id="leave-room"/);
  assert.doesNotMatch(title, /id="copy-code"/);
  assert.equal((html.match(/id="copy-room-link"/g) ?? []).length, 1);

  // Clipboard access is unavailable in this fake browser: existing fallback
  // must still communicate the invite link when the icon is clicked.
  const t = harness();
  t.state.code = 'ROOM42';
  await t.elements.get('copy-room-link').onclick();
  assert.equal(t.elements.get('feedback').textContent, '邀请链接：https://test.example/#room=ROOM42');
  t.run("navigator.clipboard={writeText:async value=>{window.copied=value}}");
  await t.elements.get('copy-room-link').onclick();
  assert.equal(t.run('window.copied'),'https://test.example/#room=ROOM42');
});


test('orbit pairing view preserves the real controller and uses an unboxed device row', () => {
  const html = readFileSync(new URL('../public/index.html', import.meta.url), 'utf8');
  const card = html.match(/<div class="entry-panel">([\s\S]*?)<button id="enter-room"/)?.[1];
  assert.ok(card, 'pairing controls exist');
  for (const token of ['class="entry-device"', 'id="home-device-avatar"', 'id="home-device-label"', 'id="edit-home-device-name"', 'id="room-code-input"', 'id="regenerate-code"', 'class="home-core-stage"']) assert.ok(card.includes(token), token);
  assert.doesNotMatch(card, /entry-device-chip|device-pill|当前设备/);
  assert.match(card, /for="room-code-input"[^>]*>配对码<\/label>/);
  assert.doesNotMatch(card, /id="device-name"|id="room-device-name"/);
  assert.doesNotMatch(html, /id="entry-button-arrow"/);
  const css = readFileSync(new URL('../public/styles.css', import.meta.url), 'utf8');
  assert.match(css, /#home-device-avatar\s*\{width:var\(--home-avatar-size\); height:var\(--home-avatar-size\)/);
  assert.match(css, /@keyframes home-breathe/);
});


test('copy and real device rename show one replaceable success toast that auto-hides', async () => {
  const html = readFileSync(new URL('../public/index.html', import.meta.url), 'utf8');
  const css = readFileSync(new URL('../public/styles.css', import.meta.url), 'utf8');
  assert.match(html, /id="toast"[^>]*role="status"[^>]*aria-live="polite"[^>]*hidden/);
  assert.match(css, /\.toast\s*\{[^}]*position:\s*fixed;/);
  const t = harness();
  t.run("navigator.clipboard = {writeText: async value => {window.__copied = value}}");
  t.state.code = 'ROOM42';
  await t.elements.get('copy-room-link').onclick();
  assert.equal(t.run('window.__copied'), 'https://test.example/#room=ROOM42');
  assert.equal(t.elements.get('toast').hidden, false);
  assert.equal(t.elements.get('toast-message').textContent, '邀请链接已复制');
  assert.equal(t.run("document.getElementById('feedback').textContent"), '', 'success does not overwrite permanent feedback');
  const copyTimer = t.run('toastTimer');
  assert.equal(t.timers.get(copyTimer).ms, 2400);

  const label = t.elements.get('home-device-label');
  t.elements.get('edit-home-device-name').onclick();
  label.textContent = 'Coral Fox';
  label.emit('keydown', {key: 'Enter', preventDefault() {}});
  assert.equal(t.elements.get('toast-message').textContent, '设备名称已修改');
  const renameTimer = t.run('toastTimer');
  assert.notEqual(renameTimer, copyTimer);
  assert.equal(t.timers.has(copyTimer), false, 'next toast cancels old dismissal');
  assert.equal(t.timers.get(renameTimer).ms, 2400);

  t.elements.get('edit-home-device-name').onclick();
  label.textContent = 'Coral Fox';
  label.emit('blur');
  assert.equal(t.run('toastTimer'), renameTimer, 'unchanged name does not show success');
  t.elements.get('edit-home-device-name').onclick();
  label.textContent = 'Not saved';
  label.emit('keydown', {key: 'Escape', preventDefault() {}});
  assert.equal(t.run('toastTimer'), renameTimer, 'cancel does not show success');

  t.timers.get(renameTimer).cb();
  t.timers.delete(renameTimer);
  assert.equal(t.elements.get('toast').hidden, true);
  assert.equal(t.run('toastTimer'), null);
});

test('clipboard failure keeps invite-link fallback without a success toast', async () => {
  const t = harness();
  t.state.code = 'ROOM42';
  await t.elements.get('copy-room-link').onclick();
  assert.equal(t.elements.get('feedback').textContent, '邀请链接：https://test.example/#room=ROOM42');
  assert.equal(t.run("document.getElementById('toast-message').textContent"), '无法自动复制，请手动复制邀请链接');
  assert.equal(t.elements.get('toast').dataset.tone, 'warning');
  assert.equal(t.timers.get(t.run('toastTimer')).ms, 5000);
});

test('successful diagnostics copy uses the same toast without exposing report contents', async () => {
  const t = harness();
  t.run("navigator.clipboard = {writeText: async value => {window.__copied = value}}");
  await t.elements.get('copy-diagnostics').handlers.click[0]();
  assert.ok(t.run('window.__copied').includes('"peerCount"'));
  assert.equal(t.elements.get('toast-message').textContent, '诊断已复制');
  assert.equal(t.elements.get('toast').hidden, false);
  assert.equal(t.timers.get(t.run('toastTimer')).ms, 2400);
});


for (const debug of [false, true]) {
  test('diagnostic clipboard fallback downloads the Samewave filename: '+(debug?'full':'ordinary'), async()=>{
    const t=harness({debug});
    t.run(`window.downloads=[]; window.confirmations=0;
      confirm=()=>{window.confirmations++;return true};
      navigator.clipboard={writeText:async()=>{throw Error('clipboard blocked')}};
      const makeElement=document.createElement;
      document.createElement=tag=>tag==='a' ? {
        click(){window.downloads.push({name:this.download,href:this.href});}
      } : makeElement(tag);`);
    await t.elements.get('copy-diagnostics').handlers.click[0]();
    assert.equal(t.run('window.downloads.length'),1);
    assert.equal(t.run('window.downloads[0].name'),debug?'samewave-ice-debug.json':'samewave-ice-diagnostics.json');
    assert.equal(t.run('window.downloads[0].href'),'blob:test-file');
    assert.equal(t.run('window.confirmations'),debug?1:0);
    assert.equal(t.savedBlobs.length,1);
    assert.equal(t.savedBlobs[0].type,'application/json');
    const report=JSON.parse(await t.savedBlobs[0].text());
    assert.equal(report.fullDebug===true,debug);
    assert.equal(report.peerCount,0);
    assert.equal('events' in report,debug);
    assert.equal('room' in report,debug);
    const revoke=[...t.timers.values()].find(timer=>timer.ms===1000);
    assert.ok(revoke,'diagnostic download must release its object URL');
    revoke.cb();
    assert.deepEqual(t.revokedUrls,['blob:test-file']);
  });
}

test('pairing hides duplicate loading text; transient errors use toasts', () => {
  const css = readFileSync(new URL('../public/styles.css', import.meta.url), 'utf8');
  const html = readFileSync(new URL('../public/index.html', import.meta.url), 'utf8');
  assert.match(css, /#home-screen:not\(\[hidden\]\)\s*~\s*#feedback:not\(\.error\)\s*\{\s*display:\s*none;/);
  assert.match(html, /id="enter-room"[^>]*aria-busy/);
  assert.match(html, /id="entry-button-label">开始配对/);
  assert.match(html, /id="feedback"[^>]*role="status"/);
  assert.doesNotMatch(html, /class="prototype-note"|class="prototype-chip"|技术原型|实验性大文件传输/);
  assert.match(html, /连接同一局域网<\/strong>/);
  assert.match(html, /文件通过设备间的加密连接直传，不经服务器中转/);
  assert.match(html, /id="safety-footer"[^>]*>为保护隐私，请仅向可信设备分享配对码。/);
  assert.match(html, /id="peer-list"/);
  assert.doesNotMatch(html, /id="(?:connected|waiting)-peer-(?:list|title|group)"/);
  // The technical limitation remains documented without duplicating the short warning.
  const limitations = readFileSync(new URL('../docs/limitations.md', import.meta.url), 'utf8');
  assert.match(limitations, /physical LAN routing \*\*cannot be guaranteed by the browser\*\*/);
  const t = harness();
  t.run("feedback('正在配对…')");
  assert.equal(t.elements.get('feedback').className, 'feedback');
  t.run("feedback(''); notify('无法连接，请重试', 'error')");
  assert.equal(t.elements.get('feedback').textContent, '');
  assert.equal(t.elements.get('toast-message').textContent, '无法连接，请重试');
  assert.equal(t.elements.get('toast').dataset.tone, 'error');
  assert.equal(t.timers.get(t.run('toastTimer')).ms, 3600);
});

test('reused friendly names remain editable and show distinct peer labels', () => {
  const t = harness();
  t.state.id = 'self-id';
  const first = {id:'member-11AA',name:'Amber Fox'};
  const second = {id:'member-22BB',name:'Amber Fox'};
  t.state.peers.set(first.id, first);
  assert.equal(t.run('peerDisplayName(state.peers.get("member-11AA"))'), 'Amber Fox · 11AA',
    'same name as this device is disambiguated');
  t.state.peers.set(second.id, second);
  assert.equal(t.run('peerDisplayName(state.peers.get("member-22BB"))'), 'Amber Fox · 22BB',
    'different member with same name has different stable label');
  t.run('saveDeviceName("Coral Fox")');
  assert.equal(t.run('peerDisplayName(state.peers.get("member-11AA"))'), 'Amber Fox · 11AA',
    'two other members with same name remain distinguishable');
  t.state.peers.delete(second.id);
  assert.equal(t.run('peerDisplayName(state.peers.get("member-11AA"))'), 'Amber Fox',
    'unique names never get an unnecessary suffix');
});

test('secondary room view mirrors member/file jobs and delegates receive without making a socket', () => {
  const t = harness();
  t.run("window.mirrorCommands = []; mirroredRoom = {code: '5832', savedBlobs:new Map(), savedUrls:new Map(), sources:new Map(), channel: {postMessage(message){window.mirrorCommands.push(message)}, close(){}}}");
  t.run(`applyMirroredView({
    code: '5832', name: 'Amber Fox', connected: true, roomEntry: 'joined',
    peers: [{id:'peer-b',name:'Phone',ready:true,reason:'文件直连就绪'}],
    ownOffers: [{offerId:'my-share',files:[{id:'mine',name:'local.bin',size:9}]}],
    offers: [{peerId:'peer-b',offerId:'offer-1',files:[
      {id:'f1',name:'remote.bin',size:5,status:'pending'}]}],
    jobs: [], diagnostics:{}, feedback:'同步完成', feedbackError:false
  })`);
  assert.equal(t.state.code, '5832');
  assert.equal(t.state.peers.size, 1);
  assert.equal(t.state.offers.size, 1);
  assert.equal(t.state.ownOffers[0].files[0].name, 'local.bin');
  assert.equal(t.elements.get('room-screen').hidden, false);
  assert.equal(t.FakeWebSocket.sockets.length, 0);
  assert.equal(t.elements.get('connection-status').textContent, '文件直连就绪');
  t.run("acceptFile(state.offers.get('peer-b:offer-1'), state.offers.get('peer-b:offer-1').files[0])");
  assert.equal(t.run('window.mirrorCommands.length'), 1);
  assert.equal(t.run('window.mirrorCommands[0].action.kind'), 'accept');
  assert.equal(t.state.jobs.length, 0, 'only the owning controller queues the real transfer');
  t.run('closeMirroredRoom()');
  assert.equal(t.elements.get('room-screen').hidden, true);
  assert.equal(t.FakeWebSocket.sockets.length, 0);
});

test('stale mirrored room blocks delegated mutations and restores controls on fresh owner snapshot', () => {
  const t = harness();
  const snapshot = {
    code: '5832', name: 'Amber Fox', connected: true, roomEntry: 'resumed',
    peers: [{id:'peer-b',name:'Phone',ready:true,reason:'文件直连就绪'}],
    ownOffers: [{offerId:'my-share',files:[{id:'mine',name:'local.bin',size:9}]}],
    offers: [{peerId:'peer-b',offerId:'offer-1',files:[
      {id:'f1',name:'remote.bin',size:5,status:'pending'}]}],
    jobs: [], diagnostics:{signal:'connected',peerCount:1,peers:[]},
    feedback:'同步完成', feedbackError:false,
  };
  t.run('window.mirrorCommands = []');
  // No browser WebSocket is opened for the mirrored view.
  t.run("mirroredRoom = {code:'5832', savedBlobs:new Map(), savedUrls:new Map(), sources:new Map(),channel:{postMessage(message){window.mirrorCommands.push(message)},close(){}}}");
  t.run('applyMirroredView(' + JSON.stringify(snapshot) + ')');
  assert.equal(t.elements.get('drop-zone').disabled, false);
  assert.equal(t.elements.get('edit-device-name').disabled, false);
  assert.equal(t.elements.get('connection-status').textContent, '文件直连就绪');

  t.run("mirroredRoom.stale = true; mirroredRoom.view.connected = false; state.generation = ''; renderPeers(); renderRoomFiles(); updateMirrorControls()");
  assert.equal(t.elements.get('connection-status').textContent, '配对同步中断');
  assert.equal(t.elements.get('drop-zone').disabled, true);
  assert.equal(t.elements.get('send-files').disabled, true);
  assert.equal(t.elements.get('edit-device-name').disabled, true);
  assert.equal(t.run('diagnosticsSnapshot().signal'), 'unknown',
    'stale diagnostics must not claim current signalling is connected');
  t.run("acceptFile(state.offers.get('peer-b:offer-1'), state.offers.get('peer-b:offer-1').files[0])");
  t.run("withdrawSharedFile('my-share','mine')");
  t.run("shareFiles([{name:'too-late.bin',size:3}])");
  t.run("saveDeviceName('Unconfirmed Rename')");
  assert.equal(t.run('window.mirrorCommands.length'), 0, 'no stale commands are forwarded');
  assert.equal(t.state.ownOffers[0].files.length, 1, 'stale actions cannot mutate mirrored file shelf');
  assert.equal(t.run('deviceName()'), 'Amber Fox', 'stale rename must not change local name');

  t.run('applyMirroredView(' + JSON.stringify(snapshot) + ')');
  assert.equal(t.elements.get('drop-zone').disabled, false);
  assert.equal(t.elements.get('send-files').disabled, false);
  assert.equal(t.elements.get('edit-device-name').disabled, false);
  assert.equal(t.elements.get('connection-status').textContent, '文件直连就绪');
  t.run("acceptFile(state.offers.get('peer-b:offer-1'), state.offers.get('peer-b:offer-1').files[0])");
  assert.equal(t.run('window.mirrorCommands.length'), 1, 'action forwarding resumes after a fresh snapshot');
  t.run('closeMirroredRoom()');
  assert.equal(t.elements.get('drop-zone').disabled, false, 'leaving mirror clears the stale button state');
  assert.equal(t.FakeWebSocket.sockets.length, 0);
});


test('explicit cache release drops only a completed download and restores receive eligibility', () => {
  const t = harness();
  t.run("state.code='5832'; ownerRoomChannel={code:'5832',channel:{postMessage(m){window.messages.push(m)}}}; window.messages=[]");
  t.state.peers.set('p', {id:'p', name:'Phone', ready:true, attemptHistory:[],
    pc:new t.FakeRTCPeerConnection(), startedAt:Date.now(), attempt:1});
  const offer = {peerId:'p', offerId:'o', files:[
    {id:'f', name:'done.bin', size:5, status:'complete'},
    {id:'active', name:'active.bin', size:10, status:'queued'},
    {id:'other', name:'other.bin', size:5, status:'complete'},
  ]};
  t.state.offers.set('p:o',offer);
  const completed = {peerId:'p',offerId:'o',fileId:'f',name:'done.bin',size:5,received:5,
    blob:new Blob(['hello']),url:'blob:done',chunks:[],status:'校验通过，点击保存'};
  const active = {peerId:'p',offerId:'o',fileId:'active',name:'active.bin',size:10,received:1,
    url:null,chunks:[new ArrayBuffer(1)],status:'传输中'};
  const other = {peerId:'p',offerId:'o',fileId:'other',name:'other.bin',size:5,received:5,
    blob:new Blob(['world']),url:'blob:other',chunks:[],status:'校验通过，点击保存'};
  t.state.jobs.push(completed,active,other);
  t.state.active=active;
  t.run('releaseDownloadCache(state.active)');
  assert.equal(t.state.jobs.length,3);
  assert.equal(active.chunks.length,1);
  t.run('releaseDownloadCache(state.jobs[0])');
  assert.equal(completed.blob,null);
  assert.equal(completed.url,null);
  assert.equal(t.state.jobs.length,2);
  assert.equal(t.state.active,active);
  assert.equal(offer.files[0].status,'pending');
  assert.equal(other.url,'blob:other');
  assert.deepEqual(t.revokedUrls,['blob:done']);
  assert.equal(t.run("window.messages.find(m=>m.type==='handoff').releasedJobKey"),'p:o:f');
  assert.equal(t.run("window.messages.find(m=>m.type==='snapshot').view.jobs.length"),2);
  t.run("acceptFile(state.offers.get('p:o'),state.offers.get('p:o').files[0])");
  assert.equal(t.state.jobs.length,3);
  assert.equal(t.state.queue.length,1);
  assert.equal(t.state.queue[0].fileId,'f');
});

test('one confirmed cache action clears completed caches and terminal records; preserves active and queued jobs', async () => {
  const t=harness();
  const makeJob=(fileId,status,url=null)=>({peerId:'p',offerId:'o',fileId,name:fileId+'.bin',
    size:5,received:url?5:1,blob:url?new Blob(['hello']):null,url,
    chunks:url?[]:[new ArrayBuffer(1)],status});
  const first=makeJob('first','校验通过，点击保存','blob:first');
  const second=makeJob('second','校验通过，点击保存','blob:second');
  const active=makeJob('active','传输中');
  const queued=makeJob('queued','排队中');
  const recovering=makeJob('recovering','等待连接恢复后继续接收');
  recovering.recovering=true;
  const failed=makeJob('failed','失败：连接断开');
  t.state.jobs.push(first,second,active,queued,recovering,failed);
  t.state.active=active;
  t.state.queue.push(queued);
  t.run("state.code='5832'; confirmAction=async()=>true");
  await t.run('confirmClearDownloadCaches()');
  assert.deepEqual(t.revokedUrls,['blob:first','blob:second']);
  assert.equal(first.blob,null);
  assert.equal(second.blob,null);
  assert.equal(t.state.jobs.length,3);
  assert.equal(t.state.active,active);
  assert.equal(active.chunks.length,1);
  assert.equal(t.state.queue[0],queued);
  assert.equal(recovering.recovering,true);
  assert.ok(!t.state.jobs.includes(failed));
  assert.equal(t.elements.get('clear-download-cache').hidden,true);
});

test('panel cache action is visible for terminal records alone and ignores later completions', async () => {
  const t=harness();
  const failed={peerId:'p',offerId:'o',fileId:'f',name:'failed.bin',size:5,
    received:0,status:'失败：连接断开',url:null,chunks:[]};
  t.state.jobs.push(failed);
  t.run("state.code='5832'; renderRoomFiles(); confirmAction=()=>new Promise(resolve=>window.confirmClear=resolve)");
  assert.equal(t.elements.get('clear-download-cache').hidden,false);
  const clearing=t.run('confirmClearDownloadCaches()');
  const later={peerId:'p',offerId:'o',fileId:'later',name:'later.bin',size:5,
    received:5,status:'校验通过，点击保存',url:'blob:later',chunks:[]};
  t.state.jobs.push(later);
  t.run('window.confirmClear(true)');
  await clearing;
  assert.equal(t.state.jobs.length,1);
  assert.equal(t.state.jobs[0],later);
  assert.deepEqual(t.revokedUrls,[]);
});

test('mirror release delegates to owner; release handoff is authoritative before takeover snapshot', () => {
  const t=harness();
  t.run(`window.messages=[]; mirroredRoom={
    code:'5832',session:{id:'member',token:'token'},sources:new Map(),
    savedBlobs:new Map([['p:o:f',new Blob(['hello'])]]),
    savedUrls:new Map([['p:o:f','blob:local']]),
    channel:{postMessage(m){window.messages.push(m)},close(){}}
  }; applyMirroredView({
    code:'5832',name:'Amber Fox',connected:true,roomEntry:'joined',
    peers:[{id:'p',name:'Phone',ready:true}],ownOffers:[],
    offers:[{peerId:'p',offerId:'o',files:[{id:'f',name:'done.bin',size:5,status:'complete'}]}],
    jobs:[{peerId:'p',offerId:'o',fileId:'f',name:'done.bin',size:5,received:5,
      status:'校验通过，点击保存',url:'blob:owner'}],diagnostics:{},feedback:'',feedbackError:false
  })`);
  t.run('releaseDownloadCache(state.jobs[0])');
  assert.equal(t.run('window.messages[0].action.kind'),'release-download');
  assert.equal(t.state.jobs.length,1,'follower waits for owner confirmation');
  t.run(`updateMirrorResources(mirroredRoom,{session:{id:'member',token:'token'},sources:[],
    saved:[],releasedJobKey:'p:o:f'})`);
  assert.equal(t.state.jobs.length,0);
  assert.equal(t.run('mirroredRoom.view.jobs.length'),0);
  assert.equal(t.run('mirroredRoom.savedBlobs.size'),0);
  assert.equal(t.run('mirroredRoom.savedUrls.size'),0);
  assert.equal(t.state.offers.get('p:o').files[0].status,'pending');
  assert.deepEqual(t.revokedUrls,['blob:local']);
  t.run('promoteMirroredRoom(mirroredRoom)');
  assert.equal(t.state.jobs.length,0,'released download cannot resurrect on immediate takeover');
});

test('a surviving room tab claims transport ownership and retains staged files and saved downloads', async () => {
  const t = harness();
  t.run("window.ownerMessages = []");
  t.run(`mirroredRoom = {
    code: '5832', transportTabId:'departing-owner',
    session: {id:'same-member-id',token:'same-member-token'},
    sources: new Map([['share-1',new Map([['file-1',new Blob(['source'])]])]]),
    savedBlobs: new Map([['remote:offer-2:received',new Blob(['saved'])]]),
    savedUrls: new Map([['remote:offer-2:received','blob:mirror-saved']]),
    channel: {postMessage(message){window.ownerMessages.push(message)},close(){}},
    view: {
      code:'5832', name:'Amber Fox',roomEntry:'resumed',transportTabId:'departing-owner',
      ownOffers:[{offerId:'share-1',ownerTabId:'surviving-tab',files:[{id:'file-1',name:'local.bin',size:6}]}],
      jobs:[
        {peerId:'remote',offerId:'offer-2',fileId:'received',name:'saved.bin',size:5,
         received:5,status:'校验通过，点击保存',url:'blob:owner-saved'},
        {peerId:'remote',offerId:'offer-2',fileId:'interrupted',name:'inflight.bin',size:5,
         received:2,status:'传输中',active:true,url:null},
      ],
    },
  }`);
  t.run('promoteMirroredRoom(mirroredRoom)');
  assert.equal(t.run('Boolean(mirroredRoom)'), false, 'second tab is promoted, not discarded');
  assert.equal(t.state.code, '5832');
  assert.equal(t.state.id, 'same-member-id');
  assert.equal(t.state.token, 'same-member-token');
  assert.equal(t.state.outbound.get('share-1').get('file-1').size, 6);
  assert.equal(t.state.ownOffers[0].files[0].name, 'local.bin');
  assert.equal(t.state.jobs[0].url, 'blob:mirror-saved',
    'a saved download can continue using a URL owned by the surviving tab');
  assert.equal(t.state.jobs[0].blob.size, 5);
  assert.equal(t.state.jobs[1].status, '等待连接恢复后重新接收',
    'the interrupted job waits for an exact source offer before starting over');
  assert.equal(t.state.jobs[1].recovering, true);
  assert.equal(t.state.queue.length, 0);
  assert.equal(t.state.active, null);
  assert.equal(t.FakeWebSocket.sockets.length, 1, 'one new socket takes over the room');
  t.FakeWebSocket.sockets[0].open();
  assert.deepEqual({...t.FakeWebSocket.sockets[0].sent[0]},
    {type:'enter',code:'5832',name:'Amber Fox',id:'same-member-id',token:'same-member-token'});
});

test('surviving tab File handoff remains authoritative without a newer UI snapshot', () => {
  const t = harness();
  const initial = {
    code:'5832', name:'Amber Fox', connected:true, roomEntry:'created',
    peers:[], ownOffers:[], offers:[], jobs:[], diagnostics:{}, feedback:'', feedbackError:false,
  };
  t.run(`mirroredRoom = {
    code:'5832', session:null, transportTabId:'departing-owner',
    savedBlobs:new Map(), savedUrls:new Map(),
    sources:new Map(), channel:{postMessage(){},close(){}},
    view:null
  }`);
  t.run('applyMirroredView(' + JSON.stringify(initial) + ')');
  assert.equal(t.state.ownOffers.length, 0);
  t.run(`updateMirrorResources(mirroredRoom, {
    code:'5832', session:{id:'member-id',token:'member-token'},
    sources:[{offerId:'share-a',files:[{fileId:'file-a',file:new Blob(['actual-bytes'])}]}],
    ownOffers:[{offerId:'share-a',ownerTabId:'surviving-tab',files:[{id:'file-a',name:'fast.bin',size:12}]}],
    saved:[],
  })`);
  assert.equal(t.state.ownOffers[0]?.files[0]?.name, 'fast.bin',
    'share metadata must arrive with File handle even before throttled UI update');
  assert.equal(t.state.outbound.size, 0, 'follower must not run a second P2P sender yet');
  t.run('applyMirroredView(' + JSON.stringify(initial) + ')');
  assert.equal(t.state.ownOffers[0]?.files[0]?.name, 'fast.bin',
    'a late old UI snapshot must not erase a newer source handoff');
  t.run('promoteMirroredRoom(mirroredRoom)');
  assert.equal(t.state.ownOffers[0]?.files[0]?.name, 'fast.bin',
    'promoted owner retains file even without a subsequent UI snapshot');
  assert.equal(t.state.outbound.get('share-a')?.get('file-a')?.size, 12);
  assert.equal(t.state.id, 'member-id');
  assert.equal(t.FakeWebSocket.sockets.length, 1);
});


function dedupHarness() {
  const t = harness({realChecksum:true});
  t.run(`state.code='5832';window.seq=0;
    crypto.randomUUID=()=> 'unique-'+(++window.seq);
    window.file=(name,contents,lastModified=1)=>Object.assign(new Blob([contents]),{name,lastModified});
    window.shelf=()=>state.ownOffers.flatMap(o=>o.files.map(f=>({offerId:o.offerId,...f})));
  `);
  return t;
}

test('device shelf skips only identical same-name content, across batches and within a selection', async () => {
  const t=dedupHarness();
  await t.run("shareFiles([window.file('a.txt','one',1)])");
  const original=t.run('window.shelf()[0]');
  await t.run("shareFiles([window.file('a.txt','one',2),window.file('a.txt','two',1),window.file('copy.txt','one'),window.file('a.txt','two',9)])");
  assert.deepEqual(Array.from(t.run('window.shelf()'),f=>f.name),['a.txt','a.txt','copy.txt']);
  assert.equal(t.elements.get('toast-message').textContent,'已添加 2 个文件，跳过 2 个重复文件');
  assert.equal(t.run('window.shelf()[0].id'),original.id);
  assert.equal(t.run('state.outbound.get(window.shelf()[0].offerId).get(window.shelf()[0].id).lastModified'),1);
  assert.ok(Array.from(t.run('window.shelf()')).every(f=>!Object.hasOwn(f,'hash')&&!Object.hasOwn(f,'sha256')));
  t.run('homeEnglish=true');
  await t.run("shareFiles([window.file('a.txt','one'),window.file('a.txt','two')])");
  assert.equal(t.run('window.shelf().length'),3);
  assert.equal(t.elements.get('toast-message').textContent,'These files are already shared.');
  assert.equal(t.run("uiText('已添加 1 个文件，跳过 2 个重复文件')"),'Added 1 file, skipped 2 duplicates.');
});

test('device shelf retains zero-byte files and allows a withdrawn file to be shared again', async () => {
  const t=dedupHarness();
  await t.run("shareFiles([window.file('empty.txt',''),window.file('empty.txt',''),window.file('other.txt','')])");
  assert.deepEqual(Array.from(t.run('window.shelf()'),f=>f.name),['empty.txt','other.txt']);
  const previous=t.run('window.shelf()[0].id');
  t.run('withdrawSharedFile(window.shelf()[0].offerId,window.shelf()[0].id)');
  await t.run("shareFiles([window.file('empty.txt','')])");
  assert.deepEqual(Array.from(t.run('window.shelf()'),f=>f.name),['other.txt','empty.txt']);
  assert.notEqual(t.run('window.shelf()[1].id'),previous);
});

test('device shelf serializes concurrent owner and follower additions without leaking digests', async () => {
  const t=dedupHarness();
  t.run(`window.events=[];ownerRoomChannel={code:'5832',channel:{
      postMessage(msg){window.events.push(msg)},close(){}
    }};
    shareFiles([window.file('a.txt','one')]);
    handleMirroredAction({kind:'share',files:[window.file('a.txt','one'),window.file('b.txt','two')]},'tab-B');
    handleMirroredAction({kind:'share',files:[window.file('b.txt','two'),window.file('a.txt','one')]},'tab-C');`);
  await t.run('shareQueue');
  assert.deepEqual(Array.from(t.run('window.shelf()'),f=>f.name),['a.txt','b.txt']);
  assert.equal(t.state.ownOffers[1].ownerTabId,'tab-B');
  assert.equal(t.elements.get('toast-message').textContent,'文件已分享，无需重复添加');
  assert.equal(t.run("JSON.stringify(window.events).includes('sha256')"),false);
  const digest=createHash('sha256').update('one').digest('hex');
  assert.equal(t.run('JSON.stringify(window.events)').includes(digest),false);
});

test('device shelf preserves unverifiable files instead of treating metadata as proof', async () => {
  const t=dedupHarness();
  await t.run("shareFiles([window.file('a.txt','one')])");
  await t.run(`shareFiles([{name:'a.txt',size:3,lastModified:1,arrayBuffer:async()=>{throw Error('read failed')}}])`);
  assert.equal(t.run('window.shelf().length'),2);
  assert.equal(t.elements.get('toast').dataset.tone,'warning');
  assert.match(t.elements.get('toast-message').textContent,/无法确认是否重复/);
  assert.match(t.run("homeEnglish=true;uiText(lastToastText)"),/could not be verified/);
});

test('a withdrawal during hashing cannot cause the replacement to be skipped', async () => {
  const t=dedupHarness();
  await t.run("shareFiles([window.file('a.txt','one')])");
  t.run(`window.blocked=window.file('a.txt','one');window.blocked.arrayBuffer=()=>new Promise(resolve=>{window.releaseDigest=resolve});
    window.pending=shareFiles([window.blocked]);`);
  await flushUntil(()=>t.run('Boolean(window.releaseDigest)'));
  t.run('withdrawSharedFile(window.shelf()[0].offerId,window.shelf()[0].id)');
  t.run('window.releaseDigest(new Uint8Array([111,110,101]).buffer)');
  await t.run('window.pending');
  assert.equal(t.run('window.shelf().length'),1);
  assert.equal(t.run('state.outbound.get(window.shelf()[0].offerId).get(window.shelf()[0].id)===window.blocked'),true);
});

test('leaving during hashing cancels old selection and does not block a later room', async () => {
  const t=dedupHarness();
  await t.run("shareFiles([window.file('a.txt','one')])");
  t.run(`window.blocked=window.file('a.txt','one');window.blocked.arrayBuffer=()=>new Promise(resolve=>{window.releaseDigest=resolve});
    window.pending=shareFiles([window.blocked,window.file('old.txt','old')]);`);
  await flushUntil(()=>t.run('Boolean(window.releaseDigest)'));
  t.run("leaveRoomLocally();state.code='5832';state.leaving=false");
  await t.run("shareFiles([window.file('fresh.txt','new')])");
  t.run('window.releaseDigest(new Uint8Array([111,110,101]).buffer)');
  await t.run('window.pending');
  assert.deepEqual(Array.from(t.run('window.shelf()'),f=>f.name),['fresh.txt']);
});

test('T04-new: closing one follower tab keeps all replicated device file offers', () => {
  const t=harness();
  t.run(`window.events=[];
    globalThis.BroadcastChannel = class {
      constructor(name){this.name=name}
      postMessage(message){window.events.push(message)}
      close(){}
    };
    window.BroadcastChannel=globalThis.BroadcastChannel;
    state.code='5832';
    state.ownOffers=[
      {offerId:'from-A',ownerTabId:localRoomTabId,files:[{id:'a',name:'a.txt',size:1}]},
      {offerId:'from-B',ownerTabId:'tab-B',files:[{id:'b',name:'b.txt',size:1}]},
      {offerId:'from-C',ownerTabId:'tab-C',files:[{id:'c',name:'c.txt',size:1}]},
    ];
    state.outbound=new Map([
      ['from-A',new Map([['a',new Blob(['A'])]])],
      ['from-B',new Map([['b',new Blob(['B'])]])],
      ['from-C',new Map([['c',new Blob(['C'])]])],
    ]);
    startOwnerRoomChannel('5832');
    ownerRoomChannel.channel.onmessage({data:{type:'tab-left',code:'5832',tabId:'tab-C'}})`);
  assert.deepEqual([...t.state.ownOffers].map(x=>x.offerId), ['from-A','from-B','from-C']);
  assert.deepEqual([...t.state.outbound.keys()], ['from-A','from-B','from-C']);
  assert.equal(t.state.outbound.get('from-C').get('c').size,1,
    'closing the selecting tab must not invalidate its room-shared Blob');
  // An explicit removal still withdraws only that selected file.
  t.run("withdrawSharedFile('from-C','c')");
  assert.deepEqual([...t.state.outbound.keys()], ['from-A','from-B']);
});

test('T04-new: closing the transport-holding tab keeps that tab shared files in the room', () => {
  const t=harness();
  t.run(`window.events=[];state.code='5832';
    ownerRoomChannel={code:'5832',channel:{postMessage(msg){window.events.push(msg)},close(){}}};
    state.ownOffers=[{offerId:'owned-by-A',ownerTabId:localRoomTabId,
      files:[{id:'a',name:'a.txt',size:1}]}];
    state.outbound=new Map([['owned-by-A',new Map([['a',new Blob(['A'])]])]]);
    window.handlers.pagehide()`);
  assert.equal(t.state.ownOffers.length,1);
  assert.equal(t.state.outbound.get('owned-by-A')?.get('a')?.size,1);
  assert.ok(t.run("window.events.some(event=>event.type==='handoff')"),
    'the outgoing controller should enqueue its existing shared File handles to siblings');
});

test('T04-new: promoted tab retains every replicated file, including departed tab sources', () => {
  const t = harness();
  t.run(`mirroredRoom = {
    code:'5832',transportTabId:'tab-A',
    session:{id:'member-1',token:'token-1'},
    sources:new Map([
      ['from-A',new Map([['A-file',new Blob(['owned by A'])]])],
      ['from-B',new Map([['B-file',new Blob(['owned by B'])]])],
      ['from-C',new Map([['C-file',new Blob(['owned by C'])]])],
    ]),
    savedBlobs:new Map(),savedUrls:new Map(),
    channel:{postMessage(){},close(){}},
    view:{
      code:'5832',transportTabId:'tab-A',name:'Amber Fox',roomEntry:'resumed',
      ownOffers:[
        {offerId:'from-A',ownerTabId:'tab-A',files:[{id:'A-file',name:'a.bin',size:10}]},
        {offerId:'from-B',ownerTabId:'tab-B',files:[{id:'B-file',name:'b.bin',size:10}]},
        {offerId:'from-C',ownerTabId:'tab-C',files:[{id:'C-file',name:'c.bin',size:10}]},
      ],jobs:[],
    },
  }`);
  t.run("promoteMirroredRoom(mirroredRoom)");
  assert.deepEqual([...t.state.ownOffers].map(o=>o.offerId), ['from-A','from-B','from-C']);
  assert.deepEqual([...t.state.outbound.keys()], ['from-A','from-B','from-C']);
  assert.equal(t.state.outbound.get('from-A')?.get('A-file')?.size,10,
    'replicated File remains available after the selecting transport tab closes');
  assert.equal(t.FakeWebSocket.sockets.length,1,'room transport reconnect remains enabled');
});


test('explicit Leave in transport tab broadcasts group exit and releases the room', () => {
  const t = harness();
  t.run(`window.groupEvents = [];
    state.code = '5832';
    currentRoomExitRevision = readRoomExitRevision('5832');
    ownerRoomChannel = {
      code:'5832', heartbeat:null,
      channel:{postMessage(msg){window.groupEvents.push(msg)}, close(){}},
    };
    roomTabLease = {code:'5832',release(){window.lockReleased=true}};
    state.ownOffers=[{offerId:'from-A',ownerTabId:localRoomTabId,files:[{id:'f',name:'a.bin',size:1}]}];
    state.outbound=new Map([['from-A',new Map([['f',new Blob(['a'])]])]]);
    document.getElementById('leave-room').onclick();`);
  assert.equal(t.state.code, '');
  assert.equal(t.state.ownOffers.length, 0);
  assert.equal(t.state.outbound.size, 0);
  assert.equal(t.run('window.lockReleased'), true);
  assert.equal(t.run("window.groupEvents.filter(x => x.type === 'leave-all').length"), 1);
  assert.equal(t.run("window.groupEvents.filter(x => x.type === 'owner-changing').length"), 0,
    'intentional group Leave must not ask a follower to take over');
  assert.notEqual(t.run("readRoomExitRevision('5832')"), '',
    'persistent per-room exit revision guards delayed tabs');
});

test('explicit Leave in a mirrored tab exits the whole group, not tab-left only', () => {
  const t = harness();
  t.run(`window.groupEvents = [];
    state.code='5832';
    currentRoomExitRevision = readRoomExitRevision('5832');
    mirroredRoom = {
      code:'5832', savedUrls:new Map(), exitRevision:currentRoomExitRevision,
      channel:{postMessage(msg){window.groupEvents.push(msg)},close(){}},
      takeoverAbort:{abort(){window.abortCalled=true}},
      watchdog:null,
    };
    document.getElementById('leave-room').onclick();`);
  assert.equal(t.state.code, '');
  assert.equal(t.run('mirroredRoom'), null);
  assert.equal(t.run('window.abortCalled'), true);
  assert.equal(t.run("window.groupEvents.filter(x => x.type === 'leave-all').length"), 1);
  assert.equal(t.run("window.groupEvents.filter(x => x.type === 'tab-left').length"), 0);
  assert.notEqual(t.run("readRoomExitRevision('5832')"), '');
});

test('closing a mirrored view never sets the deliberate room-exit marker', () => {
  const t = harness();
  t.run(`window.events = [];
    mirroredRoom = {
      code:'5832',savedUrls:new Map(),
      channel:{postMessage(msg){window.events.push(msg)},close(){}},
      watchdog:null,
    };
    closeMirroredRoom();`);
  assert.equal(t.run("window.events.filter(x => x.type === 'tab-left').length"), 0,
    'normal tab close must not announce source withdrawal');
  assert.equal(t.run("window.events.filter(x => x.type === 'leave-all').length"), 0);
  assert.equal(t.run("readRoomExitRevision('5832')"), '');
});

test('receiver tab takeover restarts active and queued files only when original source returns', async () => {
  const t = harness();
  t.run("mirroredRoom={code:'5832', transportTabId:'departed-tab', session:{id:'receiver',token:'token'},sources:new Map(),savedBlobs:new Map(),savedUrls:new Map(),channel:{postMessage(){},close(){}},view:{code:'5832',name:'Amber Fox',roomEntry:'resumed',ownOffers:[],jobs:[{peerId:'old-sender',offerId:'offer-a',fileId:'f1',name:'first.bin',size:9,received:5,status:'传输中',active:true,queued:false,cancelled:false,url:null},{peerId:'old-sender',offerId:'offer-b',fileId:'f2',name:'second.bin',size:3,received:0,status:'排队中',active:false,queued:true,cancelled:false,url:null},{peerId:'old-sender',offerId:'offer-c',fileId:'f3',name:'cancelled.bin',size:4,received:0,status:'已取消',active:false,queued:false,cancelled:true,url:null}]}}");
  t.run('promoteMirroredRoom(mirroredRoom)');
  assert.equal(t.state.jobs[0].status,'等待连接恢复后重新接收');
  assert.equal(t.state.jobs[0].received,0,'partial bytes are dropped');
  assert.equal(t.state.jobs[1].recovering,true);
  assert.equal(t.state.jobs[2].recovering,false,'user cancellation must be respected');
  assert.equal(t.state.active,null);
  assert.equal(t.state.queue.length,0);
  assert.equal(t.FakeWebSocket.sockets.length,1,'only one new transport owner');
  t.run("window.sent=[]; state.peers.set('sender-new',{id:'sender-new',name:'Phone',ready:true,reason:'文件直连就绪',channel:{readyState:'open',send(message){window.sent.push(JSON.parse(message))}},pc:{connectionState:'connected',iceConnectionState:'connected',close(){}}})");
  await t.run("receiveChannel(state.peers.get('sender-new'),JSON.stringify({kind:'file-list',offerId:'offer-wrong',files:[{id:'f1',name:'first.bin',size:9}]}))");
  assert.equal(t.state.jobs[0].recovering,true,'different offer never restarts the download');
  assert.equal(t.run('window.sent.length'),0);
  await t.run("receiveChannel(state.peers.get('sender-new'),JSON.stringify({kind:'file-list',offerId:'offer-a',files:[{id:'f1',name:'first.bin',size:9}]}))");
  assert.equal(t.state.jobs[0].recovering,false);
  assert.equal(t.state.jobs[0].peerId,'sender-new');
  assert.equal(t.state.jobs[0].status,'等待发送端');
  assert.equal(t.state.jobs[0].received,0);
  assert.equal(t.run('window.sent.filter(x=>x.kind==="request-file").length'),1);
  await t.run("receiveChannel(state.peers.get('sender-new'),JSON.stringify({kind:'file-list',offerId:'offer-b',files:[{id:'f2',name:'second.bin',size:3}]}))");
  await t.run("receiveChannel(state.peers.get('sender-new'),JSON.stringify({kind:'file-list',offerId:'offer-c',files:[{id:'f3',name:'cancelled.bin',size:4}]}))");
  assert.equal(t.state.jobs[1].recovering,false);
  assert.equal(t.state.jobs[1].status,'排队中','second file remains in sequential queue');
  assert.equal(t.state.queue.length,1);
  assert.equal(t.state.jobs[2].status,'已取消');
  await t.run("receiveChannel(state.peers.get('sender-new'),JSON.stringify({kind:'file-list',offerId:'offer-a',files:[{id:'f1',name:'first.bin',size:9}]}))");
  assert.equal(t.run('window.sent.filter(x=>x.kind==="request-file").length'),1,
    'a duplicate catalog never triggers a second download');
});

test('a canceled automatic takeover receive must not start after its source reappears', async () => {
  const t = harness();
  t.run("state.code='5832';state.jobs=[{peerId:'sender',offerId:'offer-a',fileId:'f1',name:'file.bin',size:4,status:'等待连接恢复后重新接收',received:0,chunks:[],cancelled:false,recovering:true,url:null}];cancelJob(state.jobs[0])");
  assert.equal(t.state.jobs[0].status,'已取消');
  assert.equal(t.state.jobs[0].recovering,false);
  t.run("window.sent=[];state.peers.set('sender',{id:'sender',name:'Peer',ready:true,channel:{readyState:'open',send(message){window.sent.push(JSON.parse(message))}}})");
  await t.run("receiveChannel(state.peers.get('sender'),JSON.stringify({kind:'file-list',offerId:'offer-a',files:[{id:'f1',name:'file.bin',size:4}]}))");
  assert.equal(t.state.jobs[0].status,'已取消');
  assert.equal(t.run('window.sent.length'),0);
});


test('recovery re-request streams and verifies full file bytes over the existing P2P controller', async () => {
  const t = await linkedFilePeers({realChecksum:true});
  const bytes = new Blob(['hello']);
  t.sender.state.outbound.set('resumed-offer',new Map([['resumed-file',bytes]]));
  t.sender.state.ownOffers.push({offerId:'resumed-offer',
    files:[{id:'resumed-file',name:'resume-test.bin',size:bytes.size}]});
  t.receiver.state.jobs.push({
    peerId:'sender',offerId:'resumed-offer',fileId:'resumed-file',
    name:'resume-test.bin',size:bytes.size,received:0,chunks:[],
    status:'等待连接恢复后重新接收',cancelled:false,recovering:true,url:null,
  });
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存',4000);
  assert.equal(t.receiver.state.jobs[0].received,bytes.size);
  assert.equal(t.receiver.state.jobs[0].recovering,false);
  assert.equal(t.receiver.state.jobs.length,1,'restart reuses the original job');
  assert.equal(t.receiver.savedBlobs.length,1,'successful re-receive creates a single verified Save Blob');
  assert.equal(await t.receiver.savedBlobs[0].text(),'hello');
  assert.equal(t.receiver.state.jobs[0].url,'blob:test-file');
  assert.equal(t.receiver.state.queue.length,0);
  assert.equal(t.receiver.state.active,null);
});

test('T03: first handoff auto-receive hits a still-busy sender, then succeeds without a manual retry', async () => {
  const t=await linkedFilePeers({realChecksum:true});
  const bytes=new Blob(['verified payload after takeover']);
  t.sender.state.outbound.set('recover-offer',new Map([['recover-file',bytes]]));
  t.sender.state.ownOffers.push({offerId:'recover-offer',
    files:[{id:'recover-file',name:'recover.bin',size:bytes.size}]});
  // The previous transfer's sender task may still be unwinding when the
  // replacement receiver's freshly verified DataChannel requests this file.
  t.a.sending.set('recover-file',{cancelled:false});
  t.receiver.state.jobs.push({peerId:'old-sender',offerId:'recover-offer',
    fileId:'recover-file',name:'recover.bin',size:bytes.size,received:5,
    chunks:[],status:'等待连接恢复后重新接收',cancelled:false,recovering:true,url:null});
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>t.senderMessages.some(x=>typeof x==='string' &&
    JSON.parse(x).kind==='file-error'));
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('自动重试'));
  assert.equal(t.receiver.state.jobs.length,1);
  assert.equal(t.receiver.state.jobs[0].received,0);
  assert.equal(t.receiver.state.jobs[0].url,null);
  t.a.sending.delete('recover-file');
  const retry=[...t.receiver.transportTimers.entries()].find(([,timer])=>timer.ms===2000);
  assert.ok(retry,'only a handoff receive may schedule this bounded retry');
  t.receiver.timers.delete(retry[0]);
  retry[1].cb();
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存',4000);
  assert.equal(t.receiver.state.jobs.length,1);
  assert.equal(t.receiver.savedBlobs.length,1);
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(bytes));
});

test('T03: auto-retries are bounded and Cancel while waiting prevents the next request', async () => {
  const t=await linkedFilePeers();
  const bytes=new Blob(['hello']);
  t.sender.state.outbound.set('recover-offer',new Map([['recover-file',bytes]]));
  t.sender.state.ownOffers.push({offerId:'recover-offer',
    files:[{id:'recover-file',name:'recover.bin',size:bytes.size}]});
  t.a.sending.set('recover-file',{cancelled:false});
  t.receiver.state.jobs.push({peerId:'old-sender',offerId:'recover-offer',
    fileId:'recover-file',name:'recover.bin',size:bytes.size,received:1,
    chunks:[],status:'等待连接恢复后重新接收',cancelled:false,recovering:true,url:null});
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('自动重试'));
  const first=[...t.receiver.transportTimers.entries()].find(([,timer])=>timer.ms===2000);
  assert.ok(first);
  t.receiver.timers.delete(first[0]);first[1].cb();
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('自动重试') &&
    t.receiver.run('state.jobs[0].handoffRetryCount')===2);
  const second=[...t.receiver.transportTimers.entries()].find(([,timer])=>timer.ms===5000);
  assert.ok(second,'second retry must be delayed and bounded');
  t.receiver.run('cancelJob(state.jobs[0])');
  assert.equal(t.receiver.state.jobs[0].status,'已取消');
  assert.equal(t.receiver.timers.has(second[0]),false,'cancel removes scheduled retry');
  const sent=t.receiverMessages.filter(x=>typeof x==='string' &&
    JSON.parse(x).kind==='request-file').length;
  second[1].cb();await new Promise(resolve=>setImmediate(resolve));
  assert.equal(t.receiverMessages.filter(x=>typeof x==='string' &&
    JSON.parse(x).kind==='request-file').length,sent);
});

test('T03: normal downloads and unsafe-route errors never auto-retry', async () => {
  const t=await linkedFilePeers();
  const bytes=new Blob(['hello']);
  t.sender.state.outbound.set('offer-a',new Map([['f1',bytes]]));
  t.receiver.state.offers.set('sender:offer-a',{peerId:'sender',offerId:'offer-a',
    files:[{id:'f1',name:'original.bin',size:bytes.size,status:'pending'}]});
  t.a.sending.set('f1',{cancelled:false});
  t.receiver.run('acceptFile(state.offers.get("sender:offer-a"),state.offers.get("sender:offer-a").files[0])');
  await flushUntil(()=>t.receiver.state.jobs[0].status.startsWith('失败：'));
  assert.equal([...t.receiver.transportTimers.values()].some(x=>x.ms===2000||x.ms===5000),false);
  t.receiver.state.jobs[0].fromHandoff=true;
  t.receiver.run('retryJob(state.jobs[0])');
  await flushUntil(()=>t.receiver.state.jobs[0].status.startsWith('失败：'));
  assert.equal([...t.receiver.transportTimers.values()].some(x=>x.ms===2000||x.ms===5000),false,
    'manual retry does not inherit auto-retry privilege');
  t.receiver.run("state.jobs[0].fromHandoff=true; state.jobs[0].handoffRetryCount=0");
  t.receiver.state.jobs[0].status='等待发送端';
  t.receiver.state.active=t.receiver.state.jobs[0];
  t.receiver.run("failActive('文件启动前路径检查失败（unsafe-route）')");
  assert.match(t.receiver.state.jobs[0].status,/unsafe-route/);
  assert.equal([...t.receiver.transportTimers.values()].some(x=>x.ms===2000||x.ms===5000),false);
});


test('T03: keepalive timeout preserves active and queued receive intents for verified catalog replay', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  const active={peerId:'sender-old',offerId:'offer-a',fileId:'file-a',name:'first.bin',
    size:8,received:3,chunks:[new Uint8Array([1,2,3])],status:'传输中',
    cancelled:false,url:null};
  const queued={peerId:'sender-old',offerId:'offer-b',fileId:'file-b',name:'second.bin',
    size:4,received:0,chunks:[],status:'排队中',cancelled:false,url:null};
  const done={peerId:'sender-old',offerId:'offer-c',fileId:'file-c',name:'done.bin',
    size:5,received:5,status:'校验通过，点击保存',url:'blob:already-verified',cancelled:false};
  const canceled={peerId:'sender-old',offerId:'offer-d',fileId:'file-d',name:'no.bin',
    size:5,received:0,status:'已取消',url:null,cancelled:true};
  const priorFailure={peerId:'sender-old',offerId:'offer-e',fileId:'file-e',name:'bad.bin',
    size:5,received:0,status:'失败：文件 SHA-256 校验失败，已丢弃数据',url:null,cancelled:false};
  t.state.jobs.push(active,queued,done,canceled,priorFailure);
  t.state.active=active;
  t.state.queue.push(queued);
  t.run("armJobTimer(state.active,20000,'传输停滞超时')");
  t.run("signalRecover('keepalive-timeout')");
  assert.equal(t.state.ws,null);
  assert.equal(t.state.active,null);
  assert.equal(t.state.queue.length,0);
  assert.equal(active.recovering,true);
  assert.equal(active.received,0,'partial bytes must be discarded after socket loss');
  assert.equal(active.chunks.length,0);
  assert.equal(queued.recovering,true,'queued receives must retain user intent');
  assert.equal(queued.status,'等待连接恢复后重新接收');
  assert.equal(done.url,'blob:already-verified','verified Save blob remains untouched');
  assert.equal(canceled.status,'已取消');
  assert.equal(priorFailure.status,'失败：文件 SHA-256 校验失败，已丢弃数据',
    'pre-existing terminal failure must never revive');
  assert.equal(t.transportTimers.size,3,'reconnect and two bounded receive waits; old file watchdog cleared');
  assert.equal(active.peerRecoveryCount,1);
  assert.ok(t.timers.has(active.handoffRetryTimer));
  assert.ok(t.timers.has(queued.handoffRetryTimer));

  fireReconnectTimer(t);
  const ws2=t.FakeWebSocket.sockets.at(-1);
  ws2.open();
  await t.run('handleServer({type:"welcome",code:"5832",id:"local-id",token:"local-token",generation:"new-gen",name:"Amber Fox",peers:[],created:false})');
  assert.equal(t.run('diagnosticsSnapshot().roomEntry'),'resumed');
  t.run(`window.sentOnRecoveredChannel=[];state.peers.set('sender-new',{
    id:'sender-new',name:'Phone',ready:true,channel:{readyState:'open',
    send(message){window.sentOnRecoveredChannel.push(JSON.parse(message))}},
    pc:{connectionState:'connected',iceConnectionState:'connected',close(){}}})`);
  await t.run("receiveChannel(state.peers.get('sender-new'),JSON.stringify({kind:'file-list',offerId:'offer-a',files:[{id:'file-a',name:'first.bin',size:8}]}))");
  assert.equal(active.recovering,false);
  assert.equal(active.peerId,'sender-new');
  assert.equal(active.status,'等待发送端');
  assert.equal(t.run("window.sentOnRecoveredChannel.filter(m=>m.kind==='request-file').length"),1);
  await t.run("receiveChannel(state.peers.get('sender-new'),JSON.stringify({kind:'file-list',offerId:'offer-b',files:[{id:'file-b',name:'second.bin',size:4}]}))");
  assert.equal(queued.recovering,false);
  assert.equal(queued.status,'排队中');
  assert.equal(t.state.queue.length,1);
  assert.equal(t.run("window.sentOnRecoveredChannel.filter(m=>m.kind==='request-file').length"),1,
    'queued request must not start until active transfer finishes');
  await t.run("receiveChannel(state.peers.get('sender-new'),JSON.stringify({kind:'file-list',offerId:'offer-e',files:[{id:'file-e',name:'bad.bin',size:5}]}))");
  assert.equal(priorFailure.status,'失败：文件 SHA-256 校验失败，已丢弃数据');
});

test('signal loss before any bytes: five-file queue keeps a finite original recovery window',async()=>{
  const t=harness();
  t.run('window.now=1000;Date=class extends Date{static now(){return window.now;}};connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  const jobs=Array.from({length:5},(_,i)=>({peerId:'sender',offerId:'offer-five',
    fileId:'f'+i,name:'file-'+i+'.bin',size:32768,received:0,chunks:[],
    status:i?'排队中':'等待发送端',url:null,cancelled:false}));
  const done={peerId:'sender',offerId:'offer-done',fileId:'done',name:'done.bin',
    size:5,received:5,status:'校验通过，点击保存',url:'blob:verified',cancelled:false};
  t.state.jobs.push(...jobs,done);
  t.state.active=jobs[0];
  t.state.queue.push(...jobs.slice(1));
  t.FakeWebSocket.sockets[0].close();
  assert.equal(t.state.active,null);
  assert.equal(t.state.queue.length,0);
  for(const job of jobs){
    assert.equal(job.recovering,true);
    assert.equal(job.peerRecoveryUntil,91000);
    assert.equal(t.timers.get(job.handoffRetryTimer).ms,90000);
  }
  assert.equal(jobs[0].peerRecoveryCount,1);
  assert.equal(jobs[1].peerRecoveryCount||0,0,'queued jobs have not attempted a transfer');
  // A failed socket reconnect must not refresh the original wait window.
  t.run('window.now=21000');
  fireReconnectTimer(t);
  t.FakeWebSocket.sockets.at(-1).close();
  for(const job of jobs){
    assert.equal(job.peerRecoveryUntil,91000);
    assert.equal(t.timers.get(job.handoffRetryTimer).ms,70000);
  }
  assert.equal(jobs[0].peerRecoveryCount,1);
  t.run('cancelJob(state.jobs[4])');
  assert.equal(jobs[4].status,'已取消');
  // Simulate catalog replay first when timers were delayed by suspension.
  t.run('window.now=91001');
  fireReconnectTimer(t);
  await join(t,t.FakeWebSocket.sockets.at(-1),'gen-recovered');
  t.run(`window.sent=[];state.peers.set('sender',{id:'sender',name:'Phone',
    ready:true,channel:{readyState:'open',send(data){window.sent.push(JSON.parse(data));}},
    pc:{connectionState:'connected',iceConnectionState:'connected',close(){}}})`);
  const files=jobs.map(j=>({id:j.fileId,name:j.name,size:j.size}));
  await t.run('receiveChannel(state.peers.get("sender"),'+JSON.stringify(JSON.stringify({kind:'file-list',offerId:'offer-five',files}))+')');
  for(const job of jobs.slice(0,4)){
    assert.equal(job.recovering,false);
    assert.equal(job.status,'失败：连接恢复超时，请手动重试');
    assert.equal(job.handoffRetryTimer,null);
  }
  assert.equal(jobs[4].status,'已取消');
  assert.equal(done.url,'blob:verified');
  assert.equal(t.state.active,null);
  assert.equal(t.run('window.sent.filter(m=>m.kind==="request-file").length'),0);
  assert.ok(t.state.offers.get('sender:offer-five').files.every(f=>f.status==='failed'));
  t.run('retryJob(state.jobs[0])');
  assert.equal(t.state.active,jobs[0]);
  assert.equal(jobs[0].peerRecoveryCount,0);
  assert.equal(jobs[0].peerRecoveryUntil,null);
  assert.equal(t.run('window.sent.filter(m=>m.kind==="request-file").length'),1);
});

test('R12: six-file queue expires on its original recovery deadline',async()=>{
  const t=harness();
  t.run('window.now=1000;Date=class extends Date{static now(){return window.now;}};connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  const jobs=Array.from({length:6},(_,i)=>({peerId:'sender',offerId:'offer-six',
    fileId:'f'+i,name:'file-'+i+'.bin',size:32768,received:0,chunks:[],
    status:i?'排队中':'等待发送端',url:null,cancelled:false}));
  const done={peerId:'sender',offerId:'offer-done',fileId:'done',name:'done.bin',
    size:5,received:5,status:'校验通过，点击保存',url:'blob:verified',cancelled:false};
  t.state.jobs.push(done,...jobs);
  t.state.active=jobs[0];
  t.state.queue.push(...jobs.slice(1));
  t.FakeWebSocket.sockets[0].close();
  assert.equal(t.state.active,null);
  assert.equal(t.state.queue.length,0);
  for(const job of jobs){
    assert.equal(job.recovering,true);
    assert.equal(job.peerRecoveryUntil,91000);
    assert.equal(t.timers.get(job.handoffRetryTimer).ms,90000);
  }
  assert.equal(jobs[0].peerRecoveryCount,1);
  assert.equal(jobs[1].peerRecoveryCount||0,0,'queued jobs have not attempted a transfer');
  // A failed socket reconnect must not refresh the original wait window.
  t.run('window.now=21000');
  fireReconnectTimer(t);
  t.FakeWebSocket.sockets.at(-1).close();
  for(const job of jobs){
    assert.equal(job.peerRecoveryUntil,91000);
    assert.equal(t.timers.get(job.handoffRetryTimer).ms,70000);
  }
  assert.equal(jobs[0].peerRecoveryCount,1);
  // Let half the actual registered timer callbacks fire; leave the others
  // pending to model browser timer delay while the original sender returns.
  t.run('window.now=91001');
  for(const job of jobs.slice(0,3)){
    const id=job.handoffRetryTimer, timer=t.timers.get(id);
    assert.equal(timer.ms,70000);
    t.timers.delete(id);
    timer.cb();
    assert.equal(job.status,'失败：连接恢复超时，请手动重试');
  }
  assert.ok(jobs.slice(3).every(job=>job.recovering));
  fireReconnectTimer(t);
  await join(t,t.FakeWebSocket.sockets.at(-1),'gen-recovered');
  t.run(`window.sent=[];state.peers.set('sender',{id:'sender',name:'Phone',
    ready:true,attemptHistory:[],startedAt:Date.now(),channel:{readyState:'open',send(data){window.sent.push(JSON.parse(data));}},
    pc:{connectionState:'connected',iceConnectionState:'connected',close(){}}})`);
  const files=jobs.map(j=>({id:j.fileId,name:j.name,size:j.size}));
  await t.run('receiveChannel(state.peers.get("sender"),'+JSON.stringify(JSON.stringify({kind:'file-list',offerId:'offer-six',files}))+')');
  for(const job of jobs){
    assert.equal(job.recovering,false);
    assert.equal(job.status,'失败：连接恢复超时，请手动重试');
    assert.equal(job.handoffRetryTimer,null);
  }
  assert.equal(t.state.queue.length,0);
  assert.ok(jobs.every(job=>!job.url));
  assert.equal(done.url,'blob:verified');
  assert.equal(t.state.active,null);
  assert.equal(t.run('window.sent.filter(m=>m.kind==="request-file").length'),0);
  assert.ok(t.state.offers.get('sender:offer-six').files.every(f=>f.status==='failed'));
  const report=t.run('diagnosticsSnapshot().receive');
  assert.equal(report.totalJobs,7);
  assert.equal(report.omittedJobs,1);
  assert.equal(report.recent.length,6);
  assert.deepEqual(Array.from(report.recent,record=>record.connectionRestarts),[1,0,0,0,0,0]);
  for(const record of report.recent){
    assert.equal(record.phase,'failed');
    assert.equal(record.failure,'recovery-timeout');
    assert.equal(record.recovery.terminal.reason,'recovery-timeout');
    assert.equal(record.saveReady,false);
  }
  assert.doesNotMatch(JSON.stringify(report),/file-\d|offer-six|blob:verified|sender"|done.bin/);
  t.run('retryJob(state.jobs[1])');
  assert.equal(t.state.active,jobs[0]);
  assert.equal(jobs[0].peerRecoveryCount,0);
  assert.equal(jobs[0].peerRecoveryUntil,null);
  assert.equal(t.run('window.sent.filter(m=>m.kind==="request-file").length'),1);
});

test('repeated confirmed socket losses before file-start exhaust the existing attempt budget',async()=>{
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  const job={peerId:'sender',offerId:'offer-zero',fileId:'f1',name:'zero-prefix.bin',
    size:32768,received:0,chunks:[],status:'等待发送端',url:null,cancelled:false};
  t.state.jobs.push(job);t.state.active=job;
  for(let n=1;n<=4;n++){
    t.FakeWebSocket.sockets.at(-1).close();
    assert.equal(job.peerRecoveryCount,n);
    assert.equal(job.recovering,n<=3);
    fireReconnectTimer(t);
    await join(t,t.FakeWebSocket.sockets.at(-1),'gen-'+n);
    t.run(`window.sent=[];state.peers.set('sender',{id:'sender',name:'Phone',
      ready:true,channel:{readyState:'open',send(data){window.sent.push(JSON.parse(data));}},
      pc:{connectionState:'connected',iceConnectionState:'connected',close(){}}})`);
    await t.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-list",offerId:"offer-zero",files:[{id:"f1",name:"zero-prefix.bin",size:32768}]}))');
    if(n<=3){
      assert.equal(t.state.active,job);
      assert.equal(job.status,'等待发送端');
      assert.equal(job.received,0);
      assert.equal(t.run('window.sent.filter(m=>m.kind==="request-file").length'),1);
    }else{
      assert.equal(t.state.active,null);
      assert.equal(job.status,'失败：连接多次中断，请手动重试');
      assert.equal(t.run('window.sent.filter(m=>m.kind==="request-file").length'),0);
      assert.equal(job.handoffRetryTimer,null);
    }
  }
  assert.equal(t.state.jobs.length,1,'reconnects never duplicate the receive job');
});

test('four peer removals exhaust only the interrupted file; untouched queue still completes',async()=>{
  const t=harness({realChecksum:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  const sourceFiles=['first','second','third','fourth','fifth','sixth'].map((id)=>({id,name:id+'.bin',size:5}));
  const catalog={kind:'file-list',offerId:'offer-batch',files:sourceFiles};
  const replay=()=>t.run('receiveChannel(state.peers.get("sender"),'+JSON.stringify(JSON.stringify(catalog))+')');
  const attach=async n=>{
    await t.run('createPeer("sender","Desktop",true,"gen-'+n+'")');
    t.run(`window.sent=[];{
      const p=state.peers.get('sender');p.ready=true;p.verified=true;
      p.channel.readyState='open';p.pc.connectionState='connected';
      p.pc.iceConnectionState='connected';
      p.channel.send=data=>window.sent.push(JSON.parse(data));
    }`);
    await replay();
  };
  const requests=()=>t.run('window.sent.filter(m=>m.kind==="request-file").map(m=>m.fileId)');
  await attach(0);
  t.run('state.offers.get("sender:offer-batch").files.forEach(file=>acceptFile(state.offers.get("sender:offer-batch"),file))');
  const [first,...waiting]=t.state.jobs;
  const [second]=waiting;
  assert.equal(t.state.active,first);
  for(let n=1;n<=4;n++){
    t.run('dropPeer("sender","gen-'+(n-1)+'")');
    assert.equal(first.peerRecoveryCount,n);
    for(const job of waiting){
      assert.equal(job.recovering,true);
      assert.equal(job.peerRecoveryCount||0,0);
      assert.ok(job.peerRecoveryUntil);
    }
    await attach(n);
    assert.equal(t.state.jobs.length,6);
    if(n<=3){
      assert.equal(t.state.active,first);
      assert.deepEqual(Array.from(requests()),['first']);
      assert.equal(t.state.queue.length,5);
    }else{
      assert.equal(first.status,'失败：连接多次中断，请手动重试');
      assert.equal(t.state.active,second);
      assert.deepEqual(Array.from(requests()),['second']);
      assert.equal(t.state.queue.length,4);
    }
  }
  for(const job of waiting){
    assert.equal(t.state.active,job);
    assert.equal(job.peerRecoveryCount||0,0);
    assert.equal(job.fromHandoff,false);
    const control=packet=>t.run('receiveChannel(state.peers.get("sender"),'+JSON.stringify(JSON.stringify(packet))+')');
    await control({kind:'file-start',offerId:'offer-batch',fileId:job.fileId,size:5});
    t.run("window.testFrame=new ArrayBuffer(5);new Uint8Array(window.testFrame).set([104,101,108,108,111]);handleBinary(state.peers.get('sender'),window.testFrame)");
    await control({kind:'file-end',offerId:'offer-batch',fileId:job.fileId,sha256:await realSha256Hex(new Blob(['hello']))});
    assert.equal(job.status,'校验通过，点击保存');
  }
  assert.deepEqual(Array.from(requests()),waiting.map(j=>j.fileId));
  assert.equal(t.state.active,null);
  assert.equal(t.state.queue.length,0);
  assert.equal(t.savedBlobs.length,5);
  for(const blob of t.savedBlobs)assert.equal(await blob.text(),'hello');
  assert.equal(t.state.jobs.length,6);
});

// Same-channel recovery must drain the old ordinary raw-frame send before
// restarting the authorized job. A catalog replay is not a drain ACK.
for (const trigger of ['RTC interruption','large RTC interruption','receiver stall','sender stall','unsafe stall']) {
test(trigger+' retains the verified prefix and queued intent; drains only after fresh path approval',async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  t.a.pc.getStats=async()=>goodPathStats();
  t.b.pc.getStats=async()=>goodPathStats();
  t.b.readyAt=Date.now();t.b.localReadySent=true;
  const large=trigger==='large RTC interruption';
  const rtc=trigger.endsWith('RTC interruption');
  const prefix=(large?9*1024*1024:0)+256*1024;
  const payload=new Uint8Array(prefix+123);
  for(let i=0;i<payload.length;i++)payload[i]=(i*29+Math.floor(i/251))%256;
  const original=new Blob([payload]);
  const second=new Blob(['queued next file']);
  let releaseRead,blocked=false;
  const source={size:original.size,slice(start,end){
    if(start===prefix&&!blocked){
      blocked=true;
      return {arrayBuffer:()=>new Promise(resolve=>{releaseRead=resolve;})};
    }
    return original.slice(start,end);
  },arrayBuffer:()=>original.arrayBuffer()};
  t.sender.state.outbound.set('offer-sleep',new Map([['f1',source],['f2',second]]));
  t.sender.state.ownOffers.push({offerId:'offer-sleep',files:[
    {id:'f1',name:'sleep.bin',size:original.size},{id:'f2',name:'queued.txt',size:second.size}]});
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>t.receiver.state.offers.has('sender:offer-sleep'));
  t.receiver.run('state.offers.get("sender:offer-sleep").files.forEach(f=>acceptFile(state.offers.get("sender:offer-sleep"),f))');
  await flushUntil(()=>Boolean(releaseRead)&&t.receiver.state.active?.received===prefix,10000);
  const [active,queued]=t.receiver.state.jobs;
  if(large){
    assert.equal(active.chunks.length,9+16);
    assert.ok(active.chunks.slice(0,9).every(c=>c instanceof Blob && c.size===1024*1024));
    assert.ok(active.chunks.slice(9).every(c=>c instanceof ArrayBuffer && c.byteLength===16384));
  }
  if (rtc) {
    t.b.pc.connectionState='disconnected';t.b.pc.onconnectionstatechange();
  } else if (trigger==='sender stall') {
    // Simulate the exact ordinary sender's terminal stall control while its
    // old source read is still unwinding. The drain must still gate retry.
    await t.receiver.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-error",fileId:"f1",message:"传输停滞超时"}))');
  } else {
    if (trigger==='unsafe stall') t.b.pc.getStats=async()=>goodPathStats('relay');
    const timer=t.receiver.timers.get(active.timer);
    assert.equal(timer.ms,30000);
    t.receiver.timers.delete(active.timer);timer.cb();
  }
  assert.equal(active.recovering,true);
  assert.equal(active.received,prefix,'retain the accepted prefix in the live page');
  assert.equal(queued.recovering,true);
  assert.equal(t.receiver.state.active,null);
  assert.equal(t.receiver.state.queue.length,0);
  assert.equal(t.receiver.state.offers.has('sender:offer-sleep'),false);
  if (trigger==='unsafe stall') {
    await flushUntil(()=>!t.b.recoveryCheckInFlight && t.b.routeInfo?.code==='non-host');
    assert.equal(t.b.ready,false);
    assert.equal(t.receiverMessages.filter(x=>typeof x==='string'&&JSON.parse(x).kind==='file-drain-request').length,0);
    assert.equal(t.receiverMessages.filter(x=>typeof x==='string'&&JSON.parse(x).kind==='request-file').length,1);
    assert.equal(t.receiver.savedBlobs.length,0);
    const recoveryTimer=t.receiver.timers.get(active.handoffRetryTimer);
    t.receiver.timers.delete(active.handoffRetryTimer);recoveryTimer.cb();
    assert.equal(active.status,'失败：连接恢复超时，请手动重试');
    releaseRead(await original.slice(prefix).arrayBuffer());
    await flushUntil(()=>t.a.sending.size===0);
    assert.equal(t.receiver.savedBlobs.length,0);
    return;
  }
  if (rtc) {
    t.b.pc.connectionState='connected';t.b.pc.onconnectionstatechange();
  }
  await flushUntil(()=>t.b.receiveDrain?.nonce && t.a.sending.get('f1')?.cancelled);
  const nonce=t.b.receiveDrain.nonce;
  const requestCount=()=>t.receiverMessages.filter(x=>typeof x==='string'&&JSON.parse(x).kind==='request-file').length;
  assert.equal(requestCount(),1);
  // Deliver stale raw bytes and an old/wrong ACK before the actual drain.
  await t.receiver.run('receiveChannel(state.peers.get("sender"),new ArrayBuffer(16384))');
  await t.receiver.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-drain-ack",nonce:"wrong"}))');
  assert.equal(t.b.receiveDrain.nonce,nonce);
  assert.equal(active.received,prefix);
  assert.equal(requestCount(),1);
  releaseRead(await original.slice(prefix).arrayBuffer());
  await flushUntil(()=>t.receiver.state.jobs.every(j=>j.status==='校验通过，点击保存'),6000);
  assert.equal(t.receiver.state.jobs.length,2);
  assert.equal(t.receiver.state.jobs[0],active);
  assert.equal(t.receiver.state.jobs[1],queued);
  assert.equal(requestCount(),3,'one original request and one restart per unfinished file');
  assert.equal(t.b.receiveDrain,null);
  assert.equal(active.peerRecoveryCount,1);
  assert.equal(queued.peerRecoveryCount||0,0,'waiting file has not spent a transfer attempt');
  assert.equal(queued.fromHandoff,false,'peer recovery does not enable tab handoff retries');
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
  assert.equal(await t.receiver.savedBlobs[1].text(),'queued next file');
  assert.equal(t.receiver.run('diagnosticsSnapshot().receive.recent[0].connectionRestarts'),1);
  assert.equal(t.receiver.run('diagnosticsSnapshot().receive.recent[0].resumedBytes'),prefix);
  assert.equal(t.receiver.run('diagnosticsSnapshot().receive.recent[0].resumeCount'),1);
  assert.equal(t.receiver.run('diagnosticsSnapshot().receive.recent[0].stallRecoveries'),rtc?0:1);
  assert.equal(t.receiver.run('diagnosticsSnapshot().receive.recent[0].lastStallOrigin'),
    rtc?null:trigger==='sender stall'?'sender':'receiver');
  const requests=t.receiverMessages.filter(x=>typeof x==='string').map(JSON.parse).filter(m=>m.kind==='request-file');
  assert.equal(requests[1].offset,prefix);
  assert.equal(requests[1].prefixSha256,await realSha256Hex(original.slice(0,prefix)));
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).reduce((n,b)=>n+b.byteLength,0),
    original.size+second.size,'prefix was not sent again');
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.drainPending'),false);
});
}

function fireReceiverDrainTimer(t) {
  const id=t.b.receiveDrain.timer, timer=t.receiver.timers.get(id);
  assert.equal(timer?.ms,t.receiver.run('RECEIVE_DRAIN_RETRY_MS'));
  t.receiver.timers.delete(id);
  timer.cb();
}
const messagesOf=(messages,kind)=>messages.filter(data=>typeof data==='string')
  .map(JSON.parse).filter(msg=>msg.kind===kind);

// A real stall can leave signaling and ICE green but no ordered drain ACK.
for(const scenario of ['replace','no payload','exhausted','sending','cancel','expired','close error']){
  test('receiver stall with three unanswered drain requests: '+scenario,async()=>{
    const t=await linkedFilePeers({realRoutePolicy:true});
    const peer=t.b;
    peer.pc.getStats=async()=>goodPathStats();
    peer.localReadySent=true;peer.readyAt=Date.now();peer.initiator=true;
    peer.attempt=scenario==='exhausted'?4:1;
    let closes=0;
    peer.channel.close=()=>{
      if(scenario==='close error')throw Error('close failed');
      closes++;peer.channel.readyState='closing';
    };
    peer.channel.send=data=>t.receiverMessages.push(data);
    if(scenario==='sending')peer.sending.set('outbound',{stream:true});
    const prefix=scenario==='no payload'?0:256*1024;
    const jobs=Array.from({length:6},(_,i)=>({
      peerId:'sender',offerId:'batch',fileId:'f'+i,name:'file'+i,size:i===5?0:1024*1024,
      status:i?'排队中':'传输中',received:i?0:prefix,resumeEligible:true,
      chunks:i||!prefix?[]:Array.from({length:16},()=>new ArrayBuffer(16384))
    }));
    const job=jobs[0];
    t.receiver.state.jobs=jobs;t.receiver.state.active=job;
    t.receiver.state.queue=jobs.slice(1);
    assert.equal(t.receiver.run('recoverStalledReceive(state.active,state.peers.get("sender"),"receiver")'),true);
    await flushUntil(()=>peer.receiveDrain?.nonce);
    const nonce=peer.receiveDrain.nonce, deadlines=jobs.map(j=>j.peerRecoveryUntil);
    assert.ok(deadlines.every(Boolean));
    if(scenario==='cancel')t.receiver.run('cancelJob(state.jobs[0])');
    if(scenario==='expired')job.peerRecoveryUntil=Date.now()-1;
    for(let i=0;i<3;i++)fireReceiverDrainTimer(t);
    assert.equal(messagesOf(t.receiverMessages,'file-drain-request').length,3);
    assert.equal(messagesOf(t.receiverMessages,'request-file').length,0);
    assert.equal(peer.receiveDrain.failed,true);
    if(!['replace','no payload'].includes(scenario)){
      assert.equal(closes,0);
      assert.ok(jobs.every(j=>!j.recovering && !j.chunks.length));
      assert.equal(job.status,scenario==='cancel'?'已取消':'失败：旧传输未确认结束，请重新配对');
      return;
    }
    assert.equal(closes,1);
    assert.equal(peer.ready,false);
    assert.ok(jobs.every(j=>j.recovering));
    assert.deepEqual(jobs.map(j=>j.peerRecoveryUntil),deadlines);
    assert.deepEqual(jobs.map(j=>j.peerRecoveryCount||0),[1,0,0,0,0,0]);
    const timer=t.receiver.timers.get(peer.connectTimer);
    t.receiver.timers.delete(peer.connectTimer);timer.cb();
    await flushUntil(()=>t.receiver.state.peers.get('sender')!==peer);
    const fresh=t.receiver.state.peers.get('sender');
    assert.equal(fresh.attempt,2);
    assert.equal(fresh.verified,false);
    assert.equal(fresh.ready,false);
    peer.channel.onmessage({data:JSON.stringify({kind:'file-drain-ack',nonce})});
    peer.channel.onmessage({data:new ArrayBuffer(16384)});
    assert.equal(job.received,prefix);
    assert.equal(t.receiver.state.active,null);
    assert.deepEqual(jobs.map(j=>j.peerRecoveryUntil),deadlines);
    assert.equal(messagesOf(t.receiverMessages,'request-file').length,0);
    assert.equal(t.receiver.savedBlobs.length,0);
  });
}

test('drain replay: all three matching ACKs arriving after the deadline stay counted but cannot resume',async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  t.a.pc.getStats=async()=>goodPathStats();
  t.b.pc.getStats=async()=>goodPathStats();
  t.b.localReadySent=true; t.b.readyAt=Date.now();
  const tick=elapsed=>t.receiver.run('window.elapsed='+elapsed);
  t.receiver.run("window.elapsed=0;performance={now:()=>window.elapsed};"+
    "Date=class extends Date{static now(){return 1700000000000+window.elapsed;}}");

  // A restored job has a deterministic, actually hashed 539-frame prefix.
  // The next 224 real sender frames are delayed in this fake transport.
  const frame=16384, offset=8830976, oldTail=224;
  const holdAt=offset+oldTail*frame;
  const payload=new Uint8Array(holdAt+1);
  for(let i=0;i<payload.length;i++) payload[i]=(i+Math.floor(i/347))%251;
  const original=new Blob([payload]);
  let releaseRead;
  const source={size:original.size,slice(start,end){
    if(start===holdAt) return {arrayBuffer:()=>new Promise(resolve=>{releaseRead=resolve;})};
    return original.slice(start,end);
  }};
  t.sender.state.outbound.set('offer-drain',new Map([['file',source]]));
  t.sender.state.ownOffers.push({offerId:'offer-drain',files:[{id:'file',name:'fixture.bin',size:source.size}]});
  const chunks=[], receiveHash=createIncrementalSha256();
  for(let i=0;i<offset;i+=frame){
    const part=payload.slice(i,i+frame);
    chunks.push(part.buffer); receiveHash.update(part);
  }
  const job={peerId:'sender',offerId:'offer-drain',fileId:'file',name:'fixture.bin',
    size:source.size,received:offset,chunks,receiveHash,resumeEligible:true,status:'传输中',
    url:null,cancelled:false};
  t.receiver.state.jobs.push(job); t.receiver.state.active=job;
  t.receiver.run('suspendReceivesForSignalRecovery()'); // old channel from the first interruption is gone.
  const transmit=t.a.channel.send, withheld=[], delayedAck=[];
  t.a.channel.send=data=>{
    const control=typeof data==='string' ? JSON.parse(data) : null;
    if(data instanceof ArrayBuffer) withheld.push(data);
    else if(control?.kind==='file-drain-ack') delayedAck.push(data);
    else transmit(data);
  };
  tick(71200);
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>Boolean(releaseRead)&&withheld.length===oldTail,10000);
  await flushUntil(()=>job.resumeCount===1);
  assert.equal(job.resumedBytes,offset);
  assert.equal(messagesOf(t.senderMessages,'file-request-ack').length,1);
  assert.equal(messagesOf(t.senderMessages,'file-start').length,1);
  for(const data of withheld.splice(0,9)) transmit(data);
  await flushUntil(()=>job.received===offset+9*frame);
  assert.equal(withheld.length,215);

  // A distinct RTC interruption leaves the new DataChannel in place.
  tick(80000);
  t.b.pc.connectionState='disconnected';
  t.b.pc.onconnectionstatechange();
  t.b.pc.connectionState='connected';
  t.b.pc.onconnectionstatechange();
  await flushUntil(()=>t.b.receiveDrain?.nonce && t.a.sending.get('file')?.cancelled);
  assert.equal(t.receiver.state.active,null);
  for(const data of withheld.splice(0)) transmit(data);
  const receiver=()=>t.receiver.run('diagnosticsSnapshot()');
  await flushUntil(()=>receiver().peers[0].transfer.binaryIgnoredReasons.noActiveJob===215);
  releaseRead(new ArrayBuffer(1));
  await flushUntil(()=>delayedAck.length===1);
  tick(85000);
  fireReceiverDrainTimer(t);
  await flushUntil(()=>delayedAck.length===2);
  tick(90000);
  fireReceiverDrainTimer(t);
  await flushUntil(()=>delayedAck.length===3);
  // Expiry runs before the queued ACK callbacks are dispatched to JS.
  tick(95000);
  fireReceiverDrainTimer(t);
  t.a.pc.connectionState='disconnected'; t.a.pc.iceConnectionState='disconnected';
  t.a.pc.onconnectionstatechange();
  for(const data of delayedAck) transmit(data);
  await flushUntil(()=>receiver().peers[0].transfer.drainAcksReceived===3);
  const snapshot=receiver(), evidence=snapshot.receive.recent[0], transfer=snapshot.peers[0].transfer;
  assert.equal(evidence.resumedBytes,offset);
  assert.equal(evidence.resumeCount,1);
  assert.equal(evidence.connectionRestarts,2);
  assert.equal(evidence.failure,'recovery-drain-timeout');
  assert.equal(evidence.recovery.terminal.elapsedMs,95000);
  assert.equal(transfer.drainRequestsSent,3);
  assert.equal(transfer.drainAcksReceived,3);
  assert.deepEqual(JSON.parse(JSON.stringify(transfer.drainAckDisposition)), {
    accepted:0,notReady:0,staleOrMismatched:0,deadlineExpired:3,noActiveDrain:0,
  });
  assert.equal(transfer.drainFailed,true);
  assert.equal(transfer.lastEvent,'file-drain-ack:received');
  assert.equal(transfer.endsVerified,0);
  assert.equal(t.receiver.savedBlobs.length,0);
  assert.equal(messagesOf(t.receiverMessages,'request-file').length,1);
  console.log('DRAIN_REPLAY_EVIDENCE '+JSON.stringify({
    scope:'two-controllers-mocked-ordered-transport',rawAcks:transfer.drainAcksReceived,
    disposition:transfer.drainAckDisposition,ignoredTailFrames:215,
    resumedBytes:evidence.resumedBytes,resumeCount:evidence.resumeCount,
    requests:messagesOf(t.receiverMessages,'request-file').length,terminal:evidence.recovery.terminal,
  }));
});

test('sender resends its pending ordered drain ACK as soon as its selected path is freshly ready',async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  for(const peer of [t.a,t.b]){
    peer.pc.getStats=async()=>goodPathStats();
    peer.readyAt=Date.now();
    peer.localReadySent=true;
  }
  const original=new Blob(['ordinary unmodified content']);
  let releaseRead, firstRead=true;
  const source={size:original.size,slice(start,end){
    const slice=original.slice(start,end);
    if(!firstRead)return slice;
    firstRead=false;
    return {arrayBuffer:()=>new Promise(resolve=>{releaseRead=()=>resolve(slice.arrayBuffer());})};
  },arrayBuffer:()=>original.arrayBuffer()};
  t.sender.state.outbound.set('offer',new Map([['file',source]]));
  t.sender.state.ownOffers.push({offerId:'offer',files:[{id:'file',name:'fixture.bin',size:source.size}]});
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>t.receiver.state.offers.has('sender:offer'));
  t.receiver.run('const offer=state.offers.get("sender:offer");acceptFile(offer,offer.files[0])');
  await flushUntil(()=>Boolean(releaseRead)&&t.receiver.state.active?.status==='传输中');

  t.b.pc.connectionState='disconnected'; t.b.pc.onconnectionstatechange();
  t.b.pc.connectionState='connected'; t.b.pc.onconnectionstatechange();
  await flushUntil(()=>t.b.receiveDrain?.nonce && t.a.sending.get('file')?.cancelled);
  const nonce=t.b.receiveDrain.nonce;
  // The sender accepted the first request, but loses local RTC readiness
  // before its source read unwinds. The receiving side remains verified.
  t.a.pc.connectionState='disconnected'; t.a.pc.iceConnectionState='disconnected';
  t.a.pc.onconnectionstatechange();
  releaseRead();
  await flushUntil(()=>t.a.sending.size===0);
  assert.equal(t.a.sendDrainNonce,nonce);
  assert.equal(messagesOf(t.senderMessages,'file-drain-ack').length,0);
  for(const attempt of [2,3]){
    fireReceiverDrainTimer(t);
    await flushUntil(()=>t.a.transferEvents?.['file-drain-request:received']===attempt);
  }
  // A returns between the final retry and the deadline: no extra receiver
  // request will arrive. Relay stats must not make the ACK admissible.
  t.a.pc.getStats=async()=>goodPathStats('relay');
  t.a.pc.connectionState='connected'; t.a.pc.iceConnectionState='connected';
  t.a.pc.onconnectionstatechange();
  await flushUntil(()=>t.a.routeInfo?.code==='non-host');
  assert.equal(t.a.ready,false);
  assert.equal(messagesOf(t.senderMessages,'file-drain-ack').length,0);
  t.a.pc.getStats=async()=>goodPathStats();
  await t.sender.run('restorePeerAfterTransientDisconnect(state.peers.get("receiver"))');
  assert.equal(t.a.ready,true);
  if(t.a.sendDrainNonce){
    fireReceiverDrainTimer(t);
    assert.equal(t.receiver.state.jobs[0].status,'失败：旧传输未确认结束，请重新配对');
    console.log('DRAIN_PENDING_DEFECT '+JSON.stringify({
      senderReady:t.a.ready, senderOldSendCount:t.a.sending.size,
      pendingAck:!!t.a.sendDrainNonce,sentAck:0,terminal:'recovery-drain-timeout',
    }));
  }
  assert.equal(t.a.sendDrainNonce,null,'readiness recovery must flush the authorized pending ordered ACK');
  assert.equal(messagesOf(t.senderMessages,'file-drain-ack').length,1);
  assert.equal(messagesOf(t.senderMessages,'file-drain-ack')[0].nonce,nonce);
  await flushUntil(()=>t.receiver.state.jobs[0].url);
  assert.equal(t.receiver.run('diagnosticsSnapshot().peers[0].transfer.drainAckDisposition.accepted'),1);
  assert.equal(messagesOf(t.receiverMessages,'request-file').length,2);
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
});

// Model the verified catalog replay on a fresh peer connection with a
// retained, real in-page prefix. No wire bytes from the old channel exist.
async function retainedPrefixHarness({large=false,full=false,corrupt=false,legacy=false}={}){
  const t=await linkedFilePeers({realRoutePolicy:true});
  t.a.pc.getStats=async()=>goodPathStats();t.b.pc.getStats=async()=>goodPathStats();
  const size=large?WEBCRYPTO_BLOB_LIMIT+111:256*1024+77;
  const bytes=new Uint8Array(size);
  for(let i=0;i<size;i++)bytes[i]=(i*31+Math.floor(i/251))%256;
  const original=new Blob([bytes]);
  const offset=full?size:3*16384;
  const prefix=bytes.slice(0,offset);
  if(corrupt)prefix[7]^=255;
  t.sender.state.outbound.set('offer-prefix',new Map([['f1',original]]));
  t.sender.state.ownOffers.push({offerId:'offer-prefix',files:[{id:'f1',name:'prefix.bin',size}]});
  const chunks=[];
  for(let pos=0;pos<offset;pos+=16384)chunks.push(prefix.slice(pos,Math.min(offset,pos+16384)).buffer);
  const job={peerId:'sender',offerId:'offer-prefix',fileId:'f1',name:'prefix.bin',size,
    received:offset,chunks,status:'等待连接恢复后继续接收',recovering:true,cancelled:false,url:null,
    resumeEligible:true,peerRecoveryCount:1,receiveHash:null};
  if(large){job.receiveHash=createIncrementalSha256();for(const chunk of chunks)job.receiveHash.update(new Uint8Array(chunk));}
  t.receiver.state.jobs.push(job);
  if(legacy){
    await t.receiver.run(`receiveChannel(state.peers.get('sender'),JSON.stringify({kind:'file-list',
      offerId:'offer-prefix',files:[{id:'f1',name:'prefix.bin',size:${size}}]}))`);
  }else t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  return {t,job,original,offset};
}
for(const opts of [{},{large:true},{full:true},{corrupt:true},{legacy:true}]){
  test('retained prefix on fresh channel: '+JSON.stringify(opts),async()=>{
    const {t,job,original,offset}=await retainedPrefixHarness(opts);
    await flushUntil(()=>job.url||job.status.startsWith('失败'),10000);
    const req=t.receiverMessages.filter(x=>typeof x==='string').map(JSON.parse).find(m=>m.kind==='request-file');
    const binaryBytes=t.senderMessages.filter(x=>x instanceof ArrayBuffer).reduce((n,b)=>n+b.byteLength,0);
    if(opts.corrupt){
      assert.equal(job.status,'失败：已接收数据与原文件不一致，请手动重试');
      assert.equal(binaryBytes,0,'mismatch never releases suffix bytes');
      assert.equal(t.receiver.savedBlobs.length,0);
      assert.equal(job.chunks.length,0);
      assert.equal(job.receiveHash,null);
    }else{
      assert.equal(job.status,'校验通过，点击保存');
      assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
      assert.equal(binaryBytes,opts.legacy?original.size:original.size-offset);
      assert.equal(job.resumedBytes||0,opts.legacy?0:offset);
      assert.equal(req.offset,opts.legacy?undefined:offset);
      assert.equal(job.chunks.length,0);
      assert.equal(job.receiveHash,null);
    }
  });
}
test('wrong resume attempt and legacy response cannot activate a pending resumed receiver',async()=>{
  const t=harness({realChecksum:true});
  t.run(`state.code='5832';window.sent=[];
    state.peers.set('sender',{id:'sender',name:'Phone',ready:true,channel:{readyState:'open',ordered:true,
      send(data){window.sent.push(JSON.parse(data));}}});
    state.jobs=[{peerId:'sender',offerId:'offer-a',fileId:'f1',name:'first.bin',size:32768,
      status:'等待连接恢复后继续接收',received:16384,chunks:[new ArrayBuffer(16384)],
      url:null,cancelled:false,recovering:true,resumeEligible:true,peerRecoveryCount:1}];`);
  await t.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-list",resumeVersion:1,offerId:"offer-a",files:[{id:"f1",name:"first.bin",size:32768}]}))');
  await flushUntil(()=>t.run('Boolean(state.active?.resumeAttempt?.requested)'));
  const job=t.state.active;
  await t.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-start",offerId:"offer-a",fileId:"f1",size:32768,offset:16384,resumeVersion:1,resumeAttempt:"wrong",prefixSha256:state.active.resumeAttempt.digest}))');
  await t.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-start",offerId:"offer-a",fileId:"f1",size:32768}))');
  t.run('handleBinary(state.peers.get("sender"),new ArrayBuffer(16384))');
  assert.equal(job.received,16384);
  assert.equal(job.status,'等待发送端');
  await t.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-start",offerId:"offer-a",fileId:"f1",size:32768,offset:0,resumeVersion:1,resumeAttempt:state.active.resumeAttempt.id,prefixSha256:state.active.resumeAttempt.digest}))');
  assert.equal(job.status,'失败：续传确认无效，请重新配对');
  assert.equal(job.chunks.length,0);
  assert.equal(t.state.peers.get('sender').receiveDrain.failed,true);
});
test('cancel while verifying prefix releases retained data and sends no late request',async()=>{
  const t=harness({realChecksum:true});
  t.run(`state.code='5832';window.sent=[];
    sha256Hex=()=>new Promise(resolve=>{window.releasePrefixHash=resolve});
    state.peers.set('sender',{id:'sender',name:'Phone',ready:true,channel:{readyState:'open',ordered:true,
      send(data){window.sent.push(JSON.parse(data));}}});
    state.jobs=[{peerId:'sender',offerId:'offer-a',fileId:'f1',name:'first.bin',size:32768,
      status:'等待连接恢复后继续接收',received:16384,chunks:[new ArrayBuffer(16384)],
      url:null,cancelled:false,recovering:true,resumeEligible:true,peerRecoveryCount:1}];`);
  await t.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-list",resumeVersion:1,offerId:"offer-a",files:[{id:"f1",name:"first.bin",size:32768}]}))');
  const job=t.state.active;
  assert.equal(job.status,'正在验证已接收的数据');
  t.run('cancelJob(state.active);window.releasePrefixHash("a".repeat(64))');
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(job.status,'已取消');
  assert.equal(job.chunks.length,0);
  assert.equal(job.resumeAttempt,null);
  assert.equal(t.run('window.sent.filter(m=>m.kind==="request-file").length'),0);
});

test('RTC peer replacement reuses receive intent only after matching fresh verified catalog',async()=>{
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Phone",true,"generation-a")');
  t.run(`window.sent=[];const p=state.peers.get('sender');p.ready=true;p.channel.readyState='open';
    state.jobs=[{peerId:'sender',offerId:'offer-a',fileId:'f1',name:'first.bin',size:10,
      status:'传输中',received:3,chunks:[new ArrayBuffer(3)],url:null,cancelled:false},
      {peerId:'other',offerId:'offer-b',fileId:'f2',name:'done.bin',size:4,
      status:'校验通过，点击保存',received:4,url:'blob:done',cancelled:false}];
    state.active=state.jobs[0];
    dropPeer('sender','generation-a');
    state.peers.set('sender',{id:'sender',name:'Phone',ready:true,channel:{readyState:'open',
      send(data){window.sent.push(JSON.parse(data));}},pc:{connectionState:'connected',iceConnectionState:'connected'}});`);
  const job=t.state.jobs[0];
  assert.equal(job.recovering,true);
  assert.equal(job.chunks.length,0);
  assert.equal(t.state.jobs[1].url,'blob:done');
  await t.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-list",offerId:"unrelated",files:[{id:"f1",name:"first.bin",size:10}]}))');
  assert.equal(job.recovering,true);
  assert.equal(t.run('window.sent.length'),0);
  await t.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-list",offerId:"offer-a",files:[{id:"f1",name:"first.bin",size:10}]}))');
  assert.equal(job.recovering,false);
  assert.equal(job.status,'等待发送端');
  assert.equal(t.run('window.sent.filter(m=>m.kind==="request-file").length'),1);
  assert.equal(t.run('window.sent.filter(m=>m.kind==="file-drain-request").length'),0);
  assert.equal(job.peerRecoveryCount,1);
});
function pendingRtcRecovery() {
  const t=harness();
  t.run(`window.sent=[];state.code='5832';
    state.peers.set('sender',{id:'sender',name:'Phone',ready:false,channel:{readyState:'open',
      send(data){window.sent.push(JSON.parse(data));}},pc:{connectionState:'connected',iceConnectionState:'connected'}});
    state.jobs=[{peerId:'sender',offerId:'offer-a',fileId:'f1',name:'first.bin',size:10,
      status:'传输中',received:3,chunks:[new ArrayBuffer(3)],url:null,cancelled:false}];
    state.active=state.jobs[0];
    suspendReceivesForSignalRecovery(state.peers.get('sender'));
    state.peers.get('sender').ready=true;beginReceiveDrain(state.peers.get('sender'));`);
  return t;
}

test('drain ACK classification preserves the unready, matching, and no-active barriers',async()=>{
  const t=await linkedFilePeers(), p=t.b, nonce='fixture-current-drain';
  p.receiveDrain={nonce,failed:false,timer:null};
  const deliver=value=>t.receiver.run('receiveChannel(state.peers.get("sender"),'+
    JSON.stringify(JSON.stringify({kind:'file-drain-ack',nonce:value}))+')');
  p.ready=false;
  await deliver(nonce);
  assert.equal(p.receiveDrain.nonce,nonce);
  p.ready=true;
  await deliver('previous-drain-nonce');
  assert.equal(p.receiveDrain.nonce,nonce);
  await deliver(nonce);
  assert.equal(p.receiveDrain,null);
  await deliver(nonce);
  // A separately failed channel is not evidence of a timer expiry.
  p.receiveDrain={nonce,failed:true};
  await deliver(nonce);
  assert.ok(p.receiveDrain.failed);
  const snapshot=t.receiver.run('diagnosticsSnapshot().peers[0].transfer');
  assert.equal(snapshot.drainAcksReceived,5);
  assert.equal(snapshot.lastEvent,'file-drain-ack:received');
  const disposition=JSON.parse(JSON.stringify(snapshot.drainAckDisposition));
  assert.deepEqual(disposition,{
    accepted:1,notReady:1,staleOrMismatched:2,deadlineExpired:0,noActiveDrain:1,
  });
  const evidence=JSON.stringify(disposition);
  for(const privateValue of [nonce,'previous-drain-nonce','5832']) assert.ok(!evidence.includes(privateValue));
  assert.equal(messagesOf(t.receiverMessages,'request-file').length,0);
});

test('RTC drain without ACK is bounded; legacy sender never receives a new raw request',()=>{
  const t=pendingRtcRecovery(),p=t.state.peers.get('sender');
  for(let i=0;i<3;i++){
    const id=p.receiveDrain.timer;
    const timer=t.timers.get(id);
    assert.equal(timer.ms,5000);
    t.timers.delete(id);timer.cb();
  }
  assert.equal(p.receiveDrain.failed,true);
  assert.equal(t.state.jobs[0].recovering,false);
  assert.equal(t.state.jobs[0].status,'失败：旧传输未确认结束，请重新配对');
  assert.equal(t.run('window.sent.filter(m=>m.kind==="file-drain-request").length'),3);
  assert.equal(t.run('window.sent.filter(m=>m.kind==="request-file").length'),0);
});
for(const action of ['cancel','withdraw']){
  test('RTC recovery respects '+action+' before catalog replay',async()=>{
    const t=pendingRtcRecovery(),p=t.state.peers.get('sender');
    if(action==='cancel')t.run('cancelJob(state.jobs[0])');
    else t.run('withdrawPeerFile("sender","offer-a","f1")');
    assert.equal(t.state.jobs[0].recovering,false);
    assert.equal(t.state.jobs[0].handoffRetryTimer,null);
    // Fake peer has a simple catalog refresh sequence just like the real one.
    p.catalogRefreshSeq=0;
    await t.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-drain-ack",nonce:state.peers.get("sender").receiveDrain.nonce}))');
    await t.run('receiveChannel(state.peers.get("sender"),JSON.stringify({kind:"file-list",offerId:"offer-a",files:[{id:"f1",name:"first.bin",size:10}]}))');
    assert.equal(t.run('window.sent.filter(m=>m.kind==="request-file").length'),0);
    assert.equal(t.state.jobs[0].status,action==='cancel'?'已取消':'已撤回');
  });
}
test('RTC recovery wait expires and repeated interruptions have a finite budget',()=>{
  const t=pendingRtcRecovery(),job=t.state.jobs[0];
  const id=job.handoffRetryTimer,timer=t.timers.get(id);
  assert.ok(timer.ms<=90000&&timer.ms>0);
  t.timers.delete(id);timer.cb();
  assert.equal(job.recovering,false);
  assert.equal(job.status,'失败：连接恢复超时，请手动重试');
  t.run(`state.jobs[0].peerRecoveryCount=3;state.jobs[0].status='传输中';
    state.active=state.jobs[0];suspendReceivesForSignalRecovery(state.peers.get('sender'));`);
  assert.equal(job.recovering,false);
  assert.equal(job.status,'失败：连接多次中断，请手动重试');
});

test('T03: unexpected WebSocket close re-requests and verifies the whole file after P2P rebuild', async () => {
  const t=await linkedFilePeers({realChecksum:true});
  const bytes=new Blob(['complete contents must be retransmitted from byte zero']);
  t.sender.state.outbound.set('offer-a',new Map([['file-a',bytes]]));
  t.sender.state.ownOffers.push({offerId:'offer-a',
    files:[{id:'file-a',name:'full.bin',size:bytes.size}]});
  const job={peerId:'sender',offerId:'offer-a',fileId:'file-a',name:'full.bin',
    size:bytes.size,received:7,chunks:[new Uint8Array([1,2,3,4,5,6,7])],
    status:'传输中',cancelled:false,url:null};
  t.receiver.state.jobs.push(job);
  t.receiver.state.active=job;
  t.receiver.FakeWebSocket.sockets[0].close();
  assert.equal(job.recovering,true);
  assert.equal(job.received,0);
  fireReconnectTimer(t.receiver);
  const ws2=t.receiver.FakeWebSocket.sockets.at(-1);
  ws2.open();
  await t.receiver.run('handleServer({type:"welcome",code:"5832",id:"local-id",token:"local-token",generation:"new-gen",name:"Amber Fox",peers:[],created:false})');
  await t.receiver.run('createPeer("sender","Desktop",false,"new-sender-gen",3)');
  const peer=t.receiver.state.peers.get('sender');
  const channel={label:'room-files',ordered:true,readyState:'open',bufferedAmount:0,send(){}};
  peer.pc.ondatachannel({channel});
  peer.pc.connectionState='connected';
  peer.pc.iceConnectionState='connected';
  peer.ready=true;peer.verified=true;
  channel.send=data=>setImmediate(()=>t.a.channel.onmessage({data}));
  t.a.channel.send=data=>setImmediate(()=>channel.onmessage({data}));
  t.a.syncedOffers.clear();
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>job.status==='校验通过，点击保存',4000);
  assert.equal(job.received,bytes.size);
  assert.equal(job.recovering,false);
  assert.equal(t.receiver.savedBlobs.length,1);
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(bytes));
  assert.equal(t.receiver.state.jobs.length,1,'old job is reused, never duplicated');
});

test('T03: a newly created same-code room does not revive an absent remote sender', async () => {
  const t=harness();
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  const job={peerId:'old-sender',offerId:'offer-a',fileId:'file-a',name:'gone.bin',
    size:5,received:2,chunks:[new Uint8Array([1,2])],status:'传输中',
    cancelled:false,url:null};
  t.state.jobs.push(job);
  t.state.active=job;
  t.FakeWebSocket.sockets[0].close();
  assert.equal(job.recovering,true);
  fireReconnectTimer(t);
  t.FakeWebSocket.sockets.at(-1).open();
  await t.run('handleServer({type:"welcome",code:"5832",id:"new-id",token:"new-token",generation:"new-gen",name:"Amber Fox",peers:[],created:true})');
  assert.equal(job.recovering,false);
  assert.match(job.status,/失败：原配对已结束/);
});


test('empty ordinary binary frames never retain chunks or extend the receive stall deadline', async()=>{
  const t=harness({realChecksum:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Desktop",true,"gen-sender")');
  const peer=t.state.peers.get('sender');peer.ready=true;peer.channel.readyState='open';
  peer.pc.connectionState='connected';peer.pc.iceConnectionState='connected';
  t.state.offers.set('sender:offer-empty-frames',{peerId:'sender',offerId:'offer-empty-frames',
    files:[{id:'f',name:'valid.txt',size:5,status:'pending'}]});
  t.run("acceptFile(state.offers.get('sender:offer-empty-frames'),state.offers.get('sender:offer-empty-frames').files[0])");
  const start=()=>t.run("receiveChannel(state.peers.get('sender'),JSON.stringify({kind:'file-start',offerId:'offer-empty-frames',fileId:'f',size:5}))");
  const empty=()=>t.run("for(let i=0;i<100;i++)handleBinary(state.peers.get('sender'),new ArrayBuffer(0))");
  await start();
  const job=t.state.active;
  const timerId=job.timer;
  const timer=t.timers.get(timerId);
  empty();
  assert.equal(job.chunks.length,0);
  assert.equal(job.received,0);
  assert.equal(job.timer,timerId);
  assert.equal(t.timers.get(timerId),timer);
  t.timers.delete(timerId);timer.cb();
  assert.equal(job.status,'失败：传输停滞超时');
  assert.equal(t.state.active,null);
  t.run('retryJob(state.jobs[0])');
  await start();
  empty();
  // The harness exposes the host ArrayBuffer constructor; construct the
  // payload with it rather than a VM-realm Uint8Array-owned buffer.
  t.run("window.validFrame=new ArrayBuffer(5);new Uint8Array(window.validFrame).set([104,101,108,108,111]);handleBinary(state.peers.get('sender'),window.validFrame)");
  assert.equal(job.chunks.length,1);
  assert.equal(job.received,5);
  const afterProgress=job.timer;
  empty();
  assert.equal(job.chunks.length,1);
  assert.equal(job.timer,afterProgress);
  const digest=await realSha256Hex(new Blob(['hello']));
  await t.run("receiveChannel(state.peers.get('sender'),JSON.stringify({kind:'file-end',offerId:'offer-empty-frames',fileId:'f',sha256:'"+digest+"'}))");
  assert.equal(job.status,'校验通过，点击保存');
  assert.equal(await job.blob.text(),'hello');
  assert.equal(job.chunks.length,0);
});

test('terminal receive diagnostics distinguish complete file-end, missing chunks, and an ignored end', async () => {
  const t=await linkedFilePeers();
  const content=new Blob(['complete byte stream']);
  t.sender.state.outbound.set('offer-end',new Map([['file-end-test',content]]));
  t.receiver.state.offers.set('sender:offer-end',{peerId:'sender',offerId:'offer-end',
    files:[{id:'file-end-test',name:'payload.bin',size:content.size,status:'pending'}]});
  t.receiver.run('acceptFile(state.offers.get("sender:offer-end"),state.offers.get("sender:offer-end").files[0])');
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存');
  let diag=t.receiver.run('diagnosticsSnapshot()');
  assert.equal(diag.peers[0].transfer.endsReceived,1);
  assert.equal(diag.peers[0].transfer.endsVerified,1);
  assert.equal(diag.peers[0].transfer.endsIgnored,0);
  assert.equal(diag.receive.recent[0].phase,'verified');
  assert.equal(diag.receive.recent[0].receivedAllBytes,true);
  assert.equal(diag.receive.recent[0].saveReady,true);
  assert.equal(diag.receive.recent[0].failure,null);
  assert.equal(JSON.stringify(diag.receive).includes('payload.bin'),false,
    'ordinary diagnostics must not include file metadata');

  // The message is still received in the current channel, but there is no
  // longer an active job. Count the ignored end instead of silently dropping it.
  await t.receiver.run("receiveChannel(state.peers.get('sender'),JSON.stringify({kind:'file-end',offerId:'offer-end',fileId:'file-end-test',sha256:'a'.repeat(64)}))");
  diag=t.receiver.run('diagnosticsSnapshot()');
  assert.equal(diag.peers[0].transfer.endsReceived,2);
  assert.equal(diag.peers[0].transfer.endsIgnored,1);
  assert.equal(diag.peers[0].transfer.endsVerified,1);

  const lost=await linkedFilePeers();
  const lostFile=new Blob(['data that should not be half delivered']);
  lost.sender.state.outbound.set('offer-lost',new Map([['file-lost',lostFile]]));
  lost.receiver.state.offers.set('sender:offer-lost',{peerId:'sender',offerId:'offer-lost',
    files:[{id:'file-lost',name:'privacy-name.bin',size:lostFile.size,status:'pending'}]});
  const send=lost.a.channel.send;
  // Suppress only binary data while keeping file-start and file-end in order.
  lost.a.channel.send=data=>{ if(typeof data==='string')send(data); };
  lost.receiver.run('acceptFile(state.offers.get("sender:offer-lost"),state.offers.get("sender:offer-lost").files[0])');
  await flushUntil(()=>lost.receiver.state.jobs[0].status==='失败：文件大小不匹配');
  const incomplete=lost.receiver.run('diagnosticsSnapshot()');
  assert.equal(incomplete.peers[0].transfer.endsSizeMismatch,1);
  assert.equal(incomplete.peers[0].transfer.endsVerified,0);
  assert.equal(incomplete.receive.recent[0].phase,'failed');
  assert.equal(incomplete.receive.recent[0].failure,'size-mismatch');
  assert.equal(incomplete.receive.recent[0].receivedAllBytes,false);
  assert.equal(incomplete.receive.recent[0].saveReady,false);
  assert.equal(JSON.stringify(incomplete.receive).includes('privacy-name.bin'),false);
});

test('ordinary receive diagnostics distinguish SHA-256 failure from a successful save and never copy sender error text', async () => {
  const t=await linkedFilePeers({tamperBinary:data=>data instanceof ArrayBuffer});
  const source=new Blob(['correct bytes']);
  t.sender.state.outbound.set('offer-digest',new Map([['file-digest',source]]));
  t.receiver.state.offers.set('sender:offer-digest',{peerId:'sender',offerId:'offer-digest',
    files:[{id:'file-digest',name:'private-file.bin',size:source.size,status:'pending'}]});
  t.receiver.run('acceptFile(state.offers.get("sender:offer-digest"),state.offers.get("sender:offer-digest").files[0])');
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('SHA-256 校验失败'));
  const diag=t.receiver.run('diagnosticsSnapshot()');
  assert.equal(diag.peers[0].transfer.endsChecksumMismatch,1);
  assert.equal(diag.peers[0].transfer.endsVerified,0);
  assert.equal(diag.receive.recent[0].phase,'failed');
  assert.equal(diag.receive.recent[0].failure,'checksum-mismatch');
  assert.equal(diag.receive.recent[0].receivedAllBytes,true);
  assert.equal(diag.receive.recent[0].saveReady,false);
  assert.equal(JSON.stringify(diag.receive).includes('private-file.bin'),false);
  t.receiver.run("state.jobs[0].status='失败：<private sender text 192.168.0.1>'; ");
  const redacted=t.receiver.run('diagnosticsSnapshot().receive.recent[0]');
  assert.equal(redacted.failure,'other-failure');
  assert.ok(!JSON.stringify(redacted).includes('private sender text'));
  assert.ok(!JSON.stringify(redacted).includes('192.168.'));
});


// Exercise the production sending controller and the actual transactional
// receiver prototype over the same ordered fake DataChannel. The test
// adapter below is NOT a user-facing receiver or a physical network.
const {STREAM_VERSION: SV, STREAM_CHUNK_BYTES: SC, STREAM_WINDOW_BYTES: SW,
  STREAM_HEADER_BYTES: SH, decodeStreamFrame} = streamProtocol;
const streamScope = (attempt=1) => ({version:SV,attempt,offerId:'stream-offer',fileId:'stream-file'});
function sendStreamControl(t,kind,fields={}) {
  t.b.channel.send(JSON.stringify({kind,...streamScope(),...fields}));
}
function pumpStreamWait(t) {
  const found=[...t.sender.transportTimers.entries()].find(([,timer])=>timer.ms===45);
  if(found){t.sender.timers.delete(found[0]);found[1].cb();}
}
async function streamingSender({qa=true,size=SW+SC,adapter,read,realRoutePolicy=false}={}) {
  const t=await linkedFilePeers({senderQa:qa,captureBinary:false,compactDom:true,realRoutePolicy});
  t.a.channel.ordered=true;
  const source=new Blob([new Uint8Array(size).fill(71)]);
  let reads=0,readBytes=0,maxRead=0;
  t.sender.state.outbound.set('stream-offer',new Map([['stream-file',{
    size, slice(start,end){
      const window=t.a.sending.get('stream-file').stream.window;
      const part=source.slice(start,end);
      assert.equal(start,window.sent,'read only the next unsent source range');
      assert.ok(end<=window.sent+window.credit,'source read is within granted credit');
      assert.ok(part.size<=256*1024,'bounded source read');
      reads++;readBytes+=part.size;maxRead=Math.max(maxRead,part.size);
      return read ? read(part) : part;
    },
    arrayBuffer(){throw Error('stream source may not be reread');}
  }]]));
  const controls=[];
  let payloadBytes=0,frames=0;
  t.a.channel.send=data=>{
    if(typeof data==='string')controls.push(JSON.parse(data));
    else {payloadBytes+=data.byteLength-SH;frames++;}
    adapter?.(data,t);
  };
  sendStreamControl(t,'stream-hello');
  if(qa)await flushUntil(()=>controls.some(x=>x.kind==='stream-capability'));
  return {t,controls,source,get bytes(){return payloadBytes;},get frames(){return frames;},
    get reads(){return reads;},get readBytes(){return readBytes;},get maxRead(){return maxRead;}};
}

test('QA stream transport negotiates, bounds source reads, writes exact large file and ignores stale controls',async()=>{
  const size=33*1024*1024+19;
  const independent=createHash('sha256');
  const expected=createHash('sha256');
  for(let offset=0;offset<size;offset+=SC)expected.update(Buffer.alloc(Math.min(SC,size-offset),71));
  const digest=expected.digest('hex');
  let receiver, release, closed=0, aborted=0, writes=0;
  const held=new Promise(resolve=>{release=resolve;});
  const sink={
    async write(bytes){writes++;if(writes===1)await held;independent.update(bytes);},
    async close(){closed++;},async abort(){aborted++;}
  };
  const s=await streamingSender({size,adapter(data,t){
    if(typeof data==='string'){
      const msg=JSON.parse(data);
      if(msg.kind==='stream-start'){
        assert.equal(msg.attempt,1);assert.equal(msg.size,size);
        receiver=createStreamReceiver({size,writable:sink,onWritten:written=>{
          sendStreamControl(t,'stream-credit',{written});
        }});
      } else if(msg.kind==='stream-end'){
        assert.equal(msg.sha256,digest);void receiver.finish(msg.sha256);
      } else if(msg.kind==='stream-error')void receiver?.cancel(msg.message);
    } else {
      const bytes=decodeStreamFrame(data,1);assert.ok(bytes);
      assert.equal(receiver.push(bytes),true);
    }
  }});
  assert.deepEqual(s.controls.find(x=>x.kind==='stream-capability'),{
    kind:'stream-capability',version:SV,chunkBytes:SC,windowBytes:SW,headerBytes:SH,resumeVersion:1});
  sendStreamControl(s.t,'stream-request');
  await flushUntil(()=>s.bytes===SW&&[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  assert.equal(s.reads,2,'two 256 KiB batches fill the initial window');
  assert.equal(s.readBytes,SW,'no read beyond credit');
  assert.equal(receiver.stats.pendingBytes,SW);
  assert.equal(writes,1);
  // None of these messages can grant credit or cancel the current attempt.
  sendStreamControl(s.t,'stream-credit',{attempt:2,written:SW});
  sendStreamControl(s.t,'stream-credit',{written:SW+SC});
  sendStreamControl(s.t,'stream-credit',{written:1});
  sendStreamControl(s.t,'stream-cancel',{attempt:2});
  s.t.b.channel.send(JSON.stringify({kind:'cancel-file',fileId:'stream-file'}));
  await new Promise(resolve=>setImmediate(resolve));
  pumpStreamWait(s.t);
  await flushUntil(()=>[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  assert.equal(s.bytes,SW);assert.equal(s.reads,2);assert.equal(s.readBytes,SW);
  assert.equal(s.t.a.sending.get('stream-file').cancelled,false);
  release();
  // No fallback timer is fired. Fresh credits alone wake the sender.
  await flushUntil(()=>receiver.phase==='saved',30000);
  const done=await receiver.result;
  assert.equal(done.written,size);assert.equal(done.peakPending,SW);
  assert.equal(s.bytes,size);assert.equal(s.readBytes,size);
  assert.equal(s.maxRead,256*1024);assert.ok(s.reads<Math.ceil(size/SC));
  assert.equal(s.frames,Math.ceil(size/SC));
  assert.ok(![...s.t.sender.transportTimers.values()].some(timer=>timer.ms===45),'no stale wait timer');
  assert.equal(independent.digest('hex'),digest);assert.equal(closed,1);assert.equal(aborted,0);
  assert.equal(s.t.receiver.savedBlobs.length,0,'no fallback Blob was created');
  assert.ok(s.controls.some(x=>x.kind==='stream-end'));
  console.log('STREAM_WIRE_BASELINE '+JSON.stringify({bytes:size,frames:s.frames,peakPending:done.peakPending,scope:'production QA sender and prototype receiver; fake DataChannel'}));
});

test('stream credit wakes a partial source batch and rejects ungranted reads',async()=>{
  const s=await streamingSender({size:SW+SC+19});
  sendStreamControl(s.t,'stream-request');
  await flushUntil(()=>s.bytes===SW&&[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  assert.equal(s.readBytes,SW);
  sendStreamControl(s.t,'stream-credit',{written:SC});
  await flushUntil(()=>s.bytes===SW+SC&&[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  assert.equal(s.readBytes,SW+SC);
  assert.equal(s.reads,3);
  sendStreamControl(s.t,'stream-credit',{written:SC}); // duplicate
  sendStreamControl(s.t,'stream-credit',{written:SC+1}); // unaligned
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(s.readBytes,SW+SC);
  sendStreamControl(s.t,'stream-credit',{written:2*SC});
  await flushUntil(()=>s.controls.some(x=>x.kind==='stream-end'));
  assert.equal(s.readBytes,SW+SC+19);
  assert.equal(s.bytes,SW+SC+19);
  assert.equal(s.reads,4);
  assert.equal(s.controls.find(x=>x.kind==='stream-end').sha256,await realSha256Hex(s.source));
});

test('stream buffer wait wakes on native low-water event and cleans up on cancel',async()=>{
  const s=await streamingSender();
  const listeners=new Set(), channel=s.t.a.channel;
  channel.addEventListener=(kind,wake)=>{assert.equal(kind,'bufferedamountlow');listeners.add(wake);};
  channel.removeEventListener=(kind,wake)=>listeners.delete(wake);
  channel.bufferedAmount=SW;
  sendStreamControl(s.t,'stream-request');
  await flushUntil(()=>listeners.size===1);
  assert.equal(s.readBytes,0);
  channel.bufferedAmount=0;
  for(const wake of [...listeners])wake();
  await flushUntil(()=>s.bytes===SW&&listeners.size===1);
  sendStreamControl(s.t,'stream-cancel');
  await flushUntil(()=>s.controls.some(x=>x.kind==='stream-canceled'));
  assert.equal(s.readBytes,SW);
  assert.equal(listeners.size,0);
  assert.ok(![...s.t.sender.transportTimers.values()].some(timer=>timer.ms===45));
});

for(const outcome of ['short read','cancel during read']){
  test('stream '+outcome+' never sends a partial batch',async()=>{
    let release;
    const s=await streamingSender({read:part=>({arrayBuffer:()=>new Promise(resolve=>{release=resolve;})})});
    sendStreamControl(s.t,'stream-request');
    await flushUntil(()=>typeof release==='function');
    if(outcome==='cancel during read'){
      sendStreamControl(s.t,'stream-cancel');
      await flushUntil(()=>s.t.a.sending.get('stream-file').cancelled);
    }
    release(new ArrayBuffer(5));
    await flushUntil(()=>s.controls.some(x=>x.kind===(outcome==='short read'?'stream-error':'stream-canceled')));
    assert.equal(s.bytes,0);
    assert.equal(s.t.a.sending.size,0);
    assert.equal(s.controls.some(x=>x.kind==='stream-end'),false);
  });
}

test('unnegotiated and normal-mode peers cannot request a stream',async()=>{
  const s=await streamingSender({qa:false,size:5});
  sendStreamControl(s.t,'stream-request');
  await new Promise(resolve=>setImmediate(resolve));await new Promise(resolve=>setImmediate(resolve));
  assert.equal(s.t.a.sending.size,0);assert.equal(s.reads,0);assert.equal(s.bytes,0);
  assert.equal(s.controls.some(x=>x.kind.startsWith('stream-')),false);
  const t=await linkedFilePeers({senderQa:true});
  t.a.channel.ordered=true;
  t.sender.state.outbound.set('stream-offer',new Map([['stream-file',new Blob(['hello'])]]));
  sendStreamControl(t,'stream-request'); // no handshake
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(t.a.sending.size,0);
  // Regular legacy request remains byte-for-byte compatible.
  t.receiver.state.offers.set('sender:stream-offer',{peerId:'sender',offerId:'stream-offer',
    files:[{id:'stream-file',name:'hello.txt',size:5,status:'pending'}]});
  t.receiver.run("acceptFile(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[0])");
  await flushUntil(()=>t.receiver.state.jobs[0]?.status==='校验通过，点击保存');
  assert.equal(await t.receiver.savedBlobs[0].text(),'hello');
});

test('credit wait cancels and times out; stale attempt cannot resume or cancel retry',async()=>{
  const s=await streamingSender();
  sendStreamControl(s.t,'stream-request');
  await flushUntil(()=>s.bytes===SW&&[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  // Different outgoing legacy requests are refused while a stream is active.
  s.t.b.channel.send(JSON.stringify({kind:'request-file',offerId:'stream-offer',fileId:'stream-file'}));
  await flushUntil(()=>s.controls.some(x=>x.kind==='file-error'));
  sendStreamControl(s.t,'stream-cancel');
  await flushUntil(()=>{pumpStreamWait(s.t);return s.controls.some(x=>x.kind==='stream-canceled');});
  assert.equal(s.bytes,SW);assert.equal(s.t.a.sending.size,0);
  sendStreamControl(s.t,'stream-request'); // replay old attempt
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(s.t.a.sending.size,0);
  // Virtual wall clock, without modifying the host Date object.
  s.t.sender.run('window.streamNow=Date.now();Date=class extends Date {static now(){return window.streamNow;}}');
  sendStreamControl(s.t,'stream-request',{attempt:2});
  await flushUntil(()=>s.bytes===SW*2&&[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  sendStreamControl(s.t,'stream-credit',{written:SW});
  sendStreamControl(s.t,'stream-cancel');
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(s.t.a.sending.get('stream-file').cancelled,false);
  s.t.sender.run('window.streamNow+=31000');
  await flushUntil(()=>{pumpStreamWait(s.t);return s.controls.some(x=>x.kind==='stream-error'&&x.attempt===2);});
  assert.match(s.controls.find(x=>x.kind==='stream-error'&&x.attempt===2).message,/额度超时/);
  assert.equal(s.bytes,SW*2);assert.equal(s.t.a.sending.size,0);
});


test('additional DataChannel cannot replace the verified stream-capable channel or reset its sequence',async()=>{
  const s=await streamingSender();
  const primary=s.t.a.channel;
  sendStreamControl(s.t,'stream-request');
  await flushUntil(()=>s.bytes===SW&&[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  let closed=0;
  const extra={ordered:true,label:'room-files',readyState:'open',close(){closed++;}};
  s.t.a.pc.ondatachannel({channel:extra});
  assert.equal(closed,1);
  assert.equal(s.t.a.channel,primary);
  assert.equal(extra.onmessage,undefined);
  assert.equal(s.t.a.streamVersion,SV);
  assert.equal(s.t.a.lastStreamAttempt,1);
  sendStreamControl(s.t,'stream-cancel');
  await flushUntil(()=>{pumpStreamWait(s.t);return s.controls.some(x=>x.kind==='stream-canceled');});
  assert.equal(s.bytes,SW);
});


// Observable render/button evidence and controlled controller timers for the probe.
async function streamProbeTestRoom() {
  const t = await linkedFilePeers({receiverQa:true});
  const h = t.receiver;
  const offer = {peerId:'sender',offerId:'probe-offer',files:[
    {id:'A',name:'first.txt',size:5,status:'pending'},
    {id:'B',name:'second.txt',size:5,status:'pending'}
  ]};
  h.state.offers.set('sender:probe-offer',offer);
  const root = h.elements.get('incoming-requests');
  root.replaceChildren = (...nodes) => {root.rendered=nodes;};
  h.run(`window.showSaveFilePicker=async()=>{throw Error('probe must not open a picker')};
    const createNodeForProbeTest=document.createElement;
    document.createElement=tag=>{
      const node=createNodeForProbeTest(tag);
      node.testTag=tag; node.testChildren=[];
      node.append=(...children)=>node.testChildren.push(...children);
      return node;
    };`);
  const visit = node => [node,...(node.testChildren||[]).flatMap(visit)];
  const nodes = () => root.rendered.flatMap(visit);
  const buttons = label => nodes().filter(n=>n.testTag==='button'&&n.textContent===label);
  const hints = () => nodes().filter(n=>n.className==='item-info stream-probe-feedback')
    .map(n=>n.testChildren[0].textContent);
  const render = () => h.run('renderRoomFiles()');
  const probe = () => h.run("detectStreamCapability(state.offers.get('sender:probe-offer'))");
  const probes = () => messagesOf(t.receiverMessages,'stream-hello').length;
  const pendingTimer = () => [...h.timers.entries()].find(([,timer])=>timer.ms===5000);
  const nowExpires = () => {
    const timer = pendingTimer();
    assert.ok(timer,'one bounded probe timer');
    h.timers.delete(timer[0]);
    timer[1].cb();
  };
  render();
  return {t,h,offer,render,buttons,hints,probe,probes,pendingTimer,nowExpires};
}

test('QA stream probe feedback deduplicates, expires once per sender and keeps ordinary receive',async()=>{
  const s=await streamProbeTestRoom(), {h,t}=s;
  const probeButton=s.buttons('检测流式支持')[0];
  probeButton.emit('click');
  // Imperative mirror/stale clicks also cannot send extra probes during the wait.
  s.probe();
  assert.equal(s.probes(),1,'one manual probe while awaiting a reply');
  assert.equal(s.buttons('检测中…').length,2);
  assert.ok(s.buttons('检测中…').every(button=>button.disabled));
  assert.equal(s.hints().length,0);
  assert.equal(h.state.jobs.length,0);
  assert.ok(s.buttons('接收').every(button=>button.disabled===false));
  s.nowExpires();
  assert.deepEqual(s.hints(),['未确认对端支持流式接收，可使用普通接收。']);
  assert.ok(s.buttons('重新检测').every(button=>button.disabled===false));
  assert.equal(s.pendingTimer(),undefined);
  assert.equal(s.probes(),1,'timeout never re-probes automatically');
  assert.equal(messagesOf(t.receiverMessages,'request-file').length,0,'timeout never starts an ordinary receive');
  assert.equal(messagesOf(t.receiverMessages,'stream-request').length,0);
  h.run('homeEnglish=true;renderRoomFiles()');
  assert.deepEqual(s.hints(),['Couldn’t confirm streaming support. You can still use Receive.']);
  assert.equal(s.buttons('Check again').length,2);
  s.buttons('Check again')[0].emit('click');
  assert.equal(s.probes(),2,'a manual repeat gets a fresh wait');
  assert.equal(s.hints().length,0);
  s.nowExpires();
  assert.deepEqual(s.hints(),['Couldn’t confirm streaming support. You can still use Receive.']);
  assert.equal(h.state.jobs.length,0);
});

test('QA stream probe feedback accepts a verified late capability, not mismatched or duplicate replies',async()=>{
  const s=await streamProbeTestRoom(), {h,t}=s;
  s.probe(); s.nowExpires();
  const type={kind:'stream-capability',version:SV,chunkBytes:SC,windowBytes:SW,
    headerBytes:streamProtocol.STREAM_HEADER_BYTES};
  const deliver=msg=>t.b.channel.onmessage({data:JSON.stringify(msg)});
  deliver({...type,chunkBytes:SC+1});
  assert.equal(s.hints().length,1);
  assert.notEqual(t.b.streamReceiveVersion,SV);
  deliver(type);
  assert.equal(t.b.streamReceiveVersion,SV);
  assert.equal(t.b.streamResumeVersion,0);
  assert.equal(s.hints().length,0);
  assert.ok(s.buttons('接收并保存（测试）').every(button=>button.disabled===false));
  assert.equal(s.buttons('接收并保存（测试）').length,2);
  const timer=h.run('toastTimer');
  deliver(type);
  assert.equal(h.run('toastTimer'),timer,'duplicate acknowledgement does not create a new toast');
  assert.equal(h.state.jobs.length,0);
});

test('QA stream probe feedback neither offers nor inherits a probe on unavailable or replaced paths',async()=>{
  const s=await streamProbeTestRoom(), {h,t}=s;
  h.run('delete window.showSaveFilePicker;renderRoomFiles()');
  assert.equal(s.buttons('检测流式支持').length,0);
  s.probe();
  assert.equal(s.probes(),0);
  h.run('window.showSaveFilePicker=async()=>null');
  t.b.verified=false;
  s.render(); s.probe();
  assert.equal(s.buttons('检测流式支持').length,0);
  assert.equal(s.probes(),0);
  t.b.verified=true;
  s.probe();
  const old=s.pendingTimer();
  assert.ok(old);
  // Transport invalidation must clear the timer even without an active receive.
  t.b.channel.onclose();
  assert.equal(h.timers.has(old[0]),false);
  assert.equal(s.hints().length,0);
  assert.equal(s.buttons('检测中…').length,0);
  h.run("dropPeer('sender','sender-generation')");
  await h.run("createPeer('sender','Desktop',false,'next-sender-generation',4)");
  const newPeer=h.state.peers.get('sender');
  const replacement={label:'room-files',ordered:true,readyState:'open',bufferedAmount:0,send(){}};
  newPeer.pc.ondatachannel({channel:replacement});
  newPeer.ready=true;newPeer.verified=true;newPeer.remoteReady=true;
  h.state.offers.set('sender:probe-offer',s.offer);
  s.render();
  old[1].cb();
  assert.equal(s.hints().length,0,'retired callbacks cannot mark a new channel unconfirmed');
  assert.equal(s.buttons('检测流式支持').length,2);
  assert.equal(newPeer.streamHelloRequested,false);
});

// Both endpoints now use actual app.js controllers. Only the DataChannel
// and authorized writer are simulated; no native picker or real LAN claim.
async function actualStreamPeers({size=SW+SC+19,holdWrite=false,receiverQa=true}={}) {
  const t=await linkedFilePeers({senderQa:true,receiverQa,captureBinary:false,compactDom:true});
  t.a.channel.ordered=true;
  const source=new Blob([new Uint8Array(size).fill(67)]);
  t.sender.state.outbound.set('stream-offer',new Map([['stream-file',source],['normal-file',new Blob(['hello'])]]));
  const offer={peerId:'sender',offerId:'stream-offer',files:[
    {id:'stream-file',name:'stream.bin',size,status:'pending'},
    {id:'normal-file',name:'normal.txt',size:5,status:'pending'}]};
  t.receiver.state.offers.set('sender:stream-offer',offer);
  let release, writes=0, closes=0, aborts=0;
  const held=new Promise(resolve=>{release=resolve;});
  const sink=createHash('sha256');
  const writable={async write(bytes){writes++;if(holdWrite&&writes===1)await held;sink.update(bytes);},
    async close(){closes++;},async abort(){aborts++;}};
  t.receiver.state.testWritable=writable;
  const start=()=>t.receiver.run("startStreamReceive(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[0],state.testWritable)");
  t.receiver.run("window.showSaveFilePicker=async()=>{throw Error('capability probe must not invoke a picker')}");
  t.receiver.run("detectStreamCapability(state.offers.get('sender:stream-offer'))");
  if(receiverQa)await flushUntil(()=>t.b.streamReceiveVersion===SV);
  return {t,source,offer,start,release,writable,sink,get writes(){return writes;},get closes(){return closes;},get aborts(){return aborts;}};
}

// Keep visible copy/action assertions on the actual controller and row renderer.
function destinationRows(h) {
  const root=h.elements.get('incoming-requests');
  root.replaceChildren=(...nodes)=>{root.rendered=nodes;};
  h.run("const createNodeForDestinationTest=document.createElement; document.createElement=tag=>{const node=createNodeForDestinationTest(tag);node.testTag=tag;node.testChildren=[];node.append=(...children)=>node.testChildren.push(...children);return node;};");
  const visit=node=>[node,...(node.testChildren||[]).flatMap(visit)];
  const nodes=()=>root.rendered.flatMap(visit);
  return {
    status:()=>nodes().find(n=>n.className==='transfer-status failed')?.textContent,
    buttons:label=>nodes().filter(n=>n.testTag==='button'&&n.textContent===label),
  };
}
const destinationCases = [
  {name:'quota', error:'QuotaExceededError',stage:'write',code:'storage-quota',needsCheck:false,ordinary:true,
    zh:'存储空间或浏览器配额不足，请检查可用空间或更换保存位置。',
    en:'Not enough storage space or browser quota. Check available space or choose another save location.'},
  {name:'unknown write',error:'UnknownError',stage:'write',code:'storage-io',needsCheck:false,ordinary:true,
    zh:'无法写入所选文件，请检查保存位置或重新选择。',
    en:'Couldn’t write to the selected file. Check the destination or choose another location.'},
  {name:'permission',error:'NotAllowedError',stage:'write',code:'storage-permission',needsCheck:false,ordinary:true,
    zh:'目标文件写入权限不足，请重新选择保存位置',
    en:'Destination write permission denied. Choose another location.'},
  {name:'unknown commit',error:'UnknownError',stage:'commit',code:'storage-io',needsCheck:false,ordinary:false,
    zh:'文件提交失败，请检查目标文件后重试',
    en:'File commit failed. Check the destination before retrying.'},
  {name:'uncertain cleanup',error:'QuotaExceededError',stage:'write',code:'storage-quota',needsCheck:true,ordinary:false,
    zh:'无法确认未完成的数据已清除，请先检查目标文件。',
    en:'Couldn’t confirm incomplete data was cleared. Check the destination file first.'},
];
for (const c of destinationCases) {
  test('destination copy and recovery buttons: '+c.name,async()=>{
    const s=await actualStreamPeers({size:SW+SC+19}), h=s.t.receiver;
    const rows=destinationRows(h);
    const fail=async()=>{throw Object.assign(Error('private disk full path'),{name:c.error});};
    if(c.stage==='commit') s.writable.close=fail;
    else s.writable.write=fail;
    if(c.needsCheck) s.writable.abort=async()=>{throw Error('private cleanup path')};
    assert.equal(s.start(),true);
    const failed=h.state.active;
    await flushUntil(()=>{pumpStreamWait(s.t);return !failed.streamSession;});
    assert.equal(failed.streamSaved,false);
    assert.equal(failed.url,null);
    assert.equal(failed.streamMetrics.localFailure.stage,c.stage);
    assert.equal(failed.streamMetrics.localFailure.code,c.code);
    assert.equal(failed.streamMetrics.cleanupUncertain,c.needsCheck);
    const requests=()=>messagesOf(s.t.receiverMessages,'request-file');
    assert.equal(requests().length,0,'no automatic ordinary fallback');
    for(const zh of [true,false]){
      h.run('homeEnglish='+(!zh)+';renderRoomFiles()');
      const rendered=rows.status();
      assert.ok(rendered?.startsWith((zh?'失败：':'Failed: ')+(zh?c.zh:c.en)+' · '),rendered);
      assert.equal(rendered.includes('private disk full path'),false);
      const reselect=rows.buttons(zh?'重新选择保存位置':'Choose another save location');
      assert.equal(reselect.length,1);
      assert.equal(reselect[0].disabled,false);
      const regular=rows.buttons(zh?'改用普通接收':'Use ordinary Receive instead');
      assert.equal(regular.length,Number(c.ordinary));
      const snapshot=h.run('roomViewSnapshot().jobs[0]');
      assert.equal(snapshot.streamCleanupUncertain,c.needsCheck,'bounded rollback outcome is carried to mirrors');
      h.run("confirmAction=async(title,message)=>{window.destinationWarning=message;return false}");
      await h.run('confirmClearDownloadCaches()');
      const warning=h.run('window.destinationWarning');
      assert.equal(warning.includes(zh?'无法确认未完成的数据已清除，请先检查目标文件。':
        'Couldn’t confirm incomplete data was cleared. Check the destination file first.'),c.needsCheck);
    }
    assert.equal(requests().length,0);
    if(c.name==='unknown write'){
      rows.buttons('Use ordinary Receive instead')[0].emit('click');
      assert.equal(requests().length,1);
      assert.equal(requests()[0].offset,undefined);
      await flushUntil(()=>{pumpStreamWait(s.t);return h.state.jobs[0]?.url;});
      assert.equal(await realSha256Hex(h.savedBlobs.at(-1)),await realSha256Hex(s.source));
    }
  });
}
test('destination copy cleanup warning follows structured state, not Chinese status punctuation',async()=>{
  const h=harness({qa:true,compactDom:true});
  h.run("state.code='5832';confirmAction=async(title,message)=>{window.destWarning=message;return false}");
  const job={peerId:'p',offerId:'o',fileId:'f',name:'test.bin',size:5,received:0,
    streamMode:true,streamSaved:false,url:null,status:'失败：文件提交失败，请检查目标文件后重试'};
  h.state.jobs=[job];
  const check=async(expected)=>{
    await h.run('confirmClearDownloadCaches()');
    assert.equal(h.run("window.destWarning.includes('无法确认未完成的数据已清除')"),expected);
  };
  job.streamMetrics={cleanupState:'unconfirmed',cleanupUncertain:true};
  await check(true);
  const wire=h.run('roomViewSnapshot().jobs[0]');
  assert.equal(wire.streamCleanupUncertain,true);
  delete job.streamMetrics; job.streamCleanupUncertain=wire.streamCleanupUncertain;
  await check(true);
  job.streamCleanupUncertain=false;
  await check(false);
  delete job.streamCleanupUncertain; // older mirror, no confirmed cleanup field
  await check(true);
  job.streamSaved=true;
  await check(false);
});

test('explicit ordinary restart after confirmed stream quota cleanup preserves unrelated saved data and starts at zero once',async()=>{
  const s=await actualStreamPeers({size:SW+SC+19}), h=s.t.receiver;
  const otherBefore=h.savedBlobs.length;
  h.run("acceptFile(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[1])");
  await flushUntil(()=>h.state.jobs[0]?.url);
  const other=h.state.jobs[0], otherUrl=other.url;
  let realWrites=0;
  s.writable.write=async()=>{
    if (realWrites++) throw Object.assign(Error('fixture quota'),{name:'QuotaExceededError'});
  };
  assert.ok(s.start());
  const failed=h.state.active;
  await flushUntil(()=>{pumpStreamWait(s.t);return !failed.streamSession;});
  const requests=()=>messagesOf(s.t.receiverMessages,'request-file').filter(m=>m.fileId==='stream-file');
  assert.equal(failed.streamMetrics.localFailure.code,'storage-quota');
  assert.ok(failed.streamMetrics.writtenBytes>0);
  assert.equal(requests().length,0);
  const call="retryStreamAsOrdinary(state.testFailed,state.testOffer,state.testOffer.files[0])";
  Object.assign(h.state,{testFailed:failed,testOffer:s.offer});
  for (const [before,after] of [
    ["state.testFailed.streamMetrics.cleanupState='unconfirmed'","state.testFailed.streamMetrics.cleanupState='confirmed'"],
    ["state.testFailed.streamMetrics.channelBarrierPending=true","state.testFailed.streamMetrics.channelBarrierPending=false"],
    ["state.peers.get('sender').receiveDrain={}","state.peers.get('sender').receiveDrain=null"],
    ["state.peers.get('sender').ready=false","state.peers.get('sender').ready=true"],
    ["state.peers.delete('sender')","state.peers.set('sender',state.testPeer)"],
    ["state.offers.set('sender:stream-offer',{...state.testOffer})","state.offers.set('sender:stream-offer',state.testOffer)"],
  ]) {
    h.state.testPeer=s.t.b;
    h.run(before); h.run(call);
    assert.equal(requests().length,0,before);
    assert.ok(h.state.jobs.includes(failed),before);
    h.run(after);
  }
  h.run(call); h.run(call); // An obsolete UI callback cannot duplicate the new attempt.
  assert.equal(requests().length,1);
  assert.equal(requests()[0].offset,undefined);
  await flushUntil(()=>{pumpStreamWait(s.t);return h.state.jobs.find(job=>job.fileId==='stream-file')?.url;});
  assert.equal(h.state.jobs.filter(job=>job.fileId==='stream-file').length,1);
  assert.ok(h.state.jobs.includes(other));
  assert.equal(other.url,otherUrl);
  assert.equal(h.revokedUrls.length,0);
  assert.equal(h.savedBlobs.length,otherBefore+2);
  assert.equal(await realSha256Hex(h.savedBlobs.at(-1)),await realSha256Hex(s.source));
});

test('actual QA receiver writes one pass, then normal queued receive remains compatible',async()=>{
  const s=await actualStreamPeers({size:33*1024*1024+19,holdWrite:true});
  assert.equal(s.start(),true);
  const job=s.t.receiver.state.active, session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW&&[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  assert.equal(job.chunks.length,0);assert.equal(s.writes,1);
  assert.equal(s.t.receiver.savedBlobs.length,0);
  s.t.receiver.run("acceptFile(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[1])");
  s.release();
  await flushUntil(()=>{pumpStreamWait(s.t);return job.streamSaved&&s.t.receiver.savedBlobs.length===1;},30000);
  assert.equal(s.closes,1);assert.equal(s.aborts,0);
  assert.equal(job.status,'校验通过，已保存到设备');
  assert.equal(job.streamSession,null);assert.equal(job.url,null);
  assert.equal(s.sink.digest('hex'),await realSha256Hex(s.source));
  assert.equal(await s.t.receiver.savedBlobs[0].text(),'hello');
  assert.equal((await session.receiver.result).peakPending,SW);
  console.log('STREAM_CONTROLLER_BASELINE '+JSON.stringify({bytes:job.size,peakPending:SW,scope:'actual controllers, fake channel and sink'}));
});
test('slow writes still return credit promptly; fast writes share cumulative ACKs',async()=>{
  const s=await actualStreamPeers({size:SW+19,holdWrite:true});
  s.t.receiver.run("window.writeClock=0;performance={now:()=>window.writeClock}");
  assert.equal(s.start(),true);
  const job=s.t.receiver.state.active,session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW);
  assert.equal(messagesOf(s.t.receiverMessages,'stream-credit').length,0);
  s.t.receiver.run('window.writeClock=300');
  s.release();
  await flushUntil(()=>job.streamSaved);
  const credits=messagesOf(s.t.receiverMessages,'stream-credit').map(m=>m.written);
  assert.equal(credits[0],SC,'slow partial write immediately returns its credit');
  const middle=credits.slice(1).filter(n=>n<job.size);
  assert.ok(middle.length>0&&middle.every((n,i)=>{
    const delta=n-(i?middle[i-1]:credits[0]);
    return delta>=4*SC && delta<=STREAM_WRITE_BATCH_BYTES+3*SC;
  }));
  assert.ok(credits.length<=Math.ceil(job.size/(4*SC))+1);
  assert.ok(credits.every((n,i)=>n<=(i===credits.length-1?job.size:credits[i+1])));
  assert.equal(s.sink.digest('hex'),await realSha256Hex(s.source));
  assert.equal(session.receiver.stats.peakPending,SW);
});

// Opt-in comparison on the same host, one isolated process per run.
// Fake ordered channel and mock asynchronous sink; no LAN/disk speed claim.
if(process.env.SAMEWAVE_STREAM_MIB) {
  test('stream controller performance probe',async()=>{
    const sizeMiB=Number(process.env.SAMEWAVE_STREAM_MIB);
    assert.ok([33,100].includes(sizeMiB));
    const size=sizeMiB*1024*1024+19;
    const s=await actualStreamPeers({size});
    const file=s.t.sender.state.outbound.get('stream-offer').get('stream-file');
    const slice=file.slice.bind(file);
    let sourceReads=0,sourceBytes=0,maxRead=0;
    file.slice=(start,end)=>{
      const part=slice(start,end);
      sourceReads++;sourceBytes+=part.size;maxRead=Math.max(maxRead,part.size);
      return part;
    };
    s.t.receiver.run("window.streamPaints=0;{const render=renderRoomFiles;renderRoomFiles=()=>{window.streamPaints++;return render();};}");
    const started=performance.now();
    const pump=setInterval(()=>pumpStreamWait(s.t),45);
    try {
      assert.equal(s.start(),true);
      await flushUntil(()=>s.t.receiver.state.jobs[0].streamSaved,180000);
      const elapsedMs=Math.round(performance.now()-started);
      const job=s.t.receiver.state.jobs[0];
      file.slice=slice; // exclude independent readback from source statistics
      assert.equal(sourceBytes,size);
      assert.equal(s.sink.digest('hex'),await realSha256Hex(s.source));
      assert.equal(job.streamMetrics.peakPendingBytes<=SW,true);
      console.log('STREAM_CONTROLLER_PROBE '+JSON.stringify({sizeMiB,elapsedMs,sourceReads,maxRead,
        credits:messagesOf(s.t.receiverMessages,'stream-credit').length,paints:s.t.receiver.run('window.streamPaints'),
        peakPending:job.streamMetrics.peakPendingBytes,readback:true}));
    } finally {clearInterval(pump);}
  });
}

test('stream cancel waits for ordered terminal before starting ordinary queued receive',async()=>{
  const s=await actualStreamPeers({holdWrite:true});
  assert.equal(s.start(),true);
  const job=s.t.receiver.state.active, session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW&&[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  s.t.receiver.run("acceptFile(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[1]);cancelJob(state.active)");
  assert.equal(s.t.receiver.state.active,job);
  await flushUntil(()=>s.aborts===1);
  assert.equal(s.t.receiver.state.active,job,'no raw request before terminal');
  await flushUntil(()=>{pumpStreamWait(s.t);return s.t.receiver.savedBlobs.length===1;});
  s.release();
  assert.equal(job.status,'已取消');assert.equal(s.closes,0);
  assert.equal(await s.t.receiver.savedBlobs[0].text(),'hello');
});
for(const abortFails of [false,true]){
  test('app disk write failure reports rollback accurately and never falls back (abort failure: '+abortFails+')',async()=>{
    const s=await actualStreamPeers({size:SW+SC});
    s.writable.write=async()=>{const err=Error('private disk location');err.name='QuotaExceededError';throw err;};
    if(abortFails)s.writable.abort=async()=>{throw Error('private cleanup error');};
    assert.equal(s.start(),true);
    const job=s.t.receiver.state.active;
    await flushUntil(()=>!job.streamSession);
    assert.equal(job.streamSaved,false);
    assert.equal(job.url,null);
    assert.equal(job.chunks.length,0);
    assert.equal(job.streamMetrics.cleanupUncertain,abortFails);
    assert.match(job.status,abortFails?/无法确认未完成的数据已清除/:/空间或浏览器配额不足/);
    const outcome=s.t.receiver.run('diagnosticsSnapshot().receive.recent[0]');
    assert.equal(outcome.failure,abortFails?'stream-cleanup-unconfirmed':'storage-quota');
    assert.equal(outcome.stream.localFailure.stage,'write');
    assert.equal(outcome.stream.localFailure.code,'storage-quota');
    assert.equal(outcome.stream.cleanupState,abortFails?'unconfirmed':'confirmed');
    assert.equal(outcome.stream.cleanupFailureCode,abortFails?'storage-io':null);
    assert.equal(outcome.stream.writtenBytes,0);
    assert.equal(outcome.stream.pendingBytes,0);
    assert.ok(!JSON.stringify(outcome).includes('private cleanup error'));
    assert.equal(s.closes,0);
    assert.equal(s.t.receiver.savedBlobs.length,0);
    assert.equal(messagesOf(s.t.receiverMessages,'request-file').length,0);
    assert.ok(!JSON.stringify(s.t.receiver.run('diagnosticsSnapshot()')).includes('private disk location'));
  });
}

test('stream signal recovery discards the writer and never auto-receives a Blob',async()=>{
  const s=await actualStreamPeers({holdWrite:true});
  s.t.b.streamResumeVersion=0; // Legacy v1 peer, no resume extension.
  assert.equal(s.start(),true);
  const job=s.t.receiver.state.active,session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW);
  s.t.receiver.FakeWebSocket.sockets[0].close();
  await flushUntil(()=>!job.streamSession);
  s.release();
  assert.equal(s.aborts,1);assert.equal(s.closes,0);
  assert.equal(job.recovering,false);assert.equal(job.streamSaved,false);
  assert.match(job.status,/重新选择/);
  assert.equal(s.t.receiver.savedBlobs.length,0);
});
test('picker dismissal never opens writer or sends stream request',async()=>{
  const s=await actualStreamPeers();
  s.t.receiver.run("window.showSaveFilePicker=async()=>{const e=new Error('dismissed');e.name='AbortError';throw e;}");
  await s.t.receiver.run("chooseStreamFile(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[0])");
  assert.equal(s.t.receiver.state.jobs.length,0);
  assert.equal(s.t.receiver.state.active,null);
  assert.equal(s.t.receiver.run('streamPickerPending'),false);
  assert.equal(s.t.receiverMessages.some(x=>JSON.parse(x).kind==='stream-request'),false);
});
test('picker returning after room exit aborts opened writer and cannot request a file',async()=>{
  const s=await actualStreamPeers();
  s.t.receiver.run("window.showSaveFilePicker=async()=>({createWritable:()=>new Promise(resolve=>{window.releaseWriter=resolve;})})");
  const pending=s.t.receiver.run("chooseStreamFile(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[0])");
  await flushUntil(()=>s.t.receiver.run('typeof window.releaseWriter==="function"'));
  // Keep the actual object outside the room state only in this test.
  s.t.receiver.run('window.heldWriter=state.testWritable; leaveRoomLocally();window.releaseWriter(window.heldWriter)');
  await pending;
  assert.equal(s.aborts,1);assert.equal(s.t.receiver.state.jobs.length,0);
  assert.equal(s.t.receiverMessages.some(x=>JSON.parse(x).kind==='stream-request'),false);
});
test('unconfirmed ordinary drain blocks selecting or starting a disk stream',async()=>{
  const s=await actualStreamPeers({size:19});
  s.t.b.receiveDrain={failed:true};
  assert.equal(s.t.receiver.run('streamPickerDisabled(state.offers.get("sender:stream-offer"),state.offers.get("sender:stream-offer").files[0])'),true);
  assert.equal(s.start(),false);
  assert.equal(s.writes,0);
  assert.equal(s.t.receiverMessages.some(x=>JSON.parse(x).kind==='stream-request'),false);
});

test('normal receiver cannot start a stream even with a supplied writable',async()=>{
  const s=await actualStreamPeers({receiverQa:false});
  assert.equal(s.start(),false);
  assert.equal(s.t.receiver.state.active,null);
  assert.equal(s.writes,0);
});


test('bad streamed payload never commits or creates a Blob',async()=>{
  const s=await actualStreamPeers({size:19});
  const original=s.t.a.channel.send;
  s.t.a.channel.send=data=>{
    if(data instanceof ArrayBuffer){data=data.slice(0);new Uint8Array(data)[data.byteLength-1]^=1;}
    original(data);
  };
  assert.equal(s.start(),true);
  const job=s.t.receiver.state.active;
  await flushUntil(()=>!job.streamSession);
  assert.match(job.status,/SHA-256/);
  assert.equal(s.closes,0);assert.equal(s.aborts,1);
  assert.equal(s.t.receiver.savedBlobs.length,0);
});
test('pagehide aborts the writer but cannot bypass the ordered terminal barrier',async()=>{
  const s=await actualStreamPeers({holdWrite:true});
  assert.equal(s.start(),true);
  const job=s.t.receiver.state.active,session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW&&[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  s.t.receiver.run("acceptFile(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[1]);window.handlers.pagehide()");
  await flushUntil(()=>s.aborts===1);
  assert.equal(session.terminal,false);
  assert.equal(s.t.receiver.state.active,job);
  await flushUntil(()=>{pumpStreamWait(s.t);return s.t.receiver.savedBlobs.length===1;});
  s.release();
  assert.match(job.status,/标签页关闭/);
  assert.equal(await s.t.receiver.savedBlobs[0].text(),'hello');
});
test('missing stream terminal drops the old channel before normal queued receive',async()=>{
  const s=await actualStreamPeers({holdWrite:true});
  const original=s.t.a.channel.send;
  s.t.a.channel.send=data=>{
    if(typeof data==='string'&&JSON.parse(data).kind==='stream-canceled')return;
    original(data);
  };
  assert.equal(s.start(),true);
  const job=s.t.receiver.state.active,session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW&&[...s.t.sender.transportTimers.values()].some(x=>x.ms===45));
  s.t.receiver.run("acceptFile(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[1]);cancelJob(state.active)");
  await flushUntil(()=>{pumpStreamWait(s.t);return s.t.a.sending.size===0&&s.aborts===1;});
  assert.equal(session.terminal,false);assert.equal(s.t.receiver.state.active,job);
  const timer=s.t.receiver.timers.get(job.timer);
  assert.ok(timer);
  s.t.receiver.timers.delete(job.timer);timer.cb();
  await flushUntil(()=>!job.streamSession);
  s.release();
  assert.equal(s.t.receiver.state.peers.has('sender'),false);
  assert.equal(s.t.receiverMessages.some(x=>JSON.parse(x).kind==='request-file'),false);
  assert.equal(s.t.receiver.savedBlobs.length,0);
});


function delegateTicket(s) {
  const h=s.t.receiver;
  h.run("ownerRoomChannel={code:state.code, channel:{postMessage(){},close(){}},saveChannel:{close(){}},heartbeat:null}");
  return h.run("({kind:'stream-save', code:state.code,ownerTabId:localRoomTabId,revision:streamPickerRevision,channelId:state.peers.get('sender').streamChannelId,exitRevision:readRoomExitRevision(state.code),peerId:'sender',offerId:'stream-offer',fileId:'stream-file',name:'stream.bin',size:state.offers.get('sender:stream-offer').files[0].size})");
}
test('delegated stream save consumes snapshot revision once and checks permission without prompting',async()=>{
  const s=await actualStreamPeers({size:19});
  const h=s.t.receiver;
  const ticket=delegateTicket(s);
  let query=0,opens=0,releasePermission;
  const permission=new Promise(resolve=>{releasePermission=resolve;});
  h.state.delegation={...ticket,handle:{kind:'file',
    queryPermission(options){query++;assert.equal(options.mode,'readwrite');return permission;},
    createWritable(options){opens++;assert.equal(options.mode,'exclusive');return s.writable;},
    requestPermission(){assert.fail('background permission request');}}};
  const first=h.run('acceptDelegatedStreamSave(ownerRoomChannel,state.delegation)');
  await flushUntil(()=>query===1);
  await h.run('acceptDelegatedStreamSave(ownerRoomChannel,state.delegation)');
  assert.equal(query,1);assert.equal(opens,0);
  releasePermission('granted');await first;
  await flushUntil(()=>h.state.jobs[0]?.streamSaved===true);
  assert.equal(opens,1);assert.equal(s.closes,1);
  await h.run('acceptDelegatedStreamSave(ownerRoomChannel,state.delegation)');
  assert.equal(opens,1);
});
test('delegated handle denied or stale channel cannot open a writer or fall back',async()=>{
  const s=await actualStreamPeers({size:19});
  const h=s.t.receiver,ticket=delegateTicket(s);
  let queries=0,opens=0;
  h.state.delegation={...ticket,handle:{kind:'file',queryPermission:async()=>{queries++;return 'prompt';},
    createWritable:async()=>{opens++;return s.writable;},requestPermission(){assert.fail('prompt forbidden');}}};
  await h.run("acceptDelegatedStreamSave(ownerRoomChannel,{...state.delegation,channelId:'stale-channel'})");
  assert.equal(queries,0);
  await h.run('acceptDelegatedStreamSave(ownerRoomChannel,state.delegation)');
  assert.equal(queries,1);assert.equal(opens,0);assert.equal(h.state.jobs.length,0);
  assert.equal(s.t.receiverMessages.some(x=>JSON.parse(x).kind==='stream-request'),false);
  assert.equal(s.t.receiverMessages.some(x=>JSON.parse(x).kind==='request-file'),false);
});
test('delegated permission finishing after pagehide cannot open writer',async()=>{
  const s=await actualStreamPeers({size:19});
  const h=s.t.receiver,ticket=delegateTicket(s);
  let release,opens=0;
  h.state.delegation={...ticket,handle:{kind:'file',queryPermission:()=>new Promise(resolve=>{release=resolve;}),
    createWritable(){opens++;return s.writable;}}};
  const pending=h.run('acceptDelegatedStreamSave(ownerRoomChannel,state.delegation)');
  await flushUntil(()=>Boolean(release));
  h.run('window.handlers.pagehide()');
  release('granted');await pending;
  assert.equal(opens,0);assert.equal(h.state.jobs.length,0);
});
test('stream diagnostics report only bounded numeric storage metrics and confirmed save',async()=>{
  const s=await actualStreamPeers({size:19});
  assert.equal(s.start(),true);
  await flushUntil(()=>s.t.receiver.state.jobs[0]?.streamSaved===true);
  const outcome=s.t.receiver.run('diagnosticsSnapshot().receive.recent[0]');
  assert.equal(outcome.phase,'saved');assert.equal(outcome.saveReady,false);
  assert.equal(outcome.stream.writtenBytes,19);
  assert.equal(outcome.stream.peakPendingBytes,19);
  assert.equal(outcome.stream.saved,true);assert.equal(outcome.stream.cleanupUncertain,false);
  assert.equal(outcome.stream.writerPhase,'saved');
  assert.equal(outcome.stream.cleanupState,'not-required');
  assert.equal(outcome.stream.localFailure,null);
  assert.equal(outcome.stream.acceptedBytes,19);
  assert.equal(outcome.stream.pendingBytes,0);
  assert.equal(JSON.stringify(outcome).includes('stream.bin'),false);
});

test('unsettled writer blocks a new stream until actual abort result after recovery',async()=>{
  const s=await actualStreamPeers({holdWrite:true});
  s.t.b.streamResumeVersion=0; // Legacy v1 peer, no resume extension.
  const h=s.t.receiver;
  let finishAbort;
  s.writable.abort=()=>new Promise(resolve=>{finishAbort=resolve;});
  assert.equal(s.start(),true);
  const job=h.state.active,session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW);
  h.run('suspendReceivesForSignalRecovery()');
  assert.equal(h.state.active,null);
  assert.ok(finishAbort);
  assert.equal(h.run("Boolean(streamWriterSession)"),true);
  assert.equal(h.run("streamTarget(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[1])"),null);
  finishAbort();s.release();
  await flushUntil(()=>job.streamSession===null);
  assert.equal(h.run("Boolean(streamWriterSession)"),false);
  assert.equal(job.recovering,false);
});


test('invalid stored session or mirror values cannot interfere with fresh room entry', async () => {
  const invalid = ['{broken', '42', '[]', JSON.stringify({code:'PREVIOUS'}),
    JSON.stringify({code:'PREVIOUS',id:'old-id',token:{}}),
    JSON.stringify({code:'PREVIOUS',id:'old-id',token:'不合法'}),
    JSON.stringify({code:'bad!',id:'old-id',token:'old-token'}),
    JSON.stringify({code:'ROOM42',id:'old-id',token:'x'.repeat(129)})];
  for (const storedSession of invalid) {
    const t=harness({storedSession,storedMirrorCode:'old!'});
    assert.equal(t.elements.get('room-code-input').value,'5832');
    assert.equal(t.run('remembered()'),null);
    assert.equal(t.run("sessionStorage.getItem('lan-room-session')"),null);
    assert.equal(t.run("sessionStorage.getItem('lan-room-mirror-code')"),null);
    await t.elements.get('enter-room').onclick();
    const ws=t.FakeWebSocket.sockets[0];
    ws.open();
    assert.equal(ws.sent[0].code,'5832');
    assert.equal(ws.sent[0].id,undefined);
    assert.equal(ws.sent[0].token,undefined);
  }
});

test('valid stored session still prefills and resumes only on explicit entry', async () => {
  const t=harness({rememberedCode:'PREVIOUS'});
  assert.equal(t.elements.get('room-code-input').value,'PREVIOUS');
  assert.equal(t.FakeWebSocket.sockets.length,0);
  await t.elements.get('enter-room').onclick();
  const socket=t.FakeWebSocket.sockets[0];
  socket.open();
  assert.equal(socket.sent[0].id,'old-id');
  assert.equal(socket.sent[0].token,'old-token');
  assert.equal(socket.sent[0].code,'PREVIOUS');
});

test('blocked session writes and removals cannot interrupt welcome, peer setup or Leave', async () => {
  const t=harness({rememberedCode:'5832',storageFailures:['set','remove']});
  t.run("window.localStorage.setItem('orbit-pair-language','en');window.localStorage.setItem('orbit-pair-theme','dark');window.localStorage.setItem('device-key','Custom Device')");
  await t.elements.get('enter-room').onclick();
  const socket=t.FakeWebSocket.sockets[0];
  socket.open();
  await t.run('handleServer({type:"welcome",code:"5832",id:"new-id",token:"new-token",generation:"gen-1",name:"Amber Fox",peers:[{id:"other",name:"Phone",generation:"gen-2"}]})');
  assert.equal(t.state.code,'5832');
  assert.equal(t.state.peers.size,1);
  assert.equal(t.elements.get('room-screen').hidden,false);
  assert.equal(t.elements.get('enter-room').disabled,false);
  assert.equal(t.run('remembered().id'),'new-id');
  assert.equal(t.run('remembered().token'),'new-token');
  assert.ok(t.run('signalKeepaliveTimer!==null'));
  t.run('leaveRoomLocally()');
  assert.equal(t.state.code,'');
  assert.equal(t.state.peers.size,0);
  assert.equal(t.elements.get('room-screen').hidden,true);
  assert.equal(t.run('remembered()'),null);
  assert.equal(t.run('signalKeepaliveTimer'),null);
  assert.equal(t.run("window.localStorage.getItem('orbit-pair-language')"),'en');
  assert.equal(t.run("window.localStorage.getItem('orbit-pair-theme')"),'dark');
  assert.equal(t.run("window.localStorage.getItem('device-key')"),'Custom Device');
  await t.elements.get('enter-room').onclick();
  const next=t.FakeWebSocket.sockets.at(-1);
  next.open();
  assert.equal(next.sent[0].id,undefined,'failed removal must not revive an old token in this tab');
  assert.equal(next.sent[0].token,undefined);
});

test('blocked session reads fall back to a fresh code, then live session works in memory', async () => {
  const t=harness({rememberedCode:'PREVIOUS',storageFailures:['get','set','remove']});
  assert.equal(t.elements.get('room-code-input').value,'5832');
  await t.elements.get('enter-room').onclick();
  const ws=t.FakeWebSocket.sockets[0];
  await join(t,ws);
  assert.equal(ws.sent[0].id,undefined);
  assert.equal(t.run('remembered().id'),'local-id');
  assert.equal(t.elements.get('room-screen').hidden,false);
  t.run('leaveRoomLocally()');
  assert.equal(t.run('remembered()'),null);
});

test('room invitation overrides prior input but does not enter until explicit click', async () => {
  const t=harness({hash:'#room=next2026',rememberedCode:'PREVIOUS'});
  assert.equal(t.elements.get('room-code-input').value,'NEXT2026');
  assert.equal(t.FakeWebSocket.sockets.length,0);
  await t.elements.get('enter-room').onclick();
  const socket=t.FakeWebSocket.sockets[0];
  assert.ok(socket);
  socket.open();
  assert.equal(socket.sent[0].code,'NEXT2026');
  assert.equal(socket.sent[0].token,undefined);
  assert.equal(socket.sent[0].id,undefined);
  assert.equal(t.run('location.hash'),'');
});
test('room invitation hashchange fills home input without changing active room',()=>{
  const t=harness();
  t.run("location.hash='#room=ABCD';window.handlers.hashchange()");
  assert.equal(t.elements.get('room-code-input').value,'ABCD');
  assert.equal(t.FakeWebSocket.sockets.length,0);
  t.state.code='ABCD';
  t.run("location.hash='#room=EFGH';window.handlers.hashchange()");
  assert.equal(t.elements.get('room-code-input').value,'ABCD');
  assert.equal(t.state.code,'ABCD');
});
test('room link copy uses only origin and room code, with truthful fallback',async()=>{
  const t=harness({debug:true,hash:'#room=ROOM42'});
  t.state.code='ROOM42';t.state.token='not-shared';t.state.id='not-shared-id';
  t.run("navigator.clipboard={writeText:async text=>{window.copied=text}}");
  await t.elements.get('copy-room-link').onclick();
  assert.equal(t.run('window.copied'),'https://test.example/#room=ROOM42');
  assert.equal(t.elements.get('toast-message').textContent,'邀请链接已复制');
  const fallback=harness();
  fallback.state.code='0007';
  await fallback.elements.get('copy-room-link').onclick();
  assert.equal(fallback.elements.get('feedback').textContent,'邀请链接：https://test.example/#room=0007');
  assert.equal(fallback.elements.get('toast').dataset.tone, 'warning');
  assert.equal(fallback.elements.get('toast-message').textContent, '无法自动复制，请手动复制邀请链接');
});


test('pending suggested code cannot replace an invitation equal to the prior input',async()=>{
  const t=harness();
  t.run("fetch=()=>new Promise(resolve=>{window.resolveSuggestion=resolve;})");
  const pending=t.run('suggestCode()');
  t.run("location.hash='#room=5832';window.handlers.hashchange();window.resolveSuggestion({ok:true,json:async()=>({code:'9999'})})");
  await pending;
  assert.equal(t.elements.get('room-code-input').value,'5832');
  assert.equal(t.FakeWebSocket.sockets.length,0);
});


test('receive rate uses monotonic samples, smoothing, stall expiry and new-attempt reset',()=>{
  const t=harness();
  t.run("window.rateClock=0;performance={now:()=>window.rateClock};state.active={size:10485760,received:0,status:'传输中',cancelled:false};resetReceiveRate(state.active)");
  assert.equal(t.run('receiveRateText(state.active)'),'正在估算速度…');
  t.run('window.rateClock=250;state.active.received=262144;recordReceiveProgress(state.active)');
  assert.equal(t.run('receiveRateSnapshot(state.active).bytesPerSecond'),0);
  t.run('window.rateClock=500;state.active.received=524288;recordReceiveProgress(state.active)');
  assert.equal(t.run('receiveRateSnapshot(state.active).bytesPerSecond'),1048576);
  assert.equal(t.run('receiveRateText(state.active)'),'1.0 MB/s · 剩余约 10 秒');
  t.run('window.rateClock=1000;state.active.received=1572864;recordReceiveProgress(state.active)');
  assert.equal(t.run('receiveRateSnapshot(state.active).bytesPerSecond'),1415577.6);
  t.run('window.rateClock=3500');
  assert.equal(t.run('receiveRateText(state.active)'),'暂时无进度');
  assert.equal(t.run('receiveRateSnapshot(state.active).bytesPerSecond'),0);
  t.run('state.active.received+=16384;recordReceiveProgress(state.active)');
  assert.equal(t.run('receiveRateText(state.active)'),'正在估算速度…');
  t.run('window.rateClock=4000;state.active.received+=524288;recordReceiveProgress(state.active)');
  assert.equal(t.run('receiveRateSnapshot(state.active).bytesPerSecond'),1048576);
  t.run("state.active.received=0;resetReceiveRate(state.active)");
  assert.equal(t.run('receiveRateSnapshot(state.active).bytesPerSecond'),0);
  for(const status of ['排队中','等待发送端','校验中','正在提交文件','已取消','失败：连接中断']){
    t.state.active.status=status;
    assert.equal(t.run('receiveRateText(state.active)'),'');
    assert.equal(t.run('receiveRateSnapshot(state.active)'),null);
  }
  t.run("state.active.status='传输中';state.active.size=0");
  assert.equal(t.run('receiveRateText(state.active)'),'');
});

test('real ordinary receive counts accepted bytes and idle tick updates only rate label',async()=>{
  const t=harness({compactDom:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("sender","Desktop",true,"gen-sender")');
  const peer=t.state.peers.get('sender');peer.ready=true;peer.channel.readyState='open';
  t.run("window.rateClock=0;performance={now:()=>window.rateClock}");
  t.state.offers.set('sender:rate-offer',{peerId:'sender',offerId:'rate-offer',files:[{id:'f1',name:'rate.bin',size:65536,status:'pending'}]});
  t.run("acceptFile(state.offers.get('sender:rate-offer'),state.offers.get('sender:rate-offer').files[0])");
  await t.run("receiveChannel(state.peers.get('sender'),JSON.stringify({kind:'file-start',offerId:'rate-offer',fileId:'f1',size:65536}))");
  t.run("window.rateClock=500;handleBinary(state.peers.get('sender'),new ArrayBuffer(16384))");
  assert.equal(t.state.active.received,16384);
  assert.equal(t.run('receiveRateLabel.node.textContent'),'32.0 KB/s · 剩余约 2 秒');
  assert.equal(t.run('roomViewSnapshot().jobs[0].transferRate.bytesPerSecond'),32768);
  const interval=t.run('receiveRateTimer');
  const label=t.run('receiveRateLabel.node');
  t.run('window.rateClock=3000');
  t.intervals.get(interval).cb();
  assert.equal(label.textContent,'暂时无进度');
  assert.equal(t.run('receiveRateLabel.node'),label,'ticker updates only the rate node');
  t.run('cancelJob(state.active)');
  assert.equal(t.run('receiveRateTimer'),null);
  assert.equal(t.intervals.has(interval),false);
  assert.equal(t.run('roomViewSnapshot().jobs[0].transferRate'),undefined);
});

function fakeScreenLock(t) {
  const locks=[], requests=[];
  const api={request(type){
    assert.equal(type,'screen');
    let resolve,reject;
    const result=new Promise((yes,no)=>{resolve=yes;reject=no;});
    requests.push({resolve,reject});
    return result;
  }};
  const grant=(request=requests.at(-1))=>{
    const listeners=[];
    const lock={released:false,releases:0,
      addEventListener(type,fn){assert.equal(type,'release');listeners.push(fn);},
      async release(){if(this.released)return;this.released=true;this.releases++;
        for(const fn of listeners)fn();}
    };
    locks.push(lock);request.resolve(lock);return lock;
  };
  t.run('document.visibilityState="visible"');
  t.run('navigator').wakeLock=api;
  return {requests,locks,grant};
}

// A controller visibility change can leave the original transport usable,
// or coincide with an RTC interruption. Neither is a physical OS lock test.
for (const interrupted of [false, true]) {
test('R09 controller: six files across hidden/visible with '+(interrupted?'RTC recovery':'a healthy channel'), async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  t.a.pc.getStats=async()=>goodPathStats();
  t.b.pc.getStats=async()=>goodPathStats();
  t.b.readyAt=Date.now();t.b.localReadySent=true;
  const wake=fakeScreenLock(t.receiver);
  const prefix=256*1024;
  const originals=[prefix+37,16385,127,15,1,0].map((n,i)=>new Blob([new Uint8Array(n).fill(i+1)]));
  const files=originals.map((file,i)=>({id:'item'+i,name:'hidden-'+i+'.bin',size:file.size}));
  let releaseRead;
  const first=originals[0];
  const gated={size:first.size,arrayBuffer:()=>first.arrayBuffer(),slice(start,end){
    const part=first.slice(start,end);
    if(start===prefix && !releaseRead)
      return {arrayBuffer:()=>new Promise(resolve=>{releaseRead=()=>resolve(part.arrayBuffer());})};
    return part;
  }};
  t.sender.state.outbound.set('hidden',new Map(files.map((f,i)=>[f.id,i?originals[i]:gated])));
  t.sender.state.ownOffers.push({offerId:'hidden',files});
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  await flushUntil(()=>t.receiver.state.offers.has('sender:hidden'));
  t.receiver.run('state.offers.get("sender:hidden").files.forEach(f=>acceptFile(state.offers.get("sender:hidden"),f))');
  await flushUntil(()=>releaseRead && t.receiver.state.active?.received===prefix);
  const active=t.receiver.state.active;
  const lock=wake.grant();
  await flushUntil(()=>t.receiver.run('receiveWakeSnapshot().active'));
  t.receiver.run('document.visibilityState="hidden";document.handlers.visibilitychange()');
  assert.equal(lock.released,true);
  if(interrupted){
    t.b.pc.connectionState='disconnected';t.b.pc.onconnectionstatechange();
    assert.ok(t.receiver.state.jobs.every(j=>j.recovering));
  }
  t.receiver.run('document.visibilityState="visible";document.handlers.visibilitychange()');
  if(interrupted){
    assert.equal(wake.requests.length,1,'no wake lock until revalidated');
    t.b.pc.connectionState='connected';t.b.pc.onconnectionstatechange();
    await flushUntil(()=>t.b.receiveDrain?.nonce && t.a.sending.get('item0')?.cancelled);
  }else{
    assert.equal(t.receiver.state.active,active);
    assert.equal(wake.requests.length,2);
  }
  assert.equal(active.received,prefix);
  releaseRead();
  await flushUntil(()=>t.receiver.savedBlobs.length===6 && !t.receiver.state.active,6000);
  assert.equal(t.receiver.state.jobs[0],active);
  assert.equal(t.receiver.state.queue.length,0);
  const requests=t.receiverMessages.filter(m=>typeof m==='string').map(JSON.parse)
    .filter(m=>m.kind==='request-file').map(m=>[m.fileId,m.offset??0]);
  const expected=files.map(f=>[f.id,0]);
  if(interrupted)expected.splice(1,0,['item0',prefix]);
  assert.deepEqual(requests,expected);
  for(let i=0;i<6;i++)assert.equal(await realSha256Hex(t.receiver.savedBlobs[i]),await realSha256Hex(originals[i]));
  const result=t.receiver.run('diagnosticsSnapshot().receive');
  assert.equal(result.omittedJobs,0);
  assert.equal(result.recent.length,6);
  assert.ok(result.recent.every(j=>j.phase==='verified' && j.saveReady));
  assert.deepEqual(Array.from(result.recent,j=>j.resumedBytes),[interrupted?prefix:0,0,0,0,0,0]);
  assert.equal(wake.requests.length,2);
  const late=wake.grant();
  await flushUntil(()=>late.released);
  assert.equal(t.receiver.run('receiveWakeSnapshot().active'),false);
});
}

test('active receive holds screen lock, finishes and releases without affecting file integrity',async()=>{
  const t=await linkedFilePeers();
  const wake=fakeScreenLock(t.receiver);
  let releaseRead;
  const blob=new Blob(['hello']);
  const source={size:blob.size,slice(){return {arrayBuffer:()=>new Promise(resolve=>{releaseRead=resolve;})};},
    arrayBuffer:()=>blob.arrayBuffer()};
  t.receiver.run('renderRoomFiles()');
  assert.equal(wake.requests.length,0,'no lock while paired without a receive');
  offerBatchedSource(t,source);
  await flushUntil(()=>wake.requests.length===1&&Boolean(releaseRead));
  assert.equal(t.receiver.run('receiveWakeSnapshot().requested'),true);
  assert.equal(t.receiver.run('receiveWakeSnapshot().active'),false,'request is still pending');
  const lock=wake.grant();
  await flushUntil(()=>t.receiver.run('receiveWakeSnapshot().active'));
  t.receiver.run('homeEnglish=true;renderRoomFiles()');
  assert.equal(wake.requests.length,1);
  releaseRead(await blob.arrayBuffer());
  await flushUntil(()=>t.receiver.state.jobs[0].url&&lock.released);
  assert.equal(lock.releases,1);
  assert.equal(await t.receiver.savedBlobs[0].text(),'hello');
  assert.equal(t.receiver.run('diagnosticsSnapshot().receiveWakeLock.active'),false);
});
test('screen lock releases on hidden and pagehide and reacquires once on visible pageshow',async()=>{
  const t=harness(),wake=fakeScreenLock(t);
  t.run("state.code='5832';state.active={size:5,received:0,status:'传输中'};syncReceiveWakeLock()");
  const first=wake.grant();
  await flushUntil(()=>t.run('receiveWakeSnapshot().active'));
  t.run('document.visibilityState="hidden";document.handlers.visibilitychange()');
  assert.equal(first.released,true);
  t.run('document.visibilityState="visible";document.handlers.visibilitychange()');
  assert.equal(wake.requests.length,2);
  const second=wake.grant();
  await flushUntil(()=>t.run('receiveWakeSnapshot().active'));
  t.run('window.handlers.pagehide()');
  assert.equal(second.released,true);
  t.run('window.handlers.pageshow({persisted:false})');
  assert.equal(wake.requests.length,3);
  const third=wake.grant();
  await flushUntil(()=>t.run('receiveWakeSnapshot().active'));
  t.run('state.active.cancelled=true;syncReceiveWakeLock()');
  assert.equal(third.released,true);
  assert.equal(t.run('receiveWakeSnapshot().requested'),false);
  assert.equal(t.run('receiveWakeSnapshot().active'),false);
});
test('late screen-lock grant after leave is released; a new receive can acquire its own',async()=>{
  const t=harness(),wake=fakeScreenLock(t);
  t.run("state.code='5832';state.active={size:5,received:0,status:'传输中'};syncReceiveWakeLock()");
  t.run("leaveRoomLocally();state.code='5832';state.leaving=false;state.active={size:5,received:0,status:'传输中'};syncReceiveWakeLock()");
  assert.equal(wake.requests.length,1);
  const late=wake.grant(wake.requests[0]);
  await flushUntil(()=>late.released&&wake.requests.length===2);
  assert.equal(t.run('receiveWakeSnapshot().active'),false);
  const current=wake.grant();
  await flushUntil(()=>t.run('receiveWakeSnapshot().active'));
  t.run('state.active=null;syncReceiveWakeLock()');
  assert.equal(current.released,true);
});
test('unsupported, denied and OS-released wake locks do not block transfers or repeatedly request permission',async()=>{
  const t=harness();
  t.run("document.visibilityState='visible';state.code='5832';state.active={size:5,received:0,status:'传输中'};syncReceiveWakeLock()");
  assert.equal(t.run('receiveWakeSnapshot().supported'),false);
  assert.equal(t.run('receiveWakeSnapshot().active'),false);
  const wake=fakeScreenLock(t);
  t.run('syncReceiveWakeLock()');
  wake.requests[0].reject(Error('NotAllowedError'));
  await flushUntil(()=>!t.run('receiveWakePending'));
  assert.equal(t.run('receiveWakeSnapshot().requested'),true);
  assert.equal(t.run('receiveWakeSnapshot().supported'),true);
  assert.equal(t.run('receiveWakeSnapshot().active'),false);
  t.run('syncReceiveWakeLock();syncReceiveWakeLock()');
  assert.equal(wake.requests.length,1);
  t.run('document.visibilityState="hidden";document.handlers.visibilitychange();document.visibilityState="visible";document.handlers.visibilitychange()');
  const lock=wake.grant();
  await flushUntil(()=>t.run('receiveWakeSnapshot().active'));
  await lock.release();
  t.run('syncReceiveWakeLock()');
  assert.equal(wake.requests.length,2,'do not fight OS power policy');
  assert.equal(t.run('receiveWakeSnapshot().active'),false);
});

test('ordinary binary progress coalesces burst renders and terminal state cancels trailing render', async()=>{
  const t=await linkedFilePeers({captureBinary:false,compactDom:true});
  t.receiver.run("window.rateClock=0;performance={now:()=>window.rateClock};window.renderCount=0;window.originalRender=renderRoomFiles;renderRoomFiles=()=>{window.renderCount++;window.originalRender();}");
  const payload=new Blob([new Uint8Array(16*16384).fill(52)]);
  t.sender.state.outbound.set('offer-progress',new Map([['f',payload]]));
  t.receiver.state.offers.set('sender:offer-progress',{peerId:'sender',offerId:'offer-progress',files:[{id:'f',name:'progress.bin',size:payload.size,status:'pending'}]});
  t.receiver.run("acceptFile(state.offers.get('sender:offer-progress'),state.offers.get('sender:offer-progress').files[0])");
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存');
  assert.equal(t.receiver.state.jobs[0].received,payload.size);
  assert.ok(t.receiver.run('window.renderCount')<12,'16 frames in one UI interval must not rebuild 16 file lists');
  assert.equal(t.receiver.run('RECEIVE_PROGRESS_RENDER_MS'),250);
  assert.equal(t.receiver.run('receiveProgressRenderTimer'),null);
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(payload));
});

test('ordinary sender wakes on low buffer event and cleans up its polling fallback', async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  t.a.pc.getStats=async()=>goodPathStats();
  const channel=t.a.channel;
  const listeners=new Set();
  channel.addEventListener=(type,fn)=>{if(type==='bufferedamountlow')listeners.add(fn);};
  channel.removeEventListener=(type,fn)=>{if(type==='bufferedamountlow')listeners.delete(fn);};
  channel.bufferedAmount=512*1024;
  const original=offerLargeFile(t);
  await flushUntil(()=>listeners.size===1);
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,0);
  assert.equal(channel.bufferedAmountLowThreshold,384*1024);
  assert.ok([...t.sender.transportTimers.values()].some(timer=>timer.ms===45));
  channel.bufferedAmount=0;
  for(const wake of [...listeners])wake();
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存');
  assert.equal(listeners.size,0);
  assert.ok(![...t.sender.transportTimers.values()].some(timer=>timer.ms===45));
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
});

test('ordinary sender has timer fallback if low buffer event is not delivered', async()=>{
  const t=await linkedFilePeers();
  t.a.channel.bufferedAmount=512*1024;
  const original=offerLargeFile(t);
  await flushUntil(()=>[...t.sender.transportTimers.values()].some(timer=>timer.ms===45));
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,0);
  t.a.channel.bufferedAmount=0;
  const [id,timer]=[...t.sender.transportTimers.entries()].find(([,timer])=>timer.ms===45);
  t.sender.timers.delete(id);timer.cb();
  await flushUntil(()=>t.receiver.state.jobs[0].status==='校验通过，点击保存');
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
});

test('ordinary sender bounds a permanently full buffer, releases its wait and permits retry', async()=>{
  const t=await linkedFilePeers();
  const channel=t.a.channel;
  const listeners=new Set();
  channel.addEventListener=(type,fn)=>{if(type==='bufferedamountlow')listeners.add(fn);};
  channel.removeEventListener=(type,fn)=>{if(type==='bufferedamountlow')listeners.delete(fn);};
  t.sender.run("window.bufferClock=0;performance={now:()=>window.bufferClock};");
  channel.bufferedAmount=512*1024;
  const original=offerLargeFile(t);
  await flushUntil(()=>listeners.size===1);
  assert.equal(t.a.sending.size,1);
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,0);
  const wakeAt=clock=>{
    t.sender.run('window.bufferClock='+clock);
    const [id,timer]=[...t.sender.transportTimers.entries()].find(([,timer])=>timer.ms===45);
    t.sender.timers.delete(id);timer.cb();
  };
  wakeAt(t.sender.run('TRANSFER_IDLE_MS')-1);
  await flushUntil(()=>listeners.size===1);
  assert.equal(t.a.sending.size,1,'do not time out before the existing stall limit');
  wakeAt(t.sender.run('TRANSFER_IDLE_MS'));
  await flushUntil(()=>t.receiver.state.jobs[0]?.status==='失败：传输停滞超时');
  assert.equal(t.a.sending.size,0);
  assert.equal(listeners.size,0);
  assert.ok(![...t.sender.transportTimers.values()].some(timer=>timer.ms===45));
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,0);
  assert.equal(t.receiver.state.jobs[0].url,null);
  channel.bufferedAmount=0;
  t.receiver.run('retryJob(state.jobs[0])');
  await flushUntil(()=>t.receiver.state.jobs[0]?.status==='校验通过，点击保存');
  assert.equal(await realSha256Hex(t.receiver.savedBlobs[0]),await realSha256Hex(original));
  assert.equal(t.a.sending.size,0);
});

test('stream progress measures completed writes, never buffered frames',async()=>{
  const s=await actualStreamPeers({holdWrite:true});
  const h=s.t.receiver;
  h.run('window.rateClock=0;performance={now:()=>window.rateClock}');
  let releaseSecond;
  const second=new Promise(resolve=>{releaseSecond=resolve;});
  const realWrite=s.writable.write;
  let count=0;
  s.writable.write=async bytes=>{count++;if(count===2)await second;return realWrite(bytes);};
  assert.equal(s.start(),true);
  await flushUntil(()=>h.state.active.streamSession.receiver.stats.pendingBytes===SW);
  assert.equal(h.state.active.received,0);
  assert.equal(h.run('receiveRateSnapshot(state.active).bytesPerSecond'),0);
  h.run('window.rateClock=500');
  s.release();
  await flushUntil(()=>h.state.active.received===SC);
  assert.equal(h.run('receiveRateSnapshot(state.active).bytesPerSecond'),32768);
  assert.match(h.run('receiveRateText(state.active)'),/^写入 32\.0 KB\/s/);
  h.run('cancelJob(state.active)');
  releaseSecond();
  await flushUntil(()=>{pumpStreamWait(s.t);return !h.state.active;});
  assert.equal(h.run('receiveRateTimer'),null);
  assert.equal(s.closes,0);
});

test('mirror uses owner speed, expires stale samples and owner takeover ignores old sample',()=>{
  const t=harness();
  t.run("window.rateClock=0;performance={now:()=>window.rateClock};state.active={size:1048576,received:524288,status:'传输中',transferRate:{bytesPerSecond:262144,stalled:false}};mirroredRoom={lastUpdate:Date.now(),stale:false}");
  assert.equal(t.run('receiveRateText(state.active)'),'256.0 KB/s · 剩余约 2 秒');
  t.run('mirroredRoom.lastUpdate-=3500');
  assert.equal(t.run('receiveRateText(state.active)'),'等待进度同步');
  t.run('mirroredRoom=null');
  assert.equal(t.run('receiveRateText(state.active)'),'正在估算速度…');
});


test('clear terminal receive records without deleting saved disk data or active/recovering jobs',()=>{
  const t=harness({compactDom:true});
  t.run("state.code='5832';ownerRoomChannel={code:state.code,channel:{postMessage(m){window.messages.push(m)}}};window.messages=[]");
  const make=(id,status,more={})=>({peerId:'p',offerId:'o',fileId:id,name:id+'.bin',size:5,received:5,url:null,chunks:[],status,...more});
  const saved=make('saved','校验通过，已保存到设备',{streamMode:true,streamSaved:true});
  const failed=make('failed','失败：文件校验失败');
  const cancelled=make('cancelled','已取消');
  const offline=make('offline','发送设备已离线');
  const active=make('active','传输中');
  const queued=make('queued','排队中');
  const recovering=make('recovering','失败：旧状态',{recovering:true});
  const writing=make('writing','失败：等待清理',{streamMode:true,streamSession:{receiver:{stats:{written:0,peakPending:0}}}});
  const cached=make('cached','校验通过，点击保存',{url:'blob:keep',blob:new Blob(['hello'])});
  const withdrawn=make('withdrawn','已撤回');
  const jobs=[saved,failed,cancelled,offline,active,queued,recovering,writing,cached,withdrawn];
  t.state.jobs.push(...jobs);t.state.active=active;t.state.queue.push(queued);
  const offer={peerId:'p',offerId:'o',files:[saved,failed,cancelled,active,queued,cached].map(j=>({
    id:j.fileId,name:j.name,size:j.size,status:j===saved||j===cached?'complete':j===failed||j===cancelled?'failed':'queued'}))};
  t.state.offers.set('p:o',offer);
  for(const job of [active,queued,recovering,writing,cached]) {
    t.state.testJob=job;t.run('clearReceiveRecord(state.testJob)');
    assert.ok(t.state.jobs.includes(job),job.fileId);
  }
  for(const job of [saved,failed,cancelled,offline,withdrawn]) {
    t.state.testJob=job;t.run('clearReceiveRecord(state.testJob)');
    assert.equal(t.state.jobs.includes(job),false,job.fileId);
  }
  assert.deepEqual(offer.files.slice(0,3).map(f=>f.status),['pending','pending','pending']);
  assert.equal(t.state.active,active);
  assert.equal(t.state.queue[0],queued);
  assert.equal(cached.url,'blob:keep');
  assert.deepEqual(t.revokedUrls,[]);
  assert.equal(t.elements.get('request-count').textContent,'8 个文件');
  assert.equal(t.run("window.messages.filter(m=>m.type==='handoff'&&m.releasedJobKey).length"),5);
  assert.equal(t.run("window.messages.filter(m=>m.type==='snapshot').at(-1).view.jobs.length"),5);
});
test('mirror terminal clear delegates and removes history before immediate takeover',()=>{
  const t=harness();
  t.run(`window.messages=[]; mirroredRoom={
    code:'5832',session:{id:'member',token:'token'},sources:new Map(),savedBlobs:new Map(),savedUrls:new Map(),
    channel:{postMessage(m){window.messages.push(m)},close(){}}
  }; applyMirroredView({
    code:'5832',name:'Amber Fox',connected:true,roomEntry:'joined',
    peers:[],ownOffers:[],offers:[],jobs:[{peerId:'p',offerId:'o',fileId:'f',name:'done.bin',size:5,received:5,
      status:'校验通过，已保存到设备',streamMode:true,streamSaved:true,url:null}],
    diagnostics:{},feedback:'',feedbackError:false
  })`);
  t.run('clearReceiveRecord(state.jobs[0])');
  assert.equal(t.run('window.messages[0].action.kind'),'clear-receive-record');
  assert.equal(t.state.jobs.length,1);
  t.run(`updateMirrorResources(mirroredRoom,{session:{id:'member',token:'token'},sources:[],
    saved:[],releasedJobKey:'p:o:f'})`);
  assert.equal(t.state.jobs.length,0);
  assert.equal(t.run('mirroredRoom.view.jobs.length'),0);
  t.run('promoteMirroredRoom(mirroredRoom)');
  assert.equal(t.state.jobs.length,0);
  assert.equal(t.elements.get('request-count').textContent,'0 个文件');
});
test('presence counts distinguish signalling recovery from ready peer flags',()=>{
  const t=harness();
  t.run("showRoom(true);state.ws={readyState:1};state.generation='gen';state.peers.set('p',{id:'p',name:'P',ready:true,attemptHistory:[],pc:new RTCPeerConnection(),startedAt:Date.now()});state.peers.set('q',{id:'q',name:'Q',ready:false,reason:'正在建立连接',attemptHistory:[],pc:new RTCPeerConnection(),startedAt:Date.now()});renderPeers()");
  assert.equal(t.elements.get('device-count').textContent,'2 台');
  assert.equal(t.elements.get('connection-status').textContent,'部分设备可直传');
  t.run("state.peers.get('q').ready=true;renderPeers()");
  assert.equal(t.elements.get('device-count').textContent,'2 台');
  t.run('state.ws.readyState=3;renderPeers()');
  assert.equal(t.elements.get('device-count').textContent,'—');
  assert.equal(t.elements.get('connection-status').textContent,'正在恢复连接');
});


test('ordinary and QA diagnostics use fixed statuses instead of arbitrary error text',async()=>{
  const t=harness({qa:true});
  t.run('connect({type:"enter",code:"5832",name:"Amber Fox"})');
  await join(t,t.FakeWebSocket.sockets[0]);
  await t.run('createPeer("phone","Phone",true,"gen-phone")');
  const secret='private-file.bin token=private-token ipv6=fd12:3456::9 candidate=private.local';
  t.state.peers.get('phone').reason='路径检查失败：'+secret;
  t.state.jobs.push({peerId:'phone',offerId:'o',fileId:'f',name:'private-file.bin',size:1,
    received:0,status:'失败：'+secret,qaTriggerAt:10});
  t.run('recordSignalError('+JSON.stringify(secret)+')');
  const summary=t.run('diagnosticsSnapshot()');
  assert.equal(summary.lastSignalError,'信令处理失败');
  assert.equal(summary.peers[0].reason,'直连检查未通过');
  assert.equal(summary.qa.receiveWindows[0].status,'failed');
  assert.equal(summary.qa.receiveWindows[0].failure,'other-failure');
  for(const value of ['private-file.bin','private-token','fd12:3456::9','private.local']) {
    assert.ok(!JSON.stringify(await t.run('buildDiagnosticsReport()')).includes(value),value);
  }
});
test('receiver diagnostics allowlist exact path failures and omit arbitrary sender text',()=>{
  const t=harness();
  t.run(`state.jobs=[
    {size:1,received:0,status:'失败：文件启动前路径检查失败（stats-error）'},
    {size:1,received:0,status:'失败：传输途中路径检查失败（private-token）'},
    {size:1,received:0,status:'失败：传输途中路径检查失败（non-host） private-file.bin 192.168.1.2'}
  ]`);
  const report=t.run('diagnosticsSnapshot()');
  const recent=report.receive.recent;
  assert.equal(recent[0].pathFailure.checkpoint,'before-start');
  assert.equal(recent[0].pathFailure.code,'stats-error');
  assert.equal(recent[1].pathFailure.checkpoint,'mid-transfer');
  assert.equal(recent[1].pathFailure.code,'unknown');
  assert.equal(recent[2].pathFailure.checkpoint,'unknown');
  assert.equal(recent[2].pathFailure.code,'unknown');
  for(const secret of ['private-token','private-file.bin','192.168.1.2'])
    assert.ok(!JSON.stringify(report).includes(secret),secret);
});
test('normal mirror omits owner QA timing diagnostics',()=>{
  const t=harness();
  t.run("mirroredRoom={view:{diagnostics:{signal:'connected',qa:{enabled:true,receiveWindows:[{sizeBytes:7}]},peerCount:0}},lastUpdate:Date.now(),stale:false}");
  const report=t.run('diagnosticsSnapshot()');
  assert.equal(report.qa,undefined);
  assert.equal(t.run('mirroredRoom.view.diagnostics.qa.enabled'),true);
});
test('full debug export requires explicit confirmation without affecting normal copy',async()=>{
  const t=harness({debug:true});
  t.run("window.confirmations=0;window.copied=null;confirm=()=>{window.confirmations++;return false};navigator.clipboard={writeText:async text=>{window.copied=text}}");
  await t.elements.get('copy-diagnostics').handlers.click[0]();
  assert.equal(t.run('window.confirmations'),1);
  assert.equal(t.run('window.copied'),null);
  t.run('confirm=()=>true');
  await t.elements.get('copy-diagnostics').handlers.click[0]();
  assert.equal(JSON.parse(t.run('window.copied')).fullDebug,true);
});


test('failed selected host pair pauses ordinary file bytes and rejects persistent failure',async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true});
  let checks=0;
  t.a.pc.getStats=async()=>{
    const stats=goodPathStats();
    if(++checks>=3)stats.get('pair').state='failed';
    return stats;
  };
  offerLargeFile(t);
  await flushUntil(()=>[...t.sender.transportTimers.values()].some(x=>x.ms===250));
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
  routeTimer(t);
  await flushUntil(()=>[...t.sender.transportTimers.values()].some(x=>x.ms===250));
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
  routeTimer(t);
  await flushUntil(()=>t.receiver.state.jobs[0].status.includes('传输途中路径检查失败'));
  assert.match(t.receiver.state.jobs[0].status,/pair-unavailable/);
  assert.equal(t.senderMessages.filter(x=>x instanceof ArrayBuffer).length,16);
  assert.equal(t.receiver.savedBlobs.length,0);
  assert.equal(t.sender.run('diagnosticsSnapshot().peers[0].transfer.pathRechecksFailed'),1);
});


test('English presentation keeps canonical feedback and transfer status unchanged', () => {
  const t = harness();
  t.run("homeEnglish = true; feedback('已配对，等待设备 P2P 直连')");
  assert.equal(t.elements.get('feedback').textContent, 'Paired. Waiting for direct connections.');
  assert.equal(t.run('roomViewSnapshot().feedback'), '已配对，等待设备 P2P 直连');
  t.run("showToast('设备名称已修改')");
  assert.equal(t.elements.get('toast-message').textContent, 'Device name updated');
  assert.equal(t.run("uiText('传输中')"), 'Receiving');
  assert.equal(t.run("uiText('失败：文件大小不匹配')"), 'Failed: File size mismatch');
  assert.equal(t.run("uiText('蓝色设备 分享了 2 个文件')"), '蓝色设备 shared 2 file(s).');
  assert.equal(t.run("uiText('邀请链接：https://test.example/#room=0007')"), 'Invite link: https://test.example/#room=0007');
  t.run("homeEnglish = false");
  assert.equal(t.run("uiText('传输中')"), '传输中');
});


test('invalid names and file selection use localized temporary toasts', () => {
  const t = harness();
  const label = t.elements.get('home-device-label');
  t.elements.get('edit-home-device-name').onclick();
  label.textContent = '';
  label.emit('keydown', {key:'Enter', preventDefault() {}});
  assert.equal(label.textContent, 'Amber Fox');
  assert.equal(t.run("document.getElementById('feedback').textContent"), '');
  assert.equal(t.elements.get('toast-message').textContent, '设备名称需要为 1–40 个字符');
  assert.equal(t.elements.get('toast').dataset.tone, 'error');
  assert.equal(t.run("uiText('Device names must contain 1–40 characters.')"), '设备名称需要为 1–40 个字符');
  t.run("homeEnglish = true; saveDeviceName('')");
  assert.equal(t.elements.get('toast-message').textContent, 'Device names must contain 1–40 characters.');
  assert.equal(t.run("lastToastText"), '设备名称需要为 1–40 个字符');
  t.run("homeEnglish = false; state.code = 'ROOM42'; shareFiles(Array.from({length:21},()=>({size:1,name:'test.txt'})))");
  assert.equal(t.elements.get('toast-message').textContent, '一次请选择 1–20 个文件');
  assert.equal(t.state.ownOffers.length, 0);
  assert.equal(t.elements.get('feedback').textContent, '');
  assert.equal(t.run("uiText('Failed: File size mismatch')"), '失败：文件大小不匹配');
  assert.equal(t.run("uiText('失败：Unexpected browser error')"), '失败：传输未完成，请重试');
  const timer = t.run('toastTimer');
  t.timers.get(timer).cb();
  t.timers.delete(timer);
  assert.equal(t.elements.get('toast').hidden, true);
  assert.equal(t.elements.get('toast-message').textContent, '');
  assert.equal(t.run('lastToastText'), '');
});

async function freshStreamPeers(s, {legacy=false, wrongCatalog=false, ignorePayload=false, intercept=()=>false}={}) {
  const t=s.t;
  const a=await t.sender.run('createPeer("receiver","Phone",true,"receiver-generation",1,true)');
  const b=await t.receiver.run('createPeer("sender","Desktop",false,"sender-generation",1,true)');
  b.pc.ondatachannel({channel:{label:'room-files',ordered:true,readyState:'open',bufferedAmount:0,send(){}}});
  for(const peer of [a,b]) {
    peer.channel.ordered=true;peer.channel.readyState='open';
    peer.ready=peer.verified=peer.remoteReady=true;
    peer.pc.connectionState=peer.pc.iceConnectionState='connected';
  }
  const payload=[],requests=[];
  a.channel.send=data=>{
    if(data instanceof ArrayBuffer) {
      payload.push(data.byteLength-SH);
      if(ignorePayload)return;
    } else {
      let msg=JSON.parse(data);
      if(legacy && msg.kind==='stream-capability') {delete msg.resumeVersion;data=JSON.stringify(msg);}
      if(intercept(msg))return;
    }
    setImmediate(()=>b.channel.onmessage({data}));
  };
  b.channel.send=data=>{
    const msg=JSON.parse(data);
    if(msg.kind==='stream-request')requests.push(msg);
    setImmediate(()=>a.channel.onmessage({data}));
  };
  t.sender.state.ownOffers=[{offerId:'stream-offer',files:s.offer.files.map(f=>({id:f.id,
    name:wrongCatalog?'other.bin':f.name,size:f.size}))}];
  t.sender.run('syncSharedOffers(state.peers.get("receiver"))');
  return {a,b,payload,requests};
}

for (const fault of ['none','source-changed','legacy','wrong-catalog','wrong-start','cancel','timeout']) {
  test('stream same-page recovery: '+fault,async()=>{
    const s=await actualStreamPeers({holdWrite:true});
    assert.equal(s.start(),true);
    const h=s.t.receiver,job=h.state.active,session=job.streamSession;
    await flushUntil(()=>session.receiver.stats.pendingBytes===SW);
    const oldChannel=s.t.b.channel;
    h.FakeWebSocket.sockets[0].close();
    assert.equal(h.state.active,job);
    assert.equal(job.recovering,true);
    assert.equal(session.receiver.phase,'pausing');
    const draining=h.run('diagnosticsSnapshot().receive.recent[0].stream');
    assert.equal(draining.recovery.stage,'draining');
    assert.equal(draining.recovery.checkpointBytes,null);
    assert.equal(draining.pendingBytes,SW);
    assert.equal(session.receiver.credit,0);
    assert.equal(job.received,0);
    assert.equal(s.closes,0);
    oldChannel.onmessage({data:new ArrayBuffer(SC)});
    s.release();
    await flushUntil(()=>session.checkpoint?.offset===SW);
    assert.equal(session.receiver.phase,'paused');
    const waiting=h.run('diagnosticsSnapshot().receive.recent[0].stream');
    assert.equal(waiting.recovery.stage,'waiting-peer');
    assert.equal(waiting.recovery.checkpointBytes,SW);
    assert.ok(waiting.recovery.remainingMs<=90000);
    assert.equal(waiting.pendingBytes,0);
    assert.equal(waiting.writtenBytes,SW);
    assert.equal(job.received,SW);
    assert.equal(s.aborts,0);
    if(fault==='source-changed')s.t.sender.state.outbound.get('stream-offer').set('stream-file',new Blob([new Uint8Array(s.source.size).fill(68)]));
    if(fault==='cancel'){
      h.run('cancelJob(state.active)');
      await flushUntil(()=>!job.streamSession);
      assert.equal(job.cancelled,true);assert.equal(s.aborts,1);assert.equal(s.closes,0);
      return;
    }
    const next=await freshStreamPeers(s,{legacy:fault==='legacy',wrongCatalog:fault==='wrong-catalog',
      intercept:msg=>{
        if(fault==='wrong-start'&&msg.kind==='stream-start'){
          setImmediate(()=>next.b.channel.onmessage({data:JSON.stringify({...msg,offset:0})}));
          return true;
        }
        return fault==='timeout'&&msg.kind==='stream-start';
      }});
    if(fault==='wrong-catalog'||fault==='timeout'){
      if(fault==='timeout')await flushUntil(()=>job.streamSession?.resumePending);
      else await flushUntil(()=>h.state.offers.has('sender:stream-offer'));
      // Actual expiry callback, no restarted wait budget.
      const timer=h.timers.get(job.timer);
      assert.ok(timer.ms<=90000);
      h.timers.delete(job.timer);timer.cb();
    }
    if(fault==='none'){
      await flushUntil(()=>job.streamSaved);
      assert.equal(h.state.jobs[0],job);assert.equal(job.resumeCount,1);assert.equal(job.resumedBytes,SW);
      assert.equal(s.closes,1);assert.equal(s.aborts,0);
      assert.equal(s.sink.digest('hex'),await realSha256Hex(s.source));
      assert.equal(next.requests.length,1);
      assert.equal(next.requests[0].offset,SW);
      assert.equal(next.requests[0].prefixSha256,await realSha256Hex(s.source.slice(0,SW)));
      assert.equal(next.payload.reduce((a,b)=>a+b,0),s.source.size-SW);
      assert.equal(job.streamMetrics.peakPendingBytes,SW);
      assert.equal(job.streamMetrics.recovery.stage,'resumed');
      assert.equal(job.streamMetrics.recovery.checkpointBytes,SW);
      assert.equal(job.streamMetrics.recovery.remainingMs,null);
    } else {
      await flushUntil(()=>!job.streamSession);
      assert.equal(s.aborts,1);assert.equal(s.closes,0);assert.equal(job.streamSaved,false);
      if(fault==='source-changed')assert.match(job.status,/不一致/);
      if(fault==='wrong-catalog'||fault==='legacy')assert.equal(next.requests.length,0);
      if(fault==='wrong-catalog')assert.equal(job.streamMetrics.recovery.stage,'waiting-catalog');
      if(fault==='legacy')assert.equal(job.streamMetrics.recovery.stage,'unsupported');
      if(fault==='source-changed'||fault==='wrong-start'||fault==='timeout')
        assert.equal(job.streamMetrics.recovery.stage,'verifying-prefix');
      if(fault==='source-changed')assert.equal(next.payload.length,0);
      if(fault==='timeout')assert.match(job.status,/恢复超时/);
    }
    assert.equal(h.savedBlobs.length,0);
  });
}

test('stream recovery repeats without extending the initial pending deadline or replacing the writer',async()=>{
  const s=await actualStreamPeers({holdWrite:true});
  assert.equal(s.start(),true);
  const h=s.t.receiver, job=h.state.active, session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW);
  h.run('dropPeer("sender")');
  s.release();
  await flushUntil(()=>session.checkpoint?.offset===SW);
  const deadline=session.recoveryUntil;
  const next=await freshStreamPeers(s,{ignorePayload:true,intercept:m=>['stream-start','stream-end'].includes(m.kind)});
  await flushUntil(()=>session.resumePending && next.requests.length===1);
  assert.equal(session.receiver.phase,'paused');
  // Raw ordinary controls on the replacement cannot finish the disk job.
  next.b.channel.onmessage({data:JSON.stringify({kind:'file-error',fileId:'stream-file',message:'unrelated'})});
  assert.equal(h.state.active,job);
  assert.equal(session.stopStatus,null);
  h.run('dropPeer("sender")');
  await flushUntil(()=>job.recovering && session.checkpoint?.offset===SW);
  assert.equal(session.recoveryUntil,deadline);
  const last=await freshStreamPeers(s);
  await flushUntil(()=>job.streamSaved);
  assert.equal(job.peerRecoveryCount,2);
  assert.equal(job.resumeCount,1);
  assert.equal(s.closes,1);assert.equal(s.aborts,0);
  assert.equal(last.requests[0].offset,SW);
  assert.equal(s.sink.digest('hex'),await realSha256Hex(s.source));
});

for (const [name,code,notice] of [
  ['QuotaExceededError','storage-quota',/空间或浏览器配额不足/],
  ['NotAllowedError','storage-permission',/写入权限不足/],
  ['NoModificationAllowedError','storage-locked',/被占用/],
  ['NotFoundError','storage-missing',/已不可用/],
  ['AbortError','storage-aborted',/浏览器中止/],
  ['UnknownError','storage-io',/无法打开流式保存文件/],
]) {
  test('opening stream destination fails safely with '+name,async()=>{
    const s=await actualStreamPeers({size:19});
    const h=s.t.receiver;
    let opens=0;
    h.state.testHandle={async createWritable(){
      opens++;
      throw Object.assign(Error('secret local path'),{name});
    }};
    h.run('window.showSaveFilePicker=async()=>state.testHandle');
    await h.run("chooseStreamFile(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[0])");
    assert.equal(opens,1);
    assert.match(h.elements.get('toast-message').textContent,notice);
    assert.equal(h.run('streamPickerPending'),false);
    assert.equal(h.state.active,null);
    assert.equal(h.state.jobs.length,0);
    assert.equal(h.savedBlobs.length,0);
    assert.equal(messagesOf(s.t.receiverMessages,'request-file').length,0);
    assert.equal(messagesOf(s.t.receiverMessages,'stream-request').length,0);
    const report=h.run('diagnosticsSnapshot()');
    assert.equal(report.qa.streamOpenFailure.stage,'open');
    assert.equal(report.qa.streamOpenFailure.code,code);
    assert.ok(!JSON.stringify(report).includes('secret local path'));
  });
}

test('cancel during native commit reports actual permission failure, not a cancelled save',async()=>{
  const s=await actualStreamPeers({size:19}), h=s.t.receiver;
  let rejectCommit, commits=0;
  s.writable.close=()=>{commits++;return new Promise((_,reject)=>{rejectCommit=reject;});};
  assert.equal(s.start(),true);
  const job=h.state.active;
  await flushUntil(()=>job.streamSession?.receiver.phase==='committing');
  h.run('cancelJob(state.active)');
  assert.equal(job.status,'正在提交文件');
  assert.equal(s.aborts,0);
  rejectCommit(Object.assign(Error('private destination'),{name:'NotAllowedError'}));
  await flushUntil(()=>!job.streamSession);
  assert.equal(job.streamSaved,false);
  assert.equal(job.cancelled,false);
  assert.match(job.status,/写入权限不足/);
  assert.equal(commits,1);
  assert.equal(s.aborts,1);
  const result=h.run('diagnosticsSnapshot().receive.recent[0]');
  assert.equal(result.failure,'storage-permission');
  assert.equal(result.stream.localFailure.stage,'commit');
  assert.equal(result.stream.cleanupState,'confirmed');
  assert.equal(result.stream.writtenBytes,19);
  assert.ok(!JSON.stringify(result).includes('private destination'));
});

test('disk failure while draining after signal loss preserves the local cause, never resumes',async()=>{
  const s=await actualStreamPeers({size:SW+SC}), h=s.t.receiver;
  let rejectWrite;
  s.writable.write=()=>new Promise((_,reject)=>{rejectWrite=reject;});
  assert.equal(s.start(),true);
  const job=h.state.active, session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW);
  h.FakeWebSocket.sockets[0].close();
  assert.equal(session.receiver.phase,'pausing');
  rejectWrite(Object.assign(Error('private destination'),{name:'QuotaExceededError'}));
  await flushUntil(()=>!job.streamSession);
  assert.equal(job.streamSaved,false);
  assert.equal(job.recovering,false);
  assert.match(job.status,/空间或浏览器配额不足/);
  assert.equal(s.aborts,1);
  const result=h.run('diagnosticsSnapshot().receive.recent[0]');
  assert.equal(result.failure,'storage-quota');
  assert.equal(result.stream.localFailure.stage,'write');
  assert.equal(result.stream.recovery.stage,'draining');
  assert.equal(result.stream.recovery.checkpointBytes,null);
  assert.equal(result.stream.recovery.remainingMs,null);
  assert.equal(result.stream.pendingBytes,0);
  assert.ok(!JSON.stringify(result).includes('private destination'));
});

test('after a failed destination open, explicit picker retry clears the old issue and saves once',async()=>{
  const s=await actualStreamPeers({size:19}), h=s.t.receiver;
  let opens=0;
  h.state.testHandle={async createWritable(){
    if(++opens===1)throw Object.assign(Error('private path'),{name:'NotAllowedError'});
    return s.writable;
  }};
  h.run('window.showSaveFilePicker=async()=>state.testHandle');
  const choose=()=>h.run("chooseStreamFile(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[0])");
  await choose();
  assert.equal(h.run('diagnosticsSnapshot().qa.streamOpenFailure.code'),'storage-permission');
  assert.equal(h.state.jobs.length,0);
  await choose();
  await flushUntil(()=>h.state.jobs[0]?.streamSaved===true);
  assert.equal(opens,2);
  assert.equal(s.closes,1);
  assert.equal(h.run('diagnosticsSnapshot().qa.streamOpenFailure'),null);
  assert.equal(messagesOf(s.t.receiverMessages,'stream-request').length,1);
  assert.equal(messagesOf(s.t.receiverMessages,'request-file').length,0);
});

test('stream disk failure sends cancel before slow native cleanup settles and blocks the next writer',async()=>{
  const s=await actualStreamPeers({size:SW+SC}), h=s.t.receiver;
  let rejectWrite, releaseAbort, aborts=0;
  s.writable.write=()=>new Promise((_,reject)=>{rejectWrite=reject;});
  s.writable.abort=()=>{aborts++;return new Promise(resolve=>{releaseAbort=resolve;});};
  assert.equal(s.start(),true);
  const job=h.state.active, session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW);
  rejectWrite(Object.assign(Error('private path'),{name:'QuotaExceededError'}));
  await flushUntil(()=>aborts===1&&messagesOf(s.t.receiverMessages,'stream-cancel').length===1);
  assert.equal(session.receiver.phase,'aborting');
  assert.equal(h.run('diagnosticsSnapshot().receive.recent[0].stream.cleanupState'),'pending');
  assert.equal(h.run('Boolean(streamWriterSession)'),true);
  assert.equal(h.run("streamTarget(state.offers.get('sender:stream-offer'),state.offers.get('sender:stream-offer').files[1])"),null);
  await flushUntil(()=>{pumpStreamWait(s.t);return session.terminal;});
  assert.equal(job.streamSaved,false);
  assert.equal(h.state.active,job);
  releaseAbort();
  await flushUntil(()=>job.streamSession===null);
  assert.equal(job.status,'失败：存储空间或浏览器配额不足，请检查可用空间或更换保存位置。');
  assert.equal(h.run('diagnosticsSnapshot().receive.recent[0].stream.cleanupState'),'confirmed');
  assert.equal(h.run('Boolean(streamWriterSession)'),false);
  assert.equal(s.closes,0);
});

test('large ordinary resume hashes each byte once and verifies a fresh source prefix',async()=>{
  const t=await linkedFilePeers({realRoutePolicy:true,captureBinary:false});
  t.a.pc.getStats=async()=>goodPathStats();
  const offset=9*1024*1024, size=offset+19;
  let hashed=0, reads=0, maxRead=0;
  t.sender.state.testFactory=()=>{
    const h=createIncrementalSha256(), update=h.update.bind(h);
    h.update=bytes=>{hashed+=bytes.byteLength;return update(bytes);};
    return h;
  };
  t.sender.run('createIncrementalSha256=state.testFactory');
  const bytes=new Uint8Array(size).fill(91), source=new Blob([bytes]);
  t.sender.state.outbound.set('offer-hash',new Map([['file',{
    size,slice(start,end){reads+=end-start;maxRead=Math.max(maxRead,end-start);return source.slice(start,end);}
  }]]));
  const digest=createHash('sha256').update(bytes.subarray(0,offset)).digest('hex');
  await t.sender.run('startSendingFile(state.peers.get("receiver"),'+JSON.stringify({
    kind:'request-file',offerId:'offer-hash',fileId:'file',resumeVersion:1,resumeAttempt:'resume-test',
    offset,prefixSha256:digest
  })+')');
  assert.equal(hashed,size,'no duplicate hashing of the prefix');
  assert.equal(reads,size);assert.ok(maxRead<=256*1024);
  assert.equal(messagesOf(t.senderMessages,'file-end')[0].sha256,createHash('sha256').update(bytes).digest('hex'));
});

for (const mode of ['opted-in','legacy','changed-prefix']) test('large stream resume scans current source once: '+mode,async()=>{
  const t=await linkedFilePeers({senderQa:true,captureBinary:false,compactDom:true});
  t.a.channel.ordered=true;
  const offset=64*1024*1024,size=offset+19,batch=256*1024;
  const block=Buffer.alloc(batch,91), expected=createHash('sha256');
  for(let i=0;i<offset;i+=batch)expected.update(block);
  const prefix=expected.copy().digest('hex'), full=expected.update(block.subarray(0,19)).digest('hex');
  let read=0, reads=0;
  t.sender.state.outbound.set('stream-offer',new Map([['stream-file',{
    size,slice(start,end){
      assert.equal(start,read);assert.ok(end-start<=batch);
      reads++;read=end;
      return new Blob([block.subarray(0,end-start)]);
    },arrayBuffer(){throw Error('whole source read forbidden');}
  }]]));
  const controls=[],payload=[];
  t.a.channel.send=data=>typeof data==='string'?controls.push(JSON.parse(data)):payload.push(decodeStreamFrame(data,1).byteLength);
  t.sender.run('window.scanClock=0; performance={now:()=>window.scanClock+=1000}');
  await t.sender.run('startSendingFile(state.peers.get("receiver"),'+JSON.stringify({
    kind:'stream-request',...streamScope(),resumeVersion:1,offset,
    prefixSha256:mode==='changed-prefix'?'0'.repeat(64):prefix,
    ...(mode==='legacy'?{}:{prefixProgress:1})
  })+')');
  const reports=controls.filter(m=>m.kind==='stream-prefix-progress');
  assert.deepEqual(reports.map(m=>m.scannedBytes),mode==='legacy'?[]:[16,32,48].map(n=>n*1024*1024));
  assert.ok(reports.every(m=>m.version===1&&m.attempt===1&&m.offerId==='stream-offer'));
  if(mode==='changed-prefix'){
    assert.equal(controls.some(m=>m.kind==='stream-start'||m.kind==='stream-end'),false);
    assert.match(controls.find(m=>m.kind==='stream-error').message,/不一致/);
    assert.equal(read,offset);assert.equal(reads,offset/batch);assert.deepEqual(payload,[]);
    return;
  }
  if(reports.length)assert.ok(controls.indexOf(reports.at(-1))<controls.findIndex(m=>m.kind==='stream-start'));
  assert.equal(controls.find(m=>m.kind==='stream-end').sha256,full);
  assert.equal(read,size);assert.equal(reads,offset/batch+1);assert.deepEqual(payload,[19]);
});

for(const fault of ['hard-cap','no-reports','reconnect','late','small-prefix']){
  test('stream prefix progress budget: '+fault,async()=>{
    const s=await actualStreamPeers({holdWrite:true});
    const h=s.t.receiver;
    h.run('window.clock=0; Date=class extends Date{static now(){return 1700000000000+window.clock;}}; performance={now:()=>window.clock}');
    assert.equal(s.start(),true);
    const job=h.state.active, session=job.streamSession;
    await flushUntil(()=>session.receiver.stats.pendingBytes===SW);
    h.run('dropPeer("sender")'); s.release();
    await flushUntil(()=>session.checkpoint?.offset===SW);
    const base=session.recoveryUntil;
    // Only the deadline policy is under test here. Isolate large offsets
    // without allocating multi-GiB test fixtures; the real source scan is
    // separately exercised above and by native RTC.
    if(fault!=='small-prefix'){
      session.checkpoint={...session.checkpoint,offset:8*1024*1024*1024};
      session.checkpointBytes=session.checkpoint.offset;
    }
    const next=await freshStreamPeers(s,{ignorePayload:true,intercept:m=>['stream-start','stream-error','stream-end'].includes(m.kind)});
    await flushUntil(()=>session.resumePending&&next.requests.length===1);
    assert.equal(next.requests[0].prefixProgress,fault==='small-prefix'?undefined:1);
    const report=(scannedBytes,fields={})=>h.run('receiveChannel(state.peers.get("sender"),'+JSON.stringify(JSON.stringify({
      kind:'stream-prefix-progress',version:1,...session.scope,scannedBytes,...fields
    }))+')');
    const tick=ms=>h.run('window.clock='+ms);
    const step=16*1024*1024;
    tick(80000);
    await report(step,{attempt:session.scope.attempt+1});
    await report(step+1);
    assert.equal(session.recoveryUntil,base);
    if(fault==='no-reports'){
      assert.equal(h.timers.get(job.timer).ms,90000);
    }else if(fault==='late'){
      tick(90000);await report(step);
      assert.equal(session.recoveryUntil,base);
    }else if(fault==='small-prefix'){
      await report(step);assert.equal(session.recoveryUntil,base);
    }else{
      await report(step);
      assert.equal(session.recoveryUntil,base+20000);
      const accepted=session.recoveryUntil;
      await report(step*2); // too soon
      assert.equal(session.prefixScannedBytes,step);
      tick(85000);
      await report(step); // duplicate
      await report(session.resumePending.offset); // cannot be completion proof
      assert.equal(session.recoveryUntil,accepted);
      assert.equal(session.prefixScannedBytes,step);
      if(fault==='reconnect'){
        h.run('dropPeer("sender")');
        await flushUntil(()=>job.recovering);
        assert.equal(session.recoveryUntil,base);
        assert.equal(session.prefixProgressAllowed,false);
        assert.equal(session.prefixScannedBytes,0);
      }else{
        for(let n=2;n<=15;n++){
          tick(80000+(n-1)*20000);
          await report(n*step);
        }
        assert.equal(session.recoveryUntil,base+300000);
        tick(389999);await report(16*step);
        assert.equal(session.recoveryUntil,base+300000);
        tick(390000);await report(17*step);
        assert.equal(session.prefixScannedBytes,16*step);
        const diag=h.run('diagnosticsSnapshot().receive.recent[0].stream.recovery');
        assert.equal(diag.senderReportedScanBytes,16*step);
        assert.equal(diag.prefixExtensionMs,300000);
      }
    }
    assert.equal(s.closes,0);assert.equal(job.streamSaved,false);
    const timer=h.timers.get(job.timer);assert.ok(timer);
    h.timers.delete(job.timer);timer.cb();
    await flushUntil(()=>s.aborts===1);
    assert.equal(job.streamSaved,false);assert.equal(s.closes,0);
  });
}

// The stall recovery path must never reuse the old channel, and never
// restart a stalled local writer or an unrelated outbound transfer.
function verifiedStallPeer(s) {
  const peer=s.t.b;
  peer.localReadySent=true;peer.readyAt=Date.now();
  let closes=0;
  peer.channel.close=()=>{closes++;peer.channel.readyState='closing';};
  return ()=>closes;
}
function fireStreamJobTimer(h,job) {
  const timer=h.timers.get(job.timer);
  assert.ok(timer,'active stream has a watchdog');
  h.timers.delete(job.timer);
  timer.cb();
}
for(const mode of ['receiver-idle','receiver-missing-end','sender-retry','legacy','exhausted','opposite-direction','close-failed','unsafe-error']){
  test('stream stall recovery: '+mode,async()=>{
    const size=mode==='receiver-missing-end'?SW+19:SW+SC+19;
    const s=await actualStreamPeers({size,holdWrite:true});
    const h=s.t.receiver, closes=verifiedStallPeer(s);
    if(mode==='legacy')s.t.b.streamResumeVersion=0;
    // Drop the final packet(s) after the first writer window, or just the
    // terminal message, while ICE and the RTC channel report healthy.
    const original=s.t.a.channel.send;
    let wireBytes=0;
    s.t.a.channel.send=data=>{
      if(data instanceof ArrayBuffer){
        wireBytes+=data.byteLength-SH;
        if(mode!=='receiver-missing-end'&&wireBytes>SW)return;
      }else if(JSON.parse(data).kind==='stream-end')return;
      original(data);
    };
    assert.equal(s.start(),true);
    const job=h.state.active, session=job.streamSession;
    await flushUntil(()=>session.receiver.stats.pendingBytes===SW);
    s.release();
    const expectedOffset=mode==='receiver-missing-end'?size:SW;
    await flushUntil(()=>{pumpStreamWait(s.t);return job.received===expectedOffset&&s.t.a.sending.size===0;},5000);
    assert.equal(session.receiver.stats.pendingBytes,0);
    assert.equal(s.closes,0);
    if(mode==='exhausted')job.peerRecoveryCount=3;
    if(mode==='opposite-direction')s.t.b.sending.set('unrelated',{cancelled:false});
    if(mode==='close-failed')s.t.b.channel.close=()=>{throw Error('native close failed');};
    const canRecover=['receiver-idle','receiver-missing-end','sender-retry'].includes(mode);
    if(mode==='sender-retry'||mode==='unsafe-error'){
      const msg={kind:'stream-error',...streamScope(),retryCode:mode==='sender-retry'?'path-settling':'non-host',message:'untrusted sender text'};
      // Wrong attempt must not affect the actual transaction.
      s.t.b.channel.onmessage({data:JSON.stringify({...msg,attempt:2})});
      assert.equal(job.recovering,false);
      s.t.b.channel.onmessage({data:JSON.stringify(msg)});
    }else fireStreamJobTimer(h,job);
    if(canRecover){
      await flushUntil(()=>session.checkpoint?.offset===expectedOffset);
      assert.equal(closes(),1);
      assert.equal(s.t.b.ready,false);
      assert.equal(job.recovering,true);
      assert.equal(job.stallRecoveryCount,1);
      assert.equal(s.aborts,0);
      assert.equal(session.receiver.phase,'paused');
      const old=s.t.b.channel;
      old.onmessage({data:JSON.stringify({kind:'stream-end',...streamScope(),sha256:'0'.repeat(64)})});
      assert.equal(s.closes,0);
      const next=await freshStreamPeers(s);
      await flushUntil(()=>job.streamSaved);
      assert.equal(next.requests[0].offset,expectedOffset);
      assert.equal(next.payload.reduce((a,b)=>a+b,0),size-expectedOffset);
      assert.equal(job.resumeCount,1);
      assert.equal(s.closes,1);assert.equal(s.aborts,0);
      assert.equal(s.sink.digest('hex'),await realSha256Hex(s.source));
      assert.equal(job.streamMetrics.lastStall.kind,mode==='receiver-missing-end'?'awaiting-end':mode==='sender-retry'?'path-settling':'transport-idle');
      assert.equal(job.streamMetrics.lastStall.pendingBytes,0);
      assert.equal(job.lastStallOrigin,mode==='sender-retry'?'sender':'receiver');
      assert.equal(h.run('streamWriterSession'),null);
    }else{
      if(mode!=='unsafe-error'&&mode!=='close-failed') {
        await flushUntil(()=>s.aborts===1);
        assert.equal(job.stallRecoveryCount,0);
        assert.equal(closes(),0,'no channel restart for an ineligible attempt');
        // A test-controlled terminal barrier: old sender had already
        // completed and its end marker was intentionally dropped.
        s.t.b.channel.onmessage({data:JSON.stringify({kind:'stream-canceled',...streamScope()})});
      }
      await flushUntil(()=>!job.streamSession);
      assert.equal(job.streamSaved,false);
      assert.equal(s.closes,0);assert.equal(s.aborts,1);
      if(mode==='close-failed')assert.equal(h.state.peers.has('sender'),false);
      if(mode==='opposite-direction')assert.equal(s.t.b.sending.get('unrelated').cancelled,false);
    }
    assert.equal(h.savedBlobs.length,0);
  });
}

test('stream writer idle cancels locally and keeps the channel after terminal ACK',async()=>{
  const s=await actualStreamPeers({holdWrite:true});
  const h=s.t.receiver, closes=verifiedStallPeer(s);
  assert.equal(s.start(),true);
  const job=h.state.active, session=job.streamSession;
  await flushUntil(()=>session.receiver.stats.pendingBytes===SW);
  fireStreamJobTimer(h,job);
  await flushUntil(()=>{pumpStreamWait(s.t);return !job.streamSession;});
  assert.equal(s.closes,0);assert.equal(s.aborts,1);
  assert.equal(closes(),0);
  assert.equal(job.stallRecoveryCount,0);
  assert.equal(job.streamMetrics.lastStall.kind,'writer-pending');
  assert.equal(job.streamMetrics.lastStall.pendingBytes,SW);
  assert.equal(job.status,'失败：流式写入超时');
  assert.equal(h.state.peers.get('sender'),s.t.b);
  assert.equal(messagesOf(s.t.receiverMessages,'stream-cancel').length,1);
  s.release();
});

for(const kind of ['credit','buffer']){
  test('stream sender capacity timeout is typed and survives peer teardown: '+kind,async()=>{
    const s=await streamingSender({size:SW+SC,adapter(data,t){
      if(kind==='buffer'&&typeof data!=='string')t.a.channel.bufferedAmount=SW;
    }});
    s.t.sender.run('window.waitClock=0;performance={now:()=>window.waitClock}');
    sendStreamControl(s.t,'stream-request');
    await flushUntil(()=>s.t.a.sending.get('stream-file')?.stream.waitStartedAt!==null&&s.bytes>0);
    const active=s.t.sender.run('diagnosticsSnapshot().peers[0].transfer.streamSend');
    assert.equal(active.phase,'capacity-wait');assert.equal(active.lastWaitKind,kind);
    s.t.sender.run('window.waitClock=30001');
    pumpStreamWait(s.t);
    await flushUntil(()=>s.controls.some(m=>m.kind==='stream-error'));
    const err=s.controls.find(m=>m.kind==='stream-error');
    assert.equal(err.retryCode,'capacity-timeout');
    const report=s.t.sender.run('diagnosticsSnapshot().peers[0].transfer.streamSend');
    assert.equal(report.phase,'failed');assert.equal(report.failureCode,'capacity-timeout');
    assert.equal(report.maxCapacityWaitMs,30001);
    assert.equal(report.maxReadBytes,256*1024);
    assert.equal(report.lastWaitKind,kind);
    assert.equal(s.t.a.sending.size,0);
    assert.ok(![...s.t.sender.transportTimers.values()].some(timer=>timer.ms===45));
    s.t.sender.run('dropPeer("receiver")');
    const history=s.t.sender.run('diagnosticsSnapshot().closedTransferHistory.at(-1).streamSend');
    assert.equal(history.failureCode,'capacity-timeout');assert.equal(history.sentBytes,s.bytes);
  });
}

test('sequential stream jobs release writer, buffers and sender wait resources',async()=>{
  const s=await actualStreamPeers({size:19});
  const h=s.t.receiver, sender=s.t.sender;
  const size=9*1024*1024+19, batch=256*1024;
  const bytes=Buffer.alloc(batch,76);
  s.t.sender.state.outbound.delete('stream-offer');
  for(let n=0;n<4;n++){
    const offerId='test-stream-'+n,fileId='file-'+n;
    const file={id:fileId,name:'file-'+n+'.bin',size,status:'pending'};
    const offer={offerId,peerId:'sender',files:[file]};
    sender.state.outbound.set(offerId,new Map([[fileId,{
      size,slice(start,end){assert.ok(end-start<=batch);return new Blob([bytes.subarray(0,end-start)]);}
    }]]));
    h.state.offers.set('sender:'+offerId,offer);
    const expected=createHash('sha256'), written=createHash('sha256');
    for(let i=0;i<size;i+=batch)expected.update(bytes.subarray(0,Math.min(batch,size-i)));
    let commits=0;
    h.state.testWritable={async write(chunk){written.update(chunk);},async close(){commits++;},async abort(){assert.fail('unexpected abort');}};
    assert.equal(h.run('startStreamReceive(state.offers.get('+JSON.stringify('sender:'+offerId)+'),state.offers.get('+JSON.stringify('sender:'+offerId)+').files[0],state.testWritable)'),true);
    const job=h.state.active;
    await flushUntil(()=>{pumpStreamWait(s.t);return job.streamSaved;},15000);
    assert.equal(commits,1);assert.equal(written.digest('hex'),expected.digest('hex'));
    assert.equal(job.streamSession,null);assert.equal(job.chunks.length,0);assert.equal(job.url,null);
    assert.equal(h.run('streamWriterSession'),null);assert.equal(h.state.active,null);
    assert.equal(s.t.a.sending.size,0);
    assert.equal(h.savedBlobs.length,0);
    assert.ok(job.streamMetrics.peakPendingBytes<=SW);
    assert.ok(![...sender.transportTimers.values()].some(timer=>timer.ms===45));
    assert.equal(job.timer,null);
  }
});

for(const unsafe of [false,true]){
  test('stream midpath rejection only retries an attested settling pair: '+unsafe,async()=>{
    const s=await streamingSender({realRoutePolicy:true});
    let checks=0;
    s.t.a.remoteHostPairVerified=true;
    s.t.a.pc.getStats=async()=>++checks<=2?attestedReflexiveStats():
      unsafe?goodPathStats('relay'):attestedReflexiveStats('in-progress');
    sendStreamControl(s.t,'stream-request');
    if(!unsafe){
      for(let n=0;n<8;n++){
        await flushUntil(()=>[...s.t.sender.transportTimers.values()].some(timer=>timer.ms===250));
        assert.equal(s.bytes,256*1024,'no payload while path is not approved');
        routeTimer(s.t);
      }
    }
    await flushUntil(()=>s.controls.some(m=>m.kind==='stream-error'));
    const err=s.controls.find(m=>m.kind==='stream-error');
    assert.equal(err.retryCode,unsafe?undefined:'path-settling');
    assert.equal(s.bytes,256*1024);
    const diag=s.t.sender.run('diagnosticsSnapshot().peers[0].transfer');
    assert.equal(diag.streamSend.failureCode,unsafe?'path-check-failed':'path-settling');
    assert.equal(diag.lastFailedPath.code,unsafe?'non-host':'prflx-unverified');
    assert.equal(s.t.a.sending.size,0);
    assert.ok(s.controls.every(m=>m.kind!=='stream-end'));
  });
}
