import test from 'node:test';
import assert from 'node:assert/strict';
import { assessPair, candidateAddressKind, inspectSelectedPath, isHostCandidateLine, parseIPv4 } from '../public/route-policy.js';

test('host ICE candidate is accepted with or without trailing attributes', () => {
  const host = 'candidate:1 1 udp 100 192.168.1.5 5555 typ host';
  assert.equal(isHostCandidateLine(host), true);
  assert.equal(isHostCandidateLine(host + ' generation 0'), true);
  assert.equal(isHostCandidateLine(host.replace('typ host', 'typ srflx')), false);
  assert.equal(isHostCandidateLine(host.replace('typ host', 'typ relay')), false);
  assert.equal(isHostCandidateLine(''), false);
  assert.equal(isHostCandidateLine(host.replace('typ host','typ relay')+' typ host'),false);
  assert.equal(isHostCandidateLine(host.replace('typ host','typ srflx')+' generation 0 typ host'),false);
  assert.equal(isHostCandidateLine(host.replace('typ host','typ host-extra')),false);
  assert.equal(isHostCandidateLine(host+'\n'),false);
  assert.equal(isHostCandidateLine(host+' generation 0\r\n'),false);
  assert.equal(isHostCandidateLine('candidate:4 1 tcp 1518280447 device.local 9 typ host tcptype passive'),true);
});

const pair = (a, b, typeA = 'host', typeB = 'host') => assessPair(
  {candidateType: typeA, address: a}, {candidateType: typeB, address: b});

test('only same private /24 host pair can pass conservative gate', () => {
  assert.equal(pair('192.168.1.3', '192.168.1.44').allowed, true);
  assert.equal(pair('10.32.7.1', '10.32.7.2').allowed, true);
  assert.equal(pair('172.20.1.2', '172.20.1.60').allowed, true);
  assert.equal(pair('192.168.1.3', '192.168.2.3').allowed, false);
  assert.equal(pair('192.168.1.3', '10.0.0.4').allowed, false);
  assert.equal(pair('192.168.1.3', '192.168.1.3').allowed, false);
});

test('restricted P2P accepts masked host addresses but not explicit unsafe paths', () => {
  assert.equal(pair('192.168.1.3', '192.168.1.4', 'host', 'relay').allowed, false);
  assert.equal(pair('192.168.1.3', '192.168.1.4', 'srflx', 'host').allowed, false);
  assert.equal(pair('192.168.1.3', '8.8.8.8').allowed, false);
  assert.equal(pair('127.0.0.1', '127.0.0.2').allowed, false);
  assert.equal(pair('test.local', '192.168.1.4').allowed, true);
  assert.equal(pair('test.local', '192.168.1.4').code, 'masked-host-p2p');
  assert.equal(pair(undefined, '192.168.1.4').allowed, true);
  assert.equal(pair(undefined, '192.168.1.4').code, 'masked-host-p2p');
  assert.equal(pair('test.local', undefined).allowed, true);
  assert.equal(pair(undefined, undefined).allowed, true);
  assert.equal(pair('0.0.0.0', '192.168.1.4').allowed, true);
  assert.equal(pair('192.168.1.4', '8.8.8.8').allowed, false);
  assert.equal(pair('8.8.8.8', undefined).allowed, false);
  assert.equal(pair('fc00::1', 'fc00::2').allowed, false);
  assert.equal(pair('100.64.0.1', '100.64.0.2').allowed, false);
  assert.equal(pair('machine.example', '192.168.1.4').allowed, false);
  assert.equal(pair('test.local', '192.168.1.4', 'host', 'relay').allowed, false);
  assert.equal(parseIPv4('999.1.1.1'), null);
});

test('selected candidate stats must be readable and host/private', async () => {
  const good = new Map([
    ['transport', {type: 'transport', selectedCandidatePairId: 'p'}],
    ['p', {type: 'candidate-pair', localCandidateId: 'a', remoteCandidateId: 'b', state: 'succeeded'}],
    ['a', {type: 'local-candidate', candidateType: 'host', address: '192.168.50.2'}],
    ['b', {type: 'remote-candidate', candidateType: 'host', address: '192.168.50.17'}],
  ]);
  assert.equal((await inspectSelectedPath({getStats: async () => good})).allowed, true);
  good.set('b', {type: 'remote-candidate', candidateType: 'host', address: 'f00.local'});
  const mdns = await inspectSelectedPath({getStats: async () => good});
  assert.equal(mdns.allowed, true);
  assert.equal(mdns.code, 'masked-host-p2p');
  assert.equal(mdns.remoteAddressKind, 'mdns');
  assert.equal(mdns.localAddressKind, 'private-ipv4');
  good.set('b', {type: 'remote-candidate', candidateType: 'host', address: null});
  const hidden = await inspectSelectedPath({getStats: async () => good});
  assert.equal(hidden.allowed, true);
  assert.equal(hidden.code, 'masked-host-p2p');
  assert.equal(hidden.remoteAddressKind, 'hidden');
  good.set('b', {type: 'remote-candidate', candidateType: 'relay', address: null});
  assert.equal((await inspectSelectedPath({getStats: async () => good})).allowed, false);
  assert.equal(candidateAddressKind({address: '::'}), 'redacted');
  assert.equal(candidateAddressKind({address: '8.8.8.8'}), 'other-ipv4');
  assert.equal(candidateAddressKind({address: 'fc00::5'}), 'ipv6');
  assert.equal((await inspectSelectedPath({getStats: async () => new Map()})).code, 'pair-unavailable');
});

test('host/prflx remains denied by default; narrow explicit exception preserves address safety', () => {
  assert.equal(pair('192.168.31.125', null, 'host', 'prflx').allowed, false);
  assert.equal(pair('192.168.31.125', null, 'host', 'prflx').code, 'prflx-unverified');
  const eligible = { allowPeerReflexive: true };
  const assess = (a, b, ta = 'host', tb = 'prflx') => assessPair(
    {candidateType: ta, address: a}, {candidateType: tb, address: b}, eligible);
  const masked = assess('192.168.31.125', '');
  assert.equal(masked.allowed, true);
  assert.equal(masked.code, 'masked-host-prflx-p2p');
  assert.equal(masked.remoteCandidateType, 'prflx');
  assert.equal(assess('192.168.31.125', 'phone.local').allowed, true);
  assert.equal(assess('192.168.31.125', '0.0.0.0').allowed, true);
  assert.equal(assess('192.168.31.125', '192.168.31.46').code, 'private-ipv4-host-prflx-pair');
  assert.equal(assess('192.168.31.125', '192.168.30.46').code, 'subnet-mismatch');
  assert.equal(assess('192.168.31.125', '192.168.31.125').code, 'same-address');
  assert.equal(assess('192.168.31.125', '8.8.8.8').allowed, false);
  assert.equal(assess('192.168.31.125', '2001:db8::1').allowed, false);
  assert.equal(assess('', '').allowed, false, 'a masked local address is not enough to approve prflx');
  assert.equal(assess('test.local', '192.168.31.46').allowed, false);
  assert.equal(assess('8.8.8.8', '').allowed, false);
  assert.equal(assess('192.168.31.125', '', 'host', 'srflx').allowed, false);
  assert.equal(assess('192.168.31.125', '', 'host', 'relay').allowed, false);
  assert.equal(assess('192.168.31.125', '', 'prflx', 'host').allowed, false);
  assert.equal(assess('192.168.31.125', '', 'relay', 'host').allowed, false);
});

test('selected host/prflx requires succeeded nominated ICE, open channel, connected transport and remote ready', async () => {
  const stats = new Map([
    ['t', {type:'transport', selectedCandidatePairId:'p'}],
    ['p', {type:'candidate-pair',state:'succeeded',nominated:true,localCandidateId:'a',remoteCandidateId:'b'}],
    ['a', {type:'local-candidate',candidateType:'host',address:'192.168.31.125'}],
    ['b', {type:'remote-candidate',candidateType:'prflx',address:''}],
  ]);
  const pc = {getStats:async()=>stats,connectionState:'connected',iceConnectionState:'connected'};
  const ready = {channelOpen:true,remoteReady:true};
  assert.equal((await inspectSelectedPath(pc, ready)).code, 'masked-host-prflx-p2p');
  assert.equal((await inspectSelectedPath(pc, {channelOpen:true,remoteReady:false})).allowed, false);
  assert.equal((await inspectSelectedPath(pc, {channelOpen:false,remoteReady:true})).allowed, false);
  assert.equal((await inspectSelectedPath(pc)).allowed, false);
  for (const connectionState of ['new','connecting','failed','disconnected']) {
    pc.connectionState = connectionState;
    assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  }
  pc.connectionState = 'connected';
  for (const iceConnectionState of ['new','checking','failed','disconnected']) {
    pc.iceConnectionState = iceConnectionState;
    assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  }
  pc.iceConnectionState = 'completed';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,true);
  pc.iceConnectionState = 'connected';
  stats.get('p').nominated = false;
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  stats.get('p').nominated = true;
  stats.get('p').state = 'in-progress';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  stats.get('p').state = 'succeeded';
  stats.get('b').candidateType = 'relay';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  stats.get('b').candidateType = 'srflx';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  stats.get('b').candidateType = 'prflx';
  stats.get('b').address = '203.0.113.2';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  stats.get('b').address = '';
  stats.get('a').address = '';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
});

test('selected pair proofs work without an omitted nomination flag but reject explicit false', async () => {
  const stats = new Map([
    ['transport', {type:'transport',selectedCandidatePairId:'pair'}],
    ['pair', {type:'candidate-pair',state:'succeeded',localCandidateId:'a',remoteCandidateId:'b'}],
    ['a', {type:'local-candidate',candidateType:'host',address:''}],
    ['b', {type:'remote-candidate',candidateType:'prflx',address:''}],
  ]);
  const pc={getStats:async()=>stats,connectionState:'connected',iceConnectionState:'connected'};
  const ready={remoteReady:true,remoteHostPairVerified:true,channelOpen:true};
  const allowed=await inspectSelectedPath(pc,ready);
  assert.equal(allowed.allowed,true,'the transport-selected pair compensates for an omitted nominated field');
  assert.equal(allowed.code,'masked-host-prflx-reciprocal-p2p');
  assert.equal(allowed.reflexiveEvidence.nominated,'missing');
  assert.equal(allowed.reflexiveEvidence.selectedByTransport,true);
  assert.ok(!JSON.stringify(allowed.reflexiveEvidence).includes('192.168.'));
  assert.equal((await inspectSelectedPath(pc,{...ready,remoteHostPairVerified:false})).allowed,false);

  stats.get('pair').nominated=false;
  assert.equal((await inspectSelectedPath(pc,ready)).code,'prflx-unverified',
    'explicitly un-nominated pair is not accepted even if transport-selected');
  stats.get('pair').nominated=true;
  assert.equal((await inspectSelectedPath(pc,ready)).allowed,true);

  stats.get('pair').nominated=undefined;
  stats.get('b').candidateType='relay';
  assert.equal((await inspectSelectedPath(pc,ready)).allowed,false);
  stats.get('b').candidateType='prflx';
  stats.get('b').address='203.0.113.12';
  assert.equal((await inspectSelectedPath(pc,ready)).allowed,false);
  stats.get('b').address='';
  stats.get('pair').state='in-progress';
  assert.equal((await inspectSelectedPath(pc,ready)).allowed,false);
  stats.get('pair').state='succeeded';

  // Firefox may report the nonstandard selected flag instead of a transport ID.
  stats.delete('transport');
  stats.get('pair').selected=true;
  assert.equal((await inspectSelectedPath(pc,ready)).allowed,true);
  stats.get('b').candidateType='host';
  assert.equal((await inspectSelectedPath(pc,{channelOpen:true})).hostHostVerified,true);
  stats.get('pair').nominated=false;
  assert.equal((await inspectSelectedPath(pc,{channelOpen:true})).hostHostVerified,false);
});

test('masked host/prflx requires verified reciprocal host/host and keeps unsafe paths rejected', async () => {
  const stats = new Map([
    ['t',{type:'transport',selectedCandidatePairId:'p'}],
    ['p',{type:'candidate-pair',state:'succeeded',nominated:true,localCandidateId:'l',remoteCandidateId:'r'}],
    ['l',{type:'local-candidate',candidateType:'host',address:''}],
    ['r',{type:'remote-candidate',candidateType:'prflx',address:''}],
  ]);
  const pc = {getStats:async()=>stats,connectionState:'connected',iceConnectionState:'connected'};
  const ready = {channelOpen:true,remoteReady:true,remoteHostPairVerified:true};

  assert.equal((await inspectSelectedPath(pc, ready)).code,'masked-host-prflx-reciprocal-p2p');
  assert.equal((await inspectSelectedPath(pc, {...ready,remoteHostPairVerified:false})).allowed,false);
  assert.equal((await inspectSelectedPath(pc, {...ready,remoteReady:false})).allowed,false);
  assert.equal((await inspectSelectedPath(pc, {...ready,channelOpen:false})).allowed,false);
  assert.equal((await inspectSelectedPath(pc, {channelOpen:true,remoteReady:true})).allowed,false);
  pc.connectionState='disconnected';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  pc.connectionState='connected';
  pc.iceConnectionState='checking';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  pc.iceConnectionState='connected';
  stats.get('p').nominated=false;
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  stats.get('p').nominated=true;
  stats.get('p').state='in-progress';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  stats.get('p').state='succeeded';
  for (const candidateType of ['relay','srflx','host']) {
    stats.get('r').candidateType=candidateType;
    assert.equal((await inspectSelectedPath(pc, ready)).allowed,candidateType==='host');
  }
  stats.get('r').candidateType='prflx';
  for(const unsafe of ['8.8.8.8','2001:db8::1','100.64.0.5']) {
    stats.get('r').address=unsafe;
    assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  }
  stats.get('r').address='192.168.31.40';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false,'masked host plus visible prflx must remain denied');
  stats.get('r').address='';
  stats.get('l').address='203.0.113.5';
  assert.equal((await inspectSelectedPath(pc, ready)).allowed,false);
  stats.get('l').address='pc.local';
  assert.equal((await inspectSelectedPath(pc, ready)).code,'masked-host-prflx-reciprocal-p2p');
});

test('host/host ready attestation requires connected selected succeeded ICE pair', async () => {
  const stats = new Map([
    ['t',{type:'transport',selectedCandidatePairId:'p'}],
    ['p',{type:'candidate-pair',state:'succeeded',nominated:true,localCandidateId:'l',remoteCandidateId:'r'}],
    ['l',{type:'local-candidate',candidateType:'host',address:'pc.local'}],
    ['r',{type:'remote-candidate',candidateType:'host',address:'phone.local'}],
  ]);
  const pc={getStats:async()=>stats,connectionState:'connected',iceConnectionState:'connected'};
  const ok=await inspectSelectedPath(pc,{channelOpen:true});
  assert.equal(ok.allowed,true);
  assert.equal(ok.hostHostVerified,true);
  assert.equal((await inspectSelectedPath(pc,{channelOpen:false})).hostHostVerified,false);
  pc.connectionState='disconnected';
  assert.equal((await inspectSelectedPath(pc,{channelOpen:true})).hostHostVerified,false);
  pc.connectionState='connected';
  stats.get('p').state='in-progress';
  assert.equal((await inspectSelectedPath(pc,{channelOpen:true})).hostHostVerified,false);
  stats.get('p').state='succeeded';
  stats.get('r').candidateType='prflx';
  assert.equal((await inspectSelectedPath(pc,{channelOpen:true})).hostHostVerified,false);
  stats.get('r').candidateType='host';
  stats.get('r').address='8.8.8.8';
  assert.equal((await inspectSelectedPath(pc,{channelOpen:true})).hostHostVerified,false);
});

test('ordinary host/host approval is not made dependent on reciprocal ready', async () => {
  const stats = new Map([
    ['t', {type:'transport',selectedCandidatePairId:'p'}],
    ['p', {type:'candidate-pair',state:'succeeded',localCandidateId:'a',remoteCandidateId:'b'}],
    ['a', {type:'local-candidate',candidateType:'host',address:'192.168.31.125'}],
    ['b', {type:'remote-candidate',candidateType:'host',address:'192.168.31.46'}],
  ]);
  const pc = {getStats:async()=>stats,connectionState:'new',iceConnectionState:'new'};
  const verdict = await inspectSelectedPath(pc);
  assert.equal(verdict.allowed,true);
  assert.equal(verdict.code,'private-ipv4-host-pair');
});


test('explicit transport pair is authoritative and must be a successful nominated host pair',async()=>{
  const stats=new Map([
    ['t',{type:'transport',selectedCandidatePairId:'current'}],
    ['old',{type:'candidate-pair',state:'succeeded',selected:true,nominated:true,localCandidateId:'l',remoteCandidateId:'r'}],
    ['current',{type:'candidate-pair',state:'succeeded',nominated:true,localCandidateId:'l',remoteCandidateId:'r'}],
    ['l',{type:'local-candidate',candidateType:'host',address:'pc.local'}],
    ['r',{type:'remote-candidate',candidateType:'host',address:'phone.local'}],
  ]);
  const pc={getStats:async()=>stats,connectionState:'connected',iceConnectionState:'connected'};
  const check=()=>inspectSelectedPath(pc,{channelOpen:true});
  assert.equal((await check()).allowed,true);
  for (const state of ['failed','in-progress','waiting','frozen',undefined]) {
    stats.get('current').state=state;
    assert.equal((await check()).allowed,false,state);
  }
  stats.get('current').state='succeeded';
  stats.get('current').nominated=false;
  assert.equal((await check()).allowed,false);
  delete stats.get('current').nominated;
  assert.equal((await check()).allowed,true,'transport-selected ID still supports omitted nomination');
  stats.get('t').selectedCandidatePairId='missing';
  assert.equal((await check()).code,'pair-unavailable','must not trust stale selected flag');
  stats.get('t').selectedCandidatePairId='current';
  stats.get('current').type='transport';
  assert.equal((await check()).allowed,false);
  stats.get('current').type='candidate-pair';
  stats.get('r').type='local-candidate';
  assert.equal((await check()).allowed,false);
  stats.get('r').type='remote-candidate';
  stats.delete('t');
  assert.equal((await check()).allowed,true,'Firefox selected flag fallback retained');
  stats.get('old').nominated=false;
  assert.equal((await check()).allowed,false);
});

test('missing selection evidence is redacted and never substitutes a stale candidate pair',async()=>{
  const stats=new Map([
    ['transport',{type:'transport',selectedCandidatePairId:'private-pair-id'}],
    ['old',{type:'candidate-pair',selected:true,state:'succeeded',localCandidateId:'a',remoteCandidateId:'b'}],
    ['a',{type:'local-candidate',candidateType:'host',address:'192.168.1.10'}],
    ['b',{type:'remote-candidate',candidateType:'host',address:'192.168.1.20'}],
  ]);
  const pc={getStats:async()=>stats,connectionState:'connected',iceConnectionState:'connected'};
  let result=await inspectSelectedPath(pc,{channelOpen:true});
  assert.equal(result.allowed,false);
  assert.equal(result.code,'pair-unavailable');
  assert.equal(result.pairEvidence.kind,'selected-record-missing');
  assert.equal(result.pairEvidence.candidatePairs,1);
  assert.equal(result.pairEvidence.selectedByTransport,true);
  assert.doesNotMatch(JSON.stringify(result.pairEvidence),/192\.168|private-pair-id/);
  stats.delete('transport');
  stats.get('old').state='failed';
  result=await inspectSelectedPath(pc,{channelOpen:true});
  assert.equal(result.allowed,false);
  assert.equal(result.pairEvidence.kind,'selected-pair-not-succeeded');
  stats.get('old').selected=false;
  result=await inspectSelectedPath(pc,{channelOpen:true});
  assert.equal(result.allowed,false);
  assert.equal(result.pairEvidence.kind,'selection-not-reported');
});
