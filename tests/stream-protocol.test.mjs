import test from 'node:test';
import assert from 'node:assert/strict';
import { STREAM_VERSION, STREAM_CHUNK_BYTES as C, STREAM_WINDOW_BYTES as W,
  STREAM_HEADER_BYTES as H, validStreamAttempt, sameStreamAttempt,
  createStreamSendWindow, encodeStreamFrame, decodeStreamFrame } from '../public/stream-protocol.js';

test('sender credit is bounded, cumulative, aligned and cannot be inflated',()=>{
  const s=createStreamSendWindow(W+C+19);
  assert.equal(s.credit,W);
  for(let i=0;i<W/C;i++)s.recordSent(C);
  assert.equal(s.credit,0);
  assert.throws(()=>s.recordSent(C),/credit/);
  for(const bad of [1,-1,0,1.2,NaN,W+C,Infinity,'16384'])assert.equal(s.acknowledge(bad),false);
  assert.equal(s.credit,0);
  assert.equal(s.acknowledge(C),true);
  assert.equal(s.acknowledge(C),false);
  assert.equal(s.credit,C);
  s.recordSent(C);
  assert.equal(s.acknowledge(2*C),true);
  assert.equal(s.acknowledge(C),false);
  assert.equal(s.credit,19);
  s.recordSent(19);
  assert.equal(s.acknowledge(W+C+19),true);
  assert.equal(s.credit,0);
  assert.throws(()=>s.recordSent(1),/credit/);
});
test('wire frames bind a valid connection attempt and reject wrong magic/attempt/size',()=>{
  const raw=Uint8Array.from([1,2,3,4]).buffer;
  const frame=encodeStreamFrame(Number.MAX_SAFE_INTEGER,raw);
  assert.equal(frame.byteLength,H+4);
  const payload=decodeStreamFrame(frame,Number.MAX_SAFE_INTEGER);
  assert.equal(payload.buffer,frame,'decode borrows the validated frame without copying');
  assert.equal(payload.byteOffset,H);
  assert.deepEqual(payload,new Uint8Array(raw));
  assert.equal(decodeStreamFrame(frame,1),null);
  assert.equal(decodeStreamFrame(new ArrayBuffer(H),1),null);
  assert.equal(decodeStreamFrame(new ArrayBuffer(H+C+1),1),null);
  new Uint8Array(frame)[0]^=1;
  assert.equal(decodeStreamFrame(frame,Number.MAX_SAFE_INTEGER),null);
  for(const bad of [0,-1,1.5,Number.MAX_SAFE_INTEGER+1,'1']) {
    assert.equal(validStreamAttempt(bad),false);assert.throws(()=>encodeStreamFrame(bad,raw));
  }
  assert.throws(()=>encodeStreamFrame(1,new ArrayBuffer(0)));
  const scope={attempt:1,offerId:'a',fileId:'b'};
  assert.equal(sameStreamAttempt({...scope,version:STREAM_VERSION},scope),true);
  for(const extra of [{version:2},{attempt:2},{offerId:'c'},{fileId:'d'}])
    assert.equal(sameStreamAttempt({...scope,version:STREAM_VERSION,...extra},scope),false);
});

test('resume send window starts at acknowledged offset and rejects invalid checkpoints',()=>{
  const r=createStreamSendWindow(600000,16384);
  assert.equal(r.sent,16384);assert.equal(r.written,16384);
  assert.equal(r.acknowledge(16384),false);
  r.recordSent(16384);
  assert.equal(r.acknowledge(32768),true);
  assert.equal(createStreamSendWindow(19,19).credit,0);
  for (const offset of [-1,1,1.5,600001,NaN]) assert.throws(()=>createStreamSendWindow(600000,offset));
});
