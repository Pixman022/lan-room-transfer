import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createStreamReceiver, streamStorageErrorCode, STREAM_CHUNK_BYTES as CHUNK,
  STREAM_WINDOW_BYTES as WINDOW, STREAM_WRITE_BATCH_BYTES as BATCH } from '../public/stream-receive.js';

import { encodeStreamFrame, decodeStreamFrame } from '../public/stream-protocol.js';

const digest = bytes => createHash('sha256').update(bytes).digest('hex');
const tick = () => new Promise(resolve => setImmediate(resolve));
const deferred = () => {let resolve,reject;const promise=new Promise((a,b)=>{resolve=a;reject=b;});return {promise,resolve,reject};};
function writer({write,close,abort}={}) {
  const calls={writes:0,closes:0,aborts:0,bytes:0};
  const sink=createHash('sha256');
  return {calls,sink,writable:{
    async write(bytes){calls.writes++;if(write)await write(bytes);sink.update(bytes);calls.bytes+=bytes.byteLength;},
    async close(){calls.closes++;if(close)await close();},
    async abort(){calls.aborts++;if(abort)await abort();}
  }};
}

test('stream takes one private payload snapshot before async writes, excluding the header',async()=>{
  const hold=deferred(), w=writer({write:()=>hold.promise});
  const bytes=Uint8Array.of(3,5,7,9,11);
  const frame=encodeStreamFrame(7,bytes.buffer);
  const r=createStreamReceiver({size:bytes.length,writable:w.writable});
  assert.equal(r.push(decodeStreamFrame(frame,7)),true);
  new Uint8Array(frame).fill(0);
  const finished=r.finish(digest(bytes));
  hold.resolve();
  assert.equal((await finished).status,'saved');
  assert.equal(w.sink.digest('hex'),digest(bytes));
  assert.equal(w.calls.bytes,bytes.length);
});

for(const sizeMiB of [33,64,100]) {
  test(`stream prototype ${sizeMiB} MiB: bounded sequential writes, independent sink hash`,async()=>{
    const size=sizeMiB*1024*1024;
    const w=writer();
    const r=createStreamReceiver({size,writable:w.writable});
    const expected=createHash('sha256');
    for(let offset=0;offset<size;offset+=CHUNK){
      const bytes=new Uint8Array(CHUNK).fill((offset/CHUNK)%251);
      expected.update(bytes);
      while(r.credit<CHUNK){assert.equal(r.phase,'receiving');await tick();}
      assert.equal(r.push(bytes.buffer),true);
      assert.ok(r.stats.pendingBytes<=WINDOW);
    }
    const hash=expected.digest('hex');
    const done=await r.finish(hash);
    assert.equal(done.status,'saved');
    assert.equal(done.written,size);
    assert.ok(done.peakPending<=WINDOW);
    assert.equal(w.calls.bytes,size);
    assert.equal(w.calls.closes,1);
    assert.equal(w.calls.aborts,0);
    assert.equal(w.sink.digest('hex'),hash);
    assert.equal(r.credit,0);
    console.log('STREAM_RECEIVE_BASELINE '+JSON.stringify({sizeMiB,bytes:size,peakPending:done.peakPending,writes:w.calls.writes,scope:'mock sink; application queue only'}));
  });
}

test('slow writer replenishes credit only after completion, copies accepted buffers, and commits after drain',async()=>{
  const hold=deferred(), credits=[];
  const w=writer({write:()=>hold.promise});
  const size=WINDOW+19;
  const r=createStreamReceiver({size,writable:w.writable,onWritten:n=>credits.push(n)});
  const bytes=new Uint8Array(CHUNK).fill(7);
  const expected=createHash('sha256');
  for(let i=0;i<WINDOW/CHUNK;i++){
    expected.update(bytes);
    assert.equal(r.push(bytes.buffer),true);
  }
  bytes.fill(9); // queued writer bytes must not change
  assert.equal(r.credit,0);
  assert.equal(r.stats.pendingBytes,WINDOW);
  assert.equal(w.calls.writes,1,'only one write in flight');
  assert.deepEqual(credits,[]);
  hold.resolve();
  while(r.credit<19)await tick();
  const tail=new Uint8Array(19).fill(3);
  expected.update(tail);
  assert.equal(r.push(tail.buffer),true);
  const hash=expected.digest('hex');
  const done=await r.finish(hash);
  assert.equal(done.status,'saved');
  assert.equal(w.sink.digest('hex'),hash);
  assert.equal(credits.at(-1),size);
  assert.equal(w.calls.closes,1);
});

test('overflow drops queued frames and aborts without commit',async()=>{
  const hold=deferred();
  const w=writer({write:()=>hold.promise});
  const r=createStreamReceiver({size:WINDOW+CHUNK,writable:w.writable});
  for(let i=0;i<WINDOW/CHUNK;i++)assert.equal(r.push(new ArrayBuffer(CHUNK)),true);
  assert.equal(r.credit,0);
  assert.equal(r.push(new ArrayBuffer(CHUNK)),false);
  const done=await r.result;
  assert.equal(done.status,'failed');
  assert.equal(w.calls.aborts,1);
  assert.equal(w.calls.closes,0);
  hold.resolve();await tick();
  assert.equal(w.calls.writes,1);
  assert.equal(r.credit,0);
});

for(const mode of ['digest','size','malformed','frame']) {
  test(`stream rejects ${mode} mismatch without close`,async()=>{
    const w=writer();
    const r=createStreamReceiver({size:5,writable:w.writable});
    if(mode==='frame') assert.equal(r.push(new ArrayBuffer(4)),false);
    else {
      if(mode!=='size') assert.equal(r.push(new ArrayBuffer(5)),true);
      await r.finish(mode==='malformed'?'wrong': '0'.repeat(64));
    }
    const done=await r.result;
    assert.equal(done.status,'failed');
    assert.equal(w.calls.closes,0);
    assert.equal(w.calls.aborts,1);
  });
}

test('empty file commits only after valid empty digest',async()=>{
  const w=writer();const r=createStreamReceiver({size:0,writable:w.writable});
  assert.equal((await r.finish(digest(Buffer.alloc(0)))).status,'saved');
  assert.equal(w.calls.writes,0);assert.equal(w.calls.closes,1);
});

test('cancel during outstanding write does not start queued writes or close',async()=>{
  const hold=deferred();const w=writer({write:()=>hold.promise});
  const r=createStreamReceiver({size:CHUNK*2,writable:w.writable});
  r.push(new ArrayBuffer(CHUNK));r.push(new ArrayBuffer(CHUNK));
  const completing=r.finish(digest(Buffer.alloc(CHUNK*2)));
  assert.equal(r.phase,'draining');
  const done=await r.cancel('room left');
  assert.equal(done.status,'cancelled');
  assert.equal(done.reason,'room left');
  assert.equal(await completing,done);
  hold.resolve();await tick();
  assert.equal(w.calls.writes,1);assert.equal(w.calls.closes,0);assert.equal(w.calls.aborts,1);
});

test('cancel after commit begins reports actual commit outcome, not false rollback',async()=>{
  const hold=deferred();const w=writer({close:()=>hold.promise});
  const r=createStreamReceiver({size:0,writable:w.writable});
  const done=r.finish(digest(Buffer.alloc(0)));
  assert.equal(r.phase,'committing');
  assert.equal(r.cancel(),r.result);
  assert.equal(w.calls.aborts,0);
  hold.resolve();
  assert.equal((await done).status,'saved');
  assert.equal(w.calls.closes,1);
});

test('write failure and cleanup failure are distinct, never expose success',async()=>{
  const w=writer({write:()=>{throw Error('disk full');},abort:()=>{throw Error('abort unavailable');}});
  const r=createStreamReceiver({size:5,writable:w.writable});
  r.push(new ArrayBuffer(5));
  const done=await r.result;
  assert.equal(done.status,'failed');
  assert.equal(done.reason,'storage-io');
  assert.deepEqual(done.failure,{stage:'write',code:'storage-io'});
  assert.equal(done.cleanupState,'unconfirmed');
  assert.equal(done.cleanupFailureCode,'storage-io');
  assert.equal(done.cleanupError,'storage-io');
  assert.ok(!JSON.stringify(done).includes('disk full'));
  assert.ok(!JSON.stringify(done).includes('abort unavailable'));
  assert.equal(w.calls.closes,0);
});
test('commit rejection reports failure and attempts cleanup',async()=>{
  const w=writer({close:()=>{throw Error('permission revoked');}});
  const r=createStreamReceiver({size:0,writable:w.writable});
  const done=await r.finish(digest(Buffer.alloc(0)));
  assert.equal(done.status,'failed');
  assert.equal(done.reason,'storage-io');
  assert.deepEqual(done.failure,{stage:'commit',code:'storage-io'});
  assert.equal(done.cleanupState,'confirmed');
  assert.equal(done.cleanupError,null);
  assert.equal(w.calls.closes,1);assert.equal(w.calls.aborts,1);
});

test('pause drains accepted frames, advertises zero credit, and resumes the same transaction',async()=>{
  const held=deferred(), w=writer({write:()=>held.promise});
  const prefix=new Uint8Array(WINDOW).fill(23), tail=new Uint8Array(19).fill(187);
  const r=createStreamReceiver({size:prefix.length+tail.length,writable:w.writable});
  for(let i=0;i<WINDOW;i+=CHUNK) assert.ok(r.push(prefix.subarray(i,i+CHUNK)));
  const pausing=r.pause();
  assert.equal(r.phase,'pausing');
  assert.equal(r.credit,0);
  assert.equal(r.push(tail),false);
  assert.equal(r.resume(),false);
  assert.equal(r.stats.written,0);
  held.resolve();
  const checkpoint=await pausing;
  assert.deepEqual(checkpoint,{offset:WINDOW,prefixSha256:digest(prefix)});
  assert.equal(r.phase,'paused');
  assert.equal(r.stats.pendingBytes,0);
  assert.equal(w.calls.closes,0);
  assert.deepEqual(await r.pause(),checkpoint);
  assert.equal(r.resume(),true);
  assert.ok(r.push(tail));
  assert.deepEqual(await r.pause(),{offset:WINDOW+19,
    prefixSha256:createHash('sha256').update(prefix).update(tail).digest('hex')});
  assert.equal(r.resume(),true);
  assert.equal((await r.finish(createHash('sha256').update(prefix).update(tail).digest('hex'))).status,'saved');
  assert.equal(w.calls.bytes,WINDOW+19);
  assert.equal(w.calls.closes,1);
  assert.equal(w.calls.aborts,0);
});

for (const fault of ['cancel','write-error']) {
  test('pause is invalidated by '+fault,async()=>{
    const held=deferred(), w=writer({write:()=>held.promise});
    const r=createStreamReceiver({size:CHUNK,writable:w.writable});
    assert.ok(r.push(new Uint8Array(CHUNK)));
    const p=r.pause();
    if(fault==='cancel') { void r.cancel(); held.resolve(); }
    else held.reject(Error('disk unavailable'));
    assert.equal(await p,null);
    assert.equal((await r.result).status,fault==='cancel'?'cancelled':'failed');
    assert.equal(r.resume(),false);
    assert.equal(w.calls.closes,0);assert.equal(w.calls.aborts,1);
  });
}

test('storage error classification is name-only and bounded, including unknowns',()=>{
  for(const [name,code] of [
    ['QuotaExceededError','storage-quota'],
    ['NotAllowedError','storage-permission'],
    ['SecurityError','storage-permission'],
    ['NotFoundError','storage-missing'],
    ['NoModificationAllowedError','storage-locked'],
    ['AbortError','storage-aborted'],
    ['UnknownError','storage-io'],
    ['private-location','storage-io'],
  ]) {
    const error=Object.assign(Error('private/file/path; disk full'),{name});
    assert.equal(streamStorageErrorCode(error),code);
  }
  assert.equal(streamStorageErrorCode(Error('QuotaExceededError')), 'storage-io');
  assert.equal(streamStorageErrorCode(null), 'storage-io');
});

test('pending abort exposes the cause but never claims cleanup or grants credit',async()=>{
  const held=deferred();
  const w=writer({write:()=>{throw Object.assign(Error('/private/path'),{name:'QuotaExceededError'});},
    abort:()=>held.promise});
  const r=createStreamReceiver({size:CHUNK*2,writable:w.writable});
  r.push(new ArrayBuffer(CHUNK));
  await tick();
  assert.equal(r.phase,'aborting');
  assert.equal(r.stats.cleanupState,'pending');
  assert.deepEqual(r.stats.failure,{stage:'write',code:'storage-quota'});
  assert.equal(r.credit,0);
  assert.equal(r.push(new ArrayBuffer(CHUNK)),false);
  assert.equal(r.cancel(),r.result);
  held.reject(Object.assign(Error('/other/path'),{name:'NotAllowedError'}));
  const done=await r.result;
  assert.deepEqual(done.failure,{stage:'write',code:'storage-quota'});
  assert.equal(done.cleanupState,'unconfirmed');
  assert.equal(done.cleanupFailureCode,'storage-permission');
  assert.equal(w.calls.closes,0);
  assert.ok(!JSON.stringify(done).includes('/private/'));
});

test('invalid checksum is distinct from disk failures even when abort is successful',async()=>{
  const w=writer();
  const r=createStreamReceiver({size:0,writable:w.writable});
  const done=await r.finish('0'.repeat(64));
  assert.deepEqual(done.failure,{stage:'integrity',code:'checksum-or-size'});
  assert.equal(done.cleanupState,'confirmed');
  assert.equal(done.status,'failed');
  assert.equal(w.calls.closes,0);
});

test('ring wraps with one in-flight view, batches queued frames, reuses storage, and preserves every byte',async()=>{
  const holds=[], views=[], credits=[], expected=createHash('sha256');
  const w=writer({write:bytes=>{
    const hold=deferred();
    holds.push(hold);
    views.push({bytes, snapshot:Buffer.from(bytes)});
    return hold.promise;
  }});
  const size=3*WINDOW+19;
  const r=createStreamReceiver({size,writable:w.writable,onWritten:n=>credits.push(n)});
  let sent=0;
  function fill(){
    while(sent<size && r.credit>=Math.min(CHUNK,size-sent)){
      const frame=new Uint8Array(Math.min(CHUNK,size-sent)).fill((sent/CHUNK)%251);
      expected.update(frame);
      assert.ok(r.push(frame));
      sent+=frame.length;
      frame.fill(255);
    }
  }
  while(sent<size || r.stats.pendingBytes){
    fill();
    assert.ok(r.stats.pendingBytes<=WINDOW);
    assert.equal(r.stats.stagingCapacityBytes,WINDOW);
    assert.equal(r.stats.stagingOwnedBytes,WINDOW);
    const view=views.at(-1);
    assert.deepEqual(Buffer.from(view.bytes),view.snapshot,'in-flight storage must not be overwritten');
    assert.equal(view.bytes.buffer,views[0].bytes.buffer,'one reused backing buffer');
    assert.ok(view.bytes.byteLength<=BATCH);
    const prior=r.stats.written;
    holds.at(-1).resolve();
    await tick();
    assert.equal(r.stats.written,prior+view.bytes.byteLength);
    assert.equal(credits.at(-1),r.stats.written);
  }
  const sha=expected.digest('hex');
  const done=await r.finish(sha);
  assert.equal(done.status,'saved');
  assert.equal(done.written,size);
  assert.equal(done.stagingOwnedBytes,0);
  assert.equal(r.stats.stagingOwnedBytes,0);
  assert.equal(done.writeCalls,w.calls.writes);
  assert.equal(done.maxWriteBytes,BATCH);
  assert.ok(done.writeCalls<Math.ceil(size/CHUNK)/3,'writes coalesced');
  assert.equal(w.calls.closes,1);
  assert.equal(w.sink.digest('hex'),sha);
});

test('empty and small receives allocate only needed ring bytes; cancellation drops ownership',async()=>{
  const empty=createStreamReceiver({size:0,writable:writer().writable});
  assert.equal(empty.stats.stagingCapacityBytes,0);
  assert.equal((await empty.finish(digest(Buffer.alloc(0)))).writeCalls,0);
  const hold=deferred(), w=writer({write:()=>hold.promise});
  const r=createStreamReceiver({size:19,writable:w.writable});
  assert.equal(r.stats.stagingOwnedBytes,0,'lazy allocation');
  assert.ok(r.push(new Uint8Array(19)));
  assert.equal(r.stats.stagingOwnedBytes,19);
  const done=await r.cancel();
  assert.equal(done.stagingOwnedBytes,0);
  assert.equal(done.writeCalls,1);
  assert.equal(done.maxWriteBytes,19);
  hold.resolve();await tick();
  assert.equal(w.calls.aborts,1);
  assert.equal(w.calls.closes,0);
});
