// Repeatable mock slow-writer probe; no RTC, picker or actual disk speed claim.
// Set SAMEWAVE_RECEIVER_MODULE to compare a separately obtained baseline module.
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {performance} from 'node:perf_hooks';
import {setTimeout as delay} from 'node:timers/promises';
import {STREAM_CHUNK_BYTES as CHUNK, STREAM_WINDOW_BYTES as WINDOW} from '../public/stream-protocol.js';
const {createStreamReceiver} = await import(process.env.SAMEWAVE_RECEIVER_MODULE || '../public/stream-receive.js');
const size = 8*1024*1024+19;
const repeats = 3;
for(let i=0;i<repeats;i++){
  let calls=0, wake, bytesWritten=0, closeCalls=0;
  const expected=createHash('sha256'), actual=createHash('sha256');
  const start=performance.now();
  const receiver=createStreamReceiver({size,
    writable:{
      async write(bytes){await delay(2);actual.update(bytes);bytesWritten+=bytes.length;calls++;},
      async close(){closeCalls++;},
      async abort(){throw Error('unexpected abort');}
    },onWritten(){wake?.();}});
  receiver.result.then(()=>wake?.());
  for(let offset=0;offset<size;offset+=CHUNK){
    const length=Math.min(CHUNK,size-offset);
    while(receiver.credit<length){
      assert.equal(receiver.phase,'receiving');
      await new Promise(resolve=>{wake=resolve;});wake=null;
    }
    const frame=new Uint8Array(length).fill((offset/CHUNK)%251);
    expected.update(frame);
    assert.ok(receiver.push(frame));
  }
  const sha=expected.digest('hex');
  const done=await receiver.finish(sha);
  assert.equal(done.status,'saved');
  assert.equal(bytesWritten,size);assert.equal(closeCalls,1);
  assert.equal(actual.digest('hex'),sha);
  assert.ok(done.peakPending<=WINDOW);
  console.log(JSON.stringify({iteration:i+1,size,writeCalls:calls,peakPending:done.peakPending,
    elapsedMs:Math.round(performance.now()-start),readbackHashVerified:true,scope:'mock sink with 2 ms asynchronous delay per write'}));
}
