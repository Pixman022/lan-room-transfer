// Opt-in local disk probe. No network, browser picker or production destination.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, open, rm } from 'node:fs/promises';
import { createReadStream } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { createStreamReceiver } from '../public/stream-receive.js';
import { STREAM_WINDOW_BYTES, STREAM_CHUNK_BYTES, encodeStreamFrame, decodeStreamFrame } from '../public/stream-protocol.js';

const sizeMiB = Number(process.argv[2]);
assert.ok([100, 500, 1024, 2048, 4096].includes(sizeMiB), 'Choose 100, 500, 1024, 2048 or 4096 MiB');
const resume = process.argv.includes('--resume');
const base = sizeMiB * 1024 * 1024;
const size = base + (resume ? 19 : 0);
const pauseOffsets = resume ? new Set([base/2, base*3/4]) : new Set();
const checkpoints = [];
// Use a real filesystem when the default system tmpdir is a RAM disk.
const dir = await mkdtemp(join(process.env.SAMEWAVE_PROBE_DIR || tmpdir(), 'samewave-probe-'));
const initial = process.memoryUsage();
let peakRss = initial.rss, peakArrayBuffers = initial.arrayBuffers;
function sampleMemory(){
  const sample = process.memoryUsage();
  peakRss = Math.max(peakRss,sample.rss);
  peakArrayBuffers = Math.max(peakArrayBuffers,sample.arrayBuffers);
}
const started = performance.now();
const path = join(dir, 'receive.bin');
let file;
try {
  file = await open(path, 'wx');
  let wake;
  const receiver = createStreamReceiver({
    size,
    writable: {
      async write(bytes) {
        const { bytesWritten } = await file.write(bytes);
        assert.equal(bytesWritten, bytes.byteLength);
      },
      close: () => file.close(),
      abort: () => file.close()
    },
    onWritten: () => wake?.()
  });
  receiver.result.then(() => wake?.());
  const expected = createHash('sha256');
  for (let offset = 0; offset < size; offset += STREAM_CHUNK_BYTES) {
    while (!receiver.credit) {
      assert.equal(receiver.phase, 'receiving');
      await new Promise(resolve => { wake = resolve; });
      wake = null;
    }
    const bytes = new Uint8Array(Math.min(STREAM_CHUNK_BYTES,size-offset)).fill((offset / STREAM_CHUNK_BYTES) % 251);
    expected.update(bytes);
    const frame = encodeStreamFrame(1, bytes.buffer);
    assert.ok(receiver.push(decodeStreamFrame(frame, 1)));
    if (offset % (16*1024*1024) === 0) sampleMemory();
    const next = offset + bytes.length;
    if (pauseOffsets.has(next)) {
      const checkpoint = await receiver.pause();
      assert.equal(checkpoint.offset,next);
      assert.equal(checkpoint.prefixSha256,expected.copy().digest('hex'));
      assert.equal(receiver.stats.pendingBytes,0);
      assert.equal(receiver.credit,0);
      checkpoints.push(checkpoint.offset);
      assert.equal(receiver.resume(),true);
    }
  }
  const sha = expected.digest('hex');
  const done = await receiver.finish(sha);
  assert.equal(done.status, 'saved');
  assert.equal(done.written, size);
  assert.ok(done.peakPending <= STREAM_WINDOW_BYTES);
  const actual = createHash('sha256');
  for await (const bytes of createReadStream(path)) actual.update(bytes);
  assert.equal(actual.digest('hex'), sha);
  assert.equal(checkpoints.length,pauseOffsets.size);
  sampleMemory();
  console.log(JSON.stringify({ sizeMiB, bytes:size, peakPending:done.peakPending, writeCalls:done.writeCalls, maxWriteBytes:done.maxWriteBytes,
    stagingCapacityBytes:done.stagingCapacityBytes, stagingOwnedBytes:done.stagingOwnedBytes, checkpoints,
    elapsedMs:Math.round(performance.now()-started),sha256:sha,readback:true,
    sampledRssStartMiB:Math.round(initial.rss/1048576),sampledRssPeakMiB:Math.round(peakRss/1048576),
    sampledArrayBuffersStartMiB:Math.round(initial.arrayBuffers/1048576),
    sampledArrayBuffersPeakMiB:Math.round(peakArrayBuffers/1048576),
    scope:'Node receiver and real file write/readback, no RTC or browser' }));
} finally {
  await file?.close();
  await rm(dir, { recursive: true, force: true });
}
