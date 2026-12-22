// Opt-in local disk probe. No network, browser picker or production destination.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, open, rm } from 'node:fs/promises';
import { createReadStream } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createStreamReceiver } from '../public/stream-receive.js';
import { STREAM_WINDOW_BYTES, STREAM_CHUNK_BYTES, encodeStreamFrame, decodeStreamFrame } from '../public/stream-protocol.js';

const sizeMiB = Number(process.argv[2]);
assert.ok([100, 500, 1024].includes(sizeMiB), 'Choose 100, 500 or 1024 MiB');
const size = sizeMiB * 1024 * 1024;
const dir = await mkdtemp(join(tmpdir(), 'samewave-probe-'));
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
    const bytes = new Uint8Array(STREAM_CHUNK_BYTES).fill((offset / STREAM_CHUNK_BYTES) % 251);
    expected.update(bytes);
    const frame = encodeStreamFrame(1, bytes.buffer);
    assert.ok(receiver.push(decodeStreamFrame(frame, 1)));
  }
  const sha = expected.digest('hex');
  const done = await receiver.finish(sha);
  assert.equal(done.status, 'saved');
  assert.equal(done.written, size);
  assert.ok(done.peakPending <= STREAM_WINDOW_BYTES);
  const actual = createHash('sha256');
  for await (const bytes of createReadStream(path)) actual.update(bytes);
  assert.equal(actual.digest('hex'), sha);
  console.log(JSON.stringify({ sizeMiB, peakPending: done.peakPending, readback: true }));
} finally {
  await file?.close();
  await rm(dir, { recursive: true, force: true });
}
