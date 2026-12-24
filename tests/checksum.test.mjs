import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { sha256Hex, isSha256Hex, verifySha256, createIncrementalSha256, snapshotSha256Hex } from '../public/checksum.js';

test('SHA-256 matches known bytes, Blob, and empty file', async () => {
  const hello = '2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824';
  assert.equal(await sha256Hex(new TextEncoder().encode('hello').buffer), hello);
  assert.equal(await sha256Hex(new Blob(['hello'])), hello);
  assert.equal(await sha256Hex(new Blob([])),
    'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855');
});

test('SHA-256 accepts only lowercase 64-character digest tokens', () => {
  assert.equal(isSha256Hex('f'.repeat(64)), true);
  assert.equal(isSha256Hex('F'.repeat(64)), false);
  assert.equal(isSha256Hex('g'.repeat(64)), false);
  assert.equal(isSha256Hex('a'.repeat(63)), false);
  assert.equal(isSha256Hex(null), false);
});

test('checksum rejects changed payload, mismatched and malformed hash', async () => {
  const original = new Blob(['hello']);
  const expected = await sha256Hex(original);
  assert.equal(await verifySha256(original, expected), true);
  assert.equal(await verifySha256(new Blob(['HELLO']), expected), false);
  assert.equal(await verifySha256(original, '0'.repeat(64)), false);
  assert.equal(await verifySha256(original, 'not-a-hash'), false);
});

test('large Blob hashes in bounded slices, including a non-aligned tail', async () => {
  const MiB = 1024 * 1024;
  const bytes = new Uint8Array(8 * MiB + 19);
  for (let i = 0; i < bytes.length; i++) bytes[i] = (i * 31 + Math.floor(i / 251)) % 256;
  const expected = createHash('sha256').update(bytes).digest('hex');
  const blob = new Blob([bytes]);
  const ranges = [];
  const bounded = {
    size: blob.size,
    arrayBuffer() { throw new Error('large whole-file read forbidden'); },
    slice(start, end) {
      ranges.push([start, end]);
      assert.ok(end - start <= MiB);
      return blob.slice(start, end);
    },
  };
  assert.equal(await sha256Hex(bounded), expected);
  assert.equal(ranges.length, 9);
  assert.deepEqual(ranges, Array.from({length:9}, (_,i) => [i * MiB, Math.min((i+1)*MiB, bytes.length)]));
  assert.equal(await verifySha256(bounded, expected), true);
  bytes[bytes.length - 1] ^= 1;
  assert.equal(await verifySha256(new Blob([bytes]), expected), false);
});

test('large slice read errors and short reads fail without whole-file fallback', async () => {
  let wholeReads = 0;
  const large = {
    size: 9 * 1024 * 1024,
    arrayBuffer() { wholeReads++; throw Error('unexpected whole-file fallback'); },
    slice() { return { async arrayBuffer() { throw Error('read failed'); } }; },
  };
  await assert.rejects(sha256Hex(large), /read failed/);
  large.slice = () => new Blob([new Uint8Array(1)]);
  await assert.rejects(verifySha256(large, 'a'.repeat(64)), /slice length mismatch/);
  assert.equal(await verifySha256(large, 'invalid'), false);
  assert.equal(wholeReads, 0);
});

test('8 MiB threshold retains native small-Blob path; already allocated buffers work', async () => {
  const bytes = new Uint8Array(8 * 1024 * 1024).fill(17);
  const blob = new Blob([bytes]);
  const nativeOnly = {
    size: blob.size,
    arrayBuffer: () => blob.arrayBuffer(),
    slice() { throw Error('small Blob should use WebCrypto'); },
  };
  const expected = createHash('sha256').update(bytes).digest('hex');
  assert.equal(await sha256Hex(nativeOnly), expected);
  assert.equal(await sha256Hex(bytes.buffer), expected);
});

test('incremental SHA-256 across transport-size chunks matches independent digest', async () => {
  const bytes = new Uint8Array(16384 * 3 + 19);
  for (let i=0;i<bytes.length;i++) bytes[i]=(i*13+Math.floor(i/251))%256;
  const hash=await createIncrementalSha256();
  for(let offset=0;offset<bytes.length;offset+=16384) hash.update(bytes.subarray(offset,offset+16384));
  assert.equal(hash.hex(),createHash('sha256').update(bytes).digest('hex'));
});

test('obsolete large verification stops after its pending slice settles', async () => {
  const MiB=1024*1024;
  let current=true, release, reads=0;
  const large={
    size:9*MiB,
    arrayBuffer(){throw Error('whole read forbidden');},
    slice(){reads++;return {arrayBuffer:()=>new Promise(resolve=>{release=resolve;})};}
  };
  const pending=verifySha256(large,'a'.repeat(64),()=>current);
  const rejection=assert.rejects(pending,/SHA-256 cancelled/);
  while(!release) await new Promise(resolve=>setImmediate(resolve));
  current=false;
  release(new ArrayBuffer(MiB));
  await rejection;
  assert.equal(reads,1,'no second slice after cancellation');
  await assert.rejects(sha256Hex(large,()=>false),/SHA-256 cancelled/);
  assert.equal(reads,1,'already obsolete checks must not read at all');
});

test('obsolete native verification does not start a digest after its read settles', async () => {
  let current=true, release;
  const small={size:5,arrayBuffer:()=>new Promise(resolve=>{release=resolve;})};
  const pending=sha256Hex(small,()=>current);
  const rejected=assert.rejects(pending,/SHA-256 cancelled/);
  current=false;
  release(new ArrayBuffer(5));
  await rejected;
});

test('incremental SHA-256 checkpoints are independent, including empty and partial blocks', () => {
  const bytes = new Uint8Array(17001).map((_,i)=>i%251);
  for (const offset of [0,1,55,56,63,64,65,16384,17001]) {
    const hash = createIncrementalSha256();
    if (offset) hash.update(bytes.subarray(0,offset));
    const expected = createHash('sha256').update(bytes.subarray(0,offset)).digest('hex');
    assert.equal(snapshotSha256Hex(hash),expected);
    assert.equal(snapshotSha256Hex(hash),expected);
    hash.update(bytes.subarray(offset));
    assert.equal(hash.hex(),createHash('sha256').update(bytes).digest('hex'));
  }
});
