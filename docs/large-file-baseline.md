# Large-file baseline (B02)

## Automated baseline

Run `node --test --test-name-pattern="large-file baseline" tests/reconnect.test.mjs` (Node 22). CI also exercises these three cases through its normal Node suite.

| Case | Exact bytes | Expected 16 KiB frames |
| --- | ---: | ---: |
| 33 MiB | 34603008 | 2112 |
| 64 MiB | 67108864 | 4096 |
| 100 MiB | 104857600 | 6400 |

Each deterministic synthetic file is shared and requested through the actual app controller, split by the existing sender, delivered in order by a fake DataChannel, SHA-256 verified by the actual WebCrypto receiver, and independently hashed from the received Blob with Node createHash. The test checks exact byte/frame count, verified Save readiness, and explicit cache release. No production server or network load, no change to maximum file size or route policy.

The `LARGE_FILE_BASELINE` JSON lines in CI contain request-to-verified time, first-to-last-frame time, sender digest and receiver verification durations, sampled Node RSS and ArrayBuffer baseline/max, exact size and digest. Sample every 10 ms and periodically during frame production, with final sample at completion. Metrics include fixture, both endpoints, VM and test overhead, may miss short peaks, are sensitive to GC/previous tests, and must not be interpreted as actual network throughput, browser RAM or post-release OS memory. No timing or memory pass threshold is inferred from this first run.

## Physical acceptance still required

Use two real devices on the same Wi-Fi. Record device/OS/browser version, exact file bytes, start-to-Save-ready time, disk receipt size and independently computed SHA-256. Confirm cancellation, retry, explicit cache release and background behavior. If a platform stalls or shows memory pressure, stop rather than jumping to the next size. Test 33/64/100 MiB first; 500 MiB and 1 GiB remain optional staged cases, not supported-size promises.

## Architecture decision after evidence

The current receiver still builds a whole Blob, and WebCrypto still materializes a whole ArrayBuffer. Sender also computes a whole-file digest. Explicit cache cleanup and dropping redundant chunk references improve lifecycle, not streaming. Evaluate an independently tested incremental SHA-256 implementation (no custom cryptography without review) and user-authorized streaming save with browser capability fallback. Preserve the existing wire checksum, verified download semantics, P2P route checks, cancellation and same-device tabs. No claim of physical LAN proof or browser compatibility from this test.


## Incremental hashing follow-up (B03)

The initial baseline at main `bcdd7e1d` used whole-file WebCrypto and passed [CI 48488080974](https://github.com/Pixman022/lan-room-transfer/actions/runs/48488080974). For 33/64/100 MiB, request-to-verified was 291/450/660 ms; sender digest 99/170/253 ms; receiver verify 88/133/206 ms; sampled RSS baseline/peak was 63.7/346.3, 247.9/446.1, 322/668.8 MiB. These sequential Node measurements are not device benchmarks.

Use the same exact-size tests after the change. Large Blob inputs use pinned js-sha256 1.0.0 incremental SHA-256 with at most 1 MiB per application-level read; small Blobs (<=8 MiB) and already materialized ArrayBuffers keep native WebCrypto. Digest format and peer protocol unchanged. Read errors or unavailable module fail closed; no automatic whole-file fallback on large inputs. The receive buffer still holds the full file. The new digest is still a separate pass after transfer, and obsolete work is ignored by the existing lifecycle guard, not forcibly aborted. No streaming-to-disk claim.


## One-pass sender and cooperative verification cancellation

PR #82 incremental-hashing baseline (push CI 48488806022) measured 33/64/100 MiB request-to-verified 808/1511/2324 ms, sampled process RSS peaks 205.3/281.4/437.4 MiB. Independent PR CI 48488835333 measured 1319/2434/3771 ms and peaks 192.2/308.3/442.2 MiB. These variations illustrate why these results are not device performance guarantees.

For larger files, update the same pinned SHA-256 implementation on each outgoing 16 KiB buffer before it is sent. Require exact chunk length, current peer and existing path verification; final hash represents the transmitted bytes. No second whole-source checksum pass. Receiver continues to independently verify the actual assembled Blob using bounded reads, with cooperative cancellation on the existing receive-attempt guard. Small files retain WebCrypto. A read or native digest already in flight is not forcibly aborted. Add baseline assertions for one source read per frame, exactly the file's bytes read, no second pass, independent hash equality and cleanup. Sender digest timings now measure summed update/finalize CPU wall time overlapping transmission rather than a separate post-send pass; add last-frame-to-verified timing. No physical RAM, throughput or streaming-to-disk guarantee.


## One-pass receiver checksum

PR #83 was verified on main 03d323db (CI 48490105902, Render dep-dcd4ljnlk1mc73d4cimg Live). For files above 8 MiB the receiver initializes its own incremental SHA-256 state synchronously at file-start, updates it exactly once per accepted binary buffer, then compares the final digest before allocating a verified Blob. No second Blob hash pass. The vendor module is statically loaded from the same origin so initialization cannot race binary events; the upstream source and CSP are unchanged. Cancellation, failure, signal recovery and room exit discard hash state; retry starts at byte zero. Small files retain the existing native path and stale-verification guard. Baseline asserts both endpoints hash exactly the received/transmitted bytes and measures last-frame-to-verified time. Sender/receiverDigestMs now measure summed synchronous update/finalization timings during transfer; compare end-to-end time cautiously. Added real Chromium synthetic-frame receiver Save and bad digest regression, not physical WebRTC transfer. Whole-file receive buffering and manual Save remain; no disk-streaming claim.
