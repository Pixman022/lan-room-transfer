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
