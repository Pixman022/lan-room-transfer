# V1 technical acceptance and remaining evidence

Scope: technical-only preparation. User has postponed further UI design/visual acceptance and QR (PR #91); do not include that branch. ICE #6 stays deferred. Production ordinary Receive remains verified Blob + explicit Save. Stream receive and coordinated concurrency remain opt-in QA.

## Automated technical gate

| Item | Acceptance |
| --- | --- |
| D01 candidate/path safety | Host-type positional filters; selected successful host pair, explicit failed/missing/nonnominated/stale evidence denied, bounded paused rechecks, unsafe relay/srflx/public/mismatched visible subnet denied; approved masked and reciprocal exceptions retained. Actual-controller bytes stop at rejected checkpoint; no partial Save. |
| D02 local signalling | 10 local WebSocket clients, 45 pairs, one complete round of offer/answer and host candidates, 11th member rejected, authenticated replacement at capacity, old generation rejected, reconnect/resume, keepalive and bounded admitted rate counters. |
| D02 state loss | Fresh local service instance cannot restore destroyed in-memory room credentials; same code creates new identity, health endpoint responds. Not a claim about hosted restart latency. |
| D03 regression | Exact-head branch push and PR Python/Node/Chromium/Firefox/WebKit gates; matching main CI and Render Live SHA. Same-host RTC is not physical LAN. |

Record actual CI and deployment evidence at verification; do not infer passes from this checklist.

## Remaining release blockers / physical checks

- A05: Render service healthCheckPath must be /health (currently empty); service owner must set it in dashboard. Do not create replacement service. Confirm HTTP response and matching deployed commit. Free instance sleep, restart and in-memory state loss must be acceptable for intended use.
- A02: issue #21/#26 same-run physical receipt provenance remains partial. Already matched hashes must not be represented as synchronized browser receipt evidence without confirmation.
- B01/B02: affected physical browser empty-file Save and 100 MiB / 500 MiB / 1 GiB real-device tests (only when device/disk resources permit). Independently compare source and saved sizes/SHA-256.
- B03: native external-file picker permission and real same-profile tabs, owner loss/reselection, cancel/disconnect sentinel protection, browser background/lock and cleanup. See stream-field-acceptance.md S01-S07. No automatic disk resume, native permission or mobile success claims.
- B04: physical Android Chrome/Firefox, iOS Safari and desktop matrix, Wi-Fi handover and lock/background. Automated desktop engines and same-host RTC are useful but separate evidence.
- D01: different Wi-Fi, VPN, guest/client-isolation networks. Record whether signalling enters, route is permitted/denied, metadata appears only after verified path and actual bytes are saved if permitted. Masked host and approved reciprocal proof do not guarantee physical LAN. Do not characterize all routed/VPN cases as blocked.
- D02: 3–10 physical devices and actual shared-NAT candidate volume, repeated join/leave, real hosted sleep/restart. Local test proves bounded synthetic signalling workload only. No public stress without approval.
- D03: owner explicitly accepts remaining availability/privacy/compatibility risks or resolves them before V1. Short room code is not authentication; no cloud file relay, no persistent cloud file shelf, no fixed guaranteed file size, no strict LAN-only promise.

## Practical next step

Once technical CI/deploy gates pass, list the remaining manual tests as open rather than continuing feature churn. Prepare physical acceptance using disposable known-hash files, trusted network and redacted ordinary diagnostics. Keep UI frozen until the user explicitly starts visual optimization; do not treat this document as a release sign-off.
