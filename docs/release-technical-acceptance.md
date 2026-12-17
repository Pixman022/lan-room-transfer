# V1 technical acceptance and remaining evidence

Scope: release preparation and evidence, not a release sign-off. Subsequent UI work (PRs #97–#101 and #105) was delivered after the original technical-only phase; automated layout checks are not operator visual acceptance. QR remains deferred by the user (PR #91); do not include that branch. ICE #6 stays deferred; do not relax current route safety. Production ordinary Receive remains verified Blob + explicit Save, with same-page byte resume for eligible interrupted jobs. Stream receive and coordinated concurrency remain opt-in QA.

## Current release and supporting evidence

The [current evidence summary in the test matrix](test-matrix.md#current-evidence-summary--2026-12-17) is the source of truth for the released commit, CI runs, real-device acceptance and test-only branches. Follow the [release verification checklist](deploy.md#release-verification-checklist) to establish exact served application bytes and endpoint health instead of inferring deployment from GitHub or Render status alone. An app checksum, a browser Save and independent hashing of that saved receipt are separate evidence.

## Historical verified checkpoint — 2026-12-15

- Main `05083791261e887daba60979797c52836dabe05d` ([PR #116](https://github.com/Pixman022/lan-room-transfer/pull/116)), [CI #49453906126](https://github.com/Pixman022/lan-room-transfer/actions/runs/49453906126): four completed successful jobs (249 Node tests, 46 Python tests; Chromium, Firefox and WebKit browser jobs passed). Real-engine synthetic-frame downloads and same-host RTC are not evidence of physical mobile/LAN behavior.
- Render reported matching Live deploy `dep-dcgb30eq1p3s73cpnpeg`, service `lan-room-transfer`, automatic deploy from main, free plan. The service API still reports an empty `healthCheckPath`; the independent public `/health` request could not be verified using the audit web tool. Live status is not a substitute for a configured health probe.
- PRs #113/#115/#116: best-effort foreground Screen Wake Lock; bounded ordinary receive retry only after fresh route verification and safe channel drain/replacement; same-live-page offset negotiation, source-prefix SHA-256 verification and final whole-file integrity. Older peers can require restart; no durable partial-file or background-execution guarantee. Issue [#114](https://github.com/Pixman022/lan-room-transfer/issues/114) remains open for physical screen-lock/recovery and saved-file evidence.
- The remaining open field issues are [#21](https://github.com/Pixman022/lan-room-transfer/issues/21), [#26](https://github.com/Pixman022/lan-room-transfer/issues/26) (same-run receipts), and #114; the only open PR found is deferred QR #91. Do not close or merge these based on automated results.

## Automated technical gate

| Item | Acceptance |
| --- | --- |
| D01 candidate/path safety | Host-type positional filters; selected successful host pair, explicit failed/missing/nonnominated/stale evidence denied, bounded paused rechecks, unsafe relay/srflx/public/mismatched visible subnet denied; approved masked and reciprocal exceptions retained. Actual-controller bytes stop at rejected checkpoint; no partial Save. |
| D02 local signalling | 10 local WebSocket clients, 45 pairs, one complete round of offer/answer and host candidates, 11th member rejected, authenticated replacement at capacity, old generation rejected, reconnect/resume, keepalive and bounded admitted rate counters. |
| D02 state loss | Fresh local service instance cannot restore destroyed in-memory room credentials; same code creates new identity, health endpoint responds. Not a claim about hosted restart latency. |
| D03 regression | Exact-head branch push and PR Python/Node/Chromium/Firefox/WebKit gates; matching main CI and Render Live SHA. Same-host RTC is not physical LAN. |

Record actual CI and deployment evidence at verification; do not infer passes from this checklist.

## Remaining release blockers / physical checks

- A05: Keep actual public `/health` success and the Render service's configured health-check path separate. The older checkpoint reported an empty configuration; a successful request does not prove that the dashboard setting is configured. Do not create a replacement service solely to reconcile that setting. Account for free-instance sleep, restart and in-memory state loss.
- A02: issue #21/#26 same-run physical receipt provenance remains partial. Already matched hashes must not be represented as synchronized browser receipt evidence without confirmation.
- B01/B02: iOS Safari ordinary Save remains unverified for a short nonempty fixture and the 0 B case. Record in-app validation and whether the device actually saved a file separately. Large-file phone memory/thermal limits are still unverified; increase fixture size only when relevant and device resources permit. Independently compare size/SHA-256 when claiming saved-file integrity.
- B03: native external-file picker permission and real same-profile tabs, owner loss/reselection, cancel/disconnect sentinel protection, browser background/lock and cleanup. See stream-field-acceptance.md S01-S07. No automatic disk resume, native permission or mobile success claims.
- B04: do not convert the passed single-file recovery and four-file physical queue checks into lock-screen or background acceptance. For [#114](https://github.com/Pixman022/lan-room-transfer/issues/114), if that scope is reopened, distinguish deliberate OS lock from a network disconnect/timeout; record retained intent, verified reconnect, last confirmed `resumedBytes` and `resumeCount`, and any independent comparison of the actual saved file. A restart, true nonzero-offset continuation and uninterrupted background execution are distinct. Neither same-host RTC nor desktop-engine fixtures close the physical mobile/browser matrix.
- D01: different Wi-Fi, VPN, guest/client-isolation networks. Record whether signalling enters, route is permitted/denied, metadata appears only after verified path and actual bytes are saved if permitted. Masked host and approved reciprocal proof do not guarantee physical LAN. Do not characterize all routed/VPN cases as blocked.
- D02: 3–10 physical devices and actual shared-NAT candidate volume, repeated join/leave, real hosted sleep/restart. Local test proves bounded synthetic signalling workload only. No public stress without approval.
- D03: owner explicitly accepts remaining availability/privacy/compatibility risks or resolves them before V1. Short room code is not authentication; no cloud file relay, no persistent cloud file shelf, no fixed guaranteed file size, no strict LAN-only promise.

## Practical next step

Keep remaining manual checks as explicitly unverified, not as mandatory repetitions of completed acceptance. If a new field claim needs evidence, choose one targeted check with disposable known-hash files, a trusted network and redacted ordinary diagnostics. Previously deferred QR, durable disk resume and native streaming promotion are not required for this documentation closeout. This is an evidence record, not blanket release sign-off.
