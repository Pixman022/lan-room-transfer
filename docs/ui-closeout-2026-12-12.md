# Samewave UI closeout plan (2026-12-12)

Baseline: 00f6c8010d130efe5b7f9e72fa7f9bab798f01c3. Keep the reviewed planet theme, desktop device/file columns, safety guidance and the current transfer/security protocol.

## Stage 1 — responsive layout and readability
- [x] Fit long and alphabetic pairing codes in the home input.
- [x] Preserve centered pairing code; use a two-row toolbar on narrow screens or longer codes to keep device identity readable.
- [x] Move transient toasts clear of the safety footer.
- [x] Increase light-mode muted text contrast.
- [x] Pass browser and controller regression tests; visually inspect generated screenshots before deployment acceptance (PR #98, live commit 6f96a89).

## Stage 2 — product usability
- [x] Clarify own shares versus incoming shares, and connection/empty states.
- [x] Make touch upload guidance appropriate for touchscreens.
- [x] Keep diagnostics useful but visually secondary. Prioritize Save; keep cache/record actions secondary.
- [x] Pass browser and controller regressions, including coarse-pointer and failed-connection presentation (PR #99, live commit a4695b43).

## Stage 3 — component consistency
- [x] Standardize file icons, file action alignment and button heights; keep the existing rounded line style.
- [x] Increase narrow-screen controls to 44px targets and use the two-row pairing toolbar on phones to preserve device identity and pairing-code readability.
- [x] Add visible keyboard focus, localized accessible progress and distinct saved/failed presentation without changing transfer logic.
- [x] Pass CI and inspect generated desktop/mobile screenshots (PR #100; main commit `dd8d52d1`, CI #49063587254). The full locale/theme combination matrix is extended in Stage 4.
- [x] Review legacy automatic names: preserve valid saved Color + Animal names because they may have been user-selected; new installations receive Color + Space names. No destructive migration.

## Stage 4 — release acceptance (2026-12-13)

### Verified release baseline

- [x] [PR #100](https://github.com/Pixman022/lan-room-transfer/pull/100) merged as `dd8d52d12d6695c3dc324ff96028552ac7663894`. Render deploy `dep-dcf1c52fngtc73esng2g` reported Live at that exact commit.
- [x] [Merged-main CI #49063587254](https://github.com/Pixman022/lan-room-transfer/actions/runs/49063587254): all four jobs passed (46 Python tests, 189 JavaScript tests, Chromium UI, Firefox and WebKit compatibility).
- [x] Inspect all 13 screenshots from the main CI artifact, including 320px/390px mobile touch layouts, desktop, file queue, and English dark-theme room states. No obvious clipping found in the inspected screenshots.
- [x] Verify automated file sharing, late-join catalog sync, withdrawal, receive queue, rename, ordinary Save including zero-byte files in Chromium, and native RTC framed-byte transfer on the same host. These are not proof of separate physical-device behavior.
- [x] Add layout coverage for all four Chinese/English and light/dark combinations on desktop, mobile and narrow-mobile home and room views; keep 4–16 character pairing codes readable. New branch tests must pass before acceptance.
- [ ] Pass CI for the added combination tests, merge and verify the resulting deployment.

### Remaining field acceptance — UI scope

Use harmless test files on trusted devices and the exact live version. Existing accepted R05/R06 and T01–T05 results remain valid historical evidence; do not repeat full suites without a regression.

| ID | Physical check | Expected outcome |
| --- | --- | --- |
| UI-F01 | Open on desktop and phone; switch language and theme on each | Controls, labels, pairing code, footer and text remain readable; no horizontal scrolling or overlap |
| UI-F02 | Enter alone, then enter on the other device using the same code or invite link | Waiting and verified direct-connection states are distinct; sharing is available only on the appropriate verified route |
| UI-F03 | Share two harmless small files; receive/save on the other device; remove a shared file | Clear own/remote sections, visible progress and save action, correct saved filenames and contents, independent withdrawal |
| UI-F04 | Check a failed or interrupted connection when encountered | No false ready/saved indication; clear recovery/retry information; collect ordinary redacted diagnostics only if needed |

- [ ] Record real device/browser UI results. CI screenshots and same-host browser runs cannot replace this gate.
- [ ] Keep outstanding technical evidence separate: saved-receipt provenance (#21/#26), affected-platform zero-byte Save, larger physical transfers and restricted-network verification remain governed by [test-matrix.md](test-matrix.md). ICE #6 is deferred; no route or signalling changes in this UI closeout.

No production-readiness or absolute LAN-only guarantee is claimed.
