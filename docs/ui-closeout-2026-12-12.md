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
- [ ] Pass CI and visually review mobile, desktop, both themes and languages.
- Review legacy automatic names separately; do not overwrite custom names without a defined migration rule.

## Stage 4 — release acceptance
- Chinese/English, light/dark, ordinary and 320px screens, 4–16 character codes, multiple devices and multiple files.
- Pass CI; inspect screenshots and verify real device/browser behavior. Preserve explicit technical/security limitations in project documentation.
- Deploy each accepted increment, verify the exact deployed commit, and report unverified items honestly.
