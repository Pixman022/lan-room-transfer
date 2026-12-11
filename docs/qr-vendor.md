# Room QR encoder provenance

Vendored unchanged from [kazuhikoarase/qrcode-generator](https://github.com/kazuhikoarase/qrcode-generator/tree/js2.0.4), release tag `js2.0.4` (MIT). Exact upstream Git blob SHA-1s:
- `js/dist/qrcode.mjs`: `444522524987df3a4e37c2a5150dc5c8a052bd44`
- `LICENSE`: `150770c0fc2994865ccdbef6662735cc083e780d`

Files are copied verbatim to public/vendor/qrcode-generator/ and byte identity is checked by a Node test. This is dependency provenance, not a security audit. Review before updating the pinned blobs. Only the module and license are served by explicit same-origin allowlist; no CDN, package installer or CSP relaxation at runtime. Lazy import on explicit QR open. The encoder emits a local black/white GIF data URL with M error correction and a four-module quiet zone; ASCII invitation link only. No camera access is requested. Chromium smoke verifies rendered desktop/mobile QR images with a separately installed ZXing-C++ decoder and Pillow, then opens the decoded invitation and verifies explicit room entry. Those Python packages are CI-only.
