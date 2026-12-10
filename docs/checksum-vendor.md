# Vendored incremental checksum dependency

Upstream [emn178/js-sha256 v1.0.0](https://github.com/emn178/js-sha256/releases/tag/v1.0.0), commit [9a54fb31d4594762987e1b5d175265f6bac921de](https://github.com/emn178/js-sha256/tree/9a54fb31d4594762987e1b5d175265f6bac921de), MIT. This release exposes native ESM source and incremental create/update/hex. Use only the environment-independent core and shared files; no Node-specific code or runtime CDN. Source bytes are copied from the pinned GitHub tree, without algorithm changes. Upstream commit verification is not asserted as a signature audit.

| Local file under public/vendor/js-sha256/ | Upstream file | Upstream git blob SHA |
| --- | --- | --- |
| core.mjs | src/core.mjs | c5db7dc2ebf920ba0ed81cac37f62819d874e994 |
| shared.mjs | src/shared.mjs | 0b20caaebabd1da9cdec5df5534594591ed23a32 |
| LICENSE.txt | LICENSE.txt | b7d785dcab7badbd2842b21ab02f8b557acd09c4 |

The server permits exactly these assets with same-origin CSP, JavaScript MIME for ESM, and no general filesystem exposure. The 8 MiB switch and 1 MiB slice size are conservative initial engineering choices, not empirically optimized device limits. Retain the native path for small files and existing preallocated ArrayBuffers; large file read failures do not fall back to allocating the entire Blob. Run unit, independent digest, actual Chromium module/large Blob and controller baseline tests before merge. Review upstream fixes before updating and compare pinned source/permissions/license again. No dependency is fetched by the app from a third party.

The SHA-256 is an integrity check, not authentication of malicious room members. This selection is not a new cryptography security audit.
