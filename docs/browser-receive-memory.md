# Browser memory comparison for ordinary Receive and Save

Evidence only. Does not modify Samewave's product files, deployment, route checks, or normal fallback. The benchmark is opt-in and uses a local loopback server only.

## Reproduction

The benchmark expects Linux /proc PSS access, Python with this project's requirements and Playwright Chromium, and `git` worktrees at the two exact revisions. No existing file is overwritten. At least 1 GiB of free temporary storage and adequate browser process memory are prudent; run one comparison at a time. `CHROMIUM_BINARY` can select a known local Chromium. From a checkout of this branch:

```sh
ROOT="$(mktemp -d)"
git worktree add --detach "$ROOT/before" a027e758fcbcafb25b1b79a96f28bc2fd3e48bdd
git worktree add --detach "$ROOT/after" 12c34dc14fbea8d5271711358997d54e6ccf7969
python -m pip install -r requirements.txt "playwright>=1.55,<2"
python -m playwright install chromium
python -u tests/browser_pss_benchmark.py --synthetic "$ROOT/before" "$ROOT/after"
git worktree remove "$ROOT/before"
git worktree remove "$ROOT/after"
rmdir "$ROOT"
```

Omit `--synthetic` for a separate local native WebRTC trial. Default mode requires verified/open native channels on both endpoints before a payload request. A blocked path prints structured evidence and exits 2; it does not fall back to synthetic mode or relax the gate. Both modes capture whole-Chromium process-tree PSS, not summed RSS, and compare the actual downloaded file's length and independently calculated SHA-256. Profile `blob_storage` observations are limited to files visible there; zero does not exclude OS page cache or other temporary storage.

## 100 MiB + 19 byte local evidence

Linux headless Chromium 131.0.6778.0; six fresh launches, alternating the trial order. Synthetic pre-admitted peer/frames drove the real ordinary Receive, Blob and Save logic. All six actual browser downloads were 104,857,619 bytes and had SHA-256 `9495ce5c33b56b0da7975b71a6f1bca00ab725e48519a0e00eb91902dcb9dde3`.

| Measure | #141 baseline | #142 candidate |
| --- | ---: | ---: |
| Before receive, median PSS | 226.73 MiB | 226.32 MiB |
| Receive, median of sampled peaks | 450.19 MiB | 382.55 MiB |
| Receive, range of sampled peaks | 447.33–452.37 MiB | 382.15–385.47 MiB |
| Receive, median of within-trial sample medians | 293.93 MiB | 330.24 MiB |
| After verify/before save, median retained PSS | 442.40 MiB | 381.23 MiB |

The sampled whole-browser receive peak fell 67.64 MiB (15.0%). This does not mean memory was lower at every instant, and ordinary mode still retains complete verified files until released. No disk allocation was observed under the sampled profile `blob_storage` paths, which is not a whole-system disk or page-cache measurement. The ~75 ms polling cadence can miss short transients. Do not infer throughput, a supported file-size ceiling, mobile memory, or multi-file retention from this benchmark.

The separate native baseline run connected both signaling sockets but could not establish a verified direct path; no payload was requested, and no native memory result is claimed. The fixture contains no user file. The numbers above are not the Node process RSS results in [large-file-memory.md](large-file-memory.md).

## 100 MiB + 19 byte native WebRTC A/B in GitHub Actions

[Exact benchmark job](https://github.com/Pixman022/lan-room-transfer/actions/runs/51007195817/job/157474229583), branch-only workflow at `03aa920ab1e7c6bea24b20f692c9994cf2fe3739`. Linux Chromium 161.0.8219.4; each pinned revision used three fresh browser launches, alternating trial order. Each trial included the sender and receiver in separate contexts in the same browser process tree. The full pairing, Receive and Save flow used both endpoints' original strict native path checks. Both endpoints reported `masked-host-p2p` in each trial. All six actual browser saves matched the byte length and independent SHA-256 listed above.

| Measure | #141 baseline | #142 candidate |
| --- | ---: | ---: |
| Before receive, median PSS | 323.00 MiB | 321.87 MiB |
| Receive, median of sampled peaks | 542.73 MiB | 465.80 MiB |
| Receive, range of sampled peaks | 538.22–562.70 MiB | 463.20–485.07 MiB |
| Receive, median of within-trial sample medians | 354.92 MiB | 356.18 MiB |
| After verify/before save, median retained PSS | 542.72 MiB | 458.57 MiB |

The sampled whole-browser receive peak fell 76.93 MiB (14.2%) in this native loopback comparison. This corroborates the earlier synthetic result in direction, not a percentage that applies to every browser or file. Mid-receive medians were similar, and this run does not show a speed improvement, a mobile memory limit, physical LAN or screen-lock behavior, a 500 MiB native result, or simultaneous retained multi-file behavior. It does not change any deployed service. The 100 MiB Node RSS, synthetic browser PSS, and native browser PSS measurements are distinct.
