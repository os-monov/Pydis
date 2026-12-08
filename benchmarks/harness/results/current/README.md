# pydis benchmark results

Measured December 8, 2026. Five fresh-process samples per workload, with pydis and the pinned reference alternating order. All four verification gates and fresh-process reload checks passed before timing.

## Wall time

| Workload | Cordis (TypeScript) | pydis (Python) |
| --- | ---: | ---: |
| Request history | 61.77 ms | 60.77 ms |
| Cold continuation | 185.22 ms | 218.67 ms |
| Subagent discovery | 11.13 ms | 1.82 ms |
| SDK session | 7,041.26 ms | 993.22 ms |

The chart shows medians with min–max error bars. pydis has lower medians for request history, discovery and the SDK workload in this run; Cordis has a lower median for cold continuation. All samples and full ranges are retained in the linked evidence. These results do not establish a general performance advantage or production capacity.

## Environment

- Apple M4, 10 CPU cores, 24 GiB RAM.
- `macOS-15.2-arm64-arm-64bit`.
- Python 3.13.11, Node v26.12.1.
- pydis 0.3.3 source checkout; required Rust/PyO3 codec, interpreted Python plugins.
- Source and native binary hashes are recorded in the metadata files. Published paths are relative to their source checkout; package lists retain names and versions only. Unrelated machine power settings are omitted. No Cython modules were loaded.

## Workloads

- **Request history:** 40 requests over an 800-turn history. Restore is outside timing; final flush is inside.
- **Cold continuation:** restore, 20 turns, 40 model requests, 160 tool calls and final flush.
- **Subagent discovery:** first and repeated immutable snapshot reads for 16 inactive children; all 17 saved logs are verified outside timing.
- **SDK session:** subprocess boot, 100 turns, 200 model requests, 800 real local file views and shutdown.

Model responses are scripted. These measurements capture the exercised harness work, not network/model latency. Cold runs use new processes but allow OS file caches. Storage, compression, schemas and installed services differ between implementations; see the [methodology and limits](../../README.md).

## Evidence

- Continuation and catalog: [samples](continuation-samples.jsonl), [summary](continuation-summary.json), [verification](continuation-verification.json), [environment and hashes](continuation-metadata.json).
- SDK: [samples](sdk-samples.jsonl), [summary](sdk-summary.json), [verification](sdk-verification.json), [environment and hashes](sdk-metadata.json).

Reproduce the runs with the [suite instructions](../../README.md). Regenerate the README PNG/SVG with `python tools/render_performance.py` from the repository root (requires matplotlib).
