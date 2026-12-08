# Harness benchmarks

Four local workloads exercise the production pydis plugins with scripted model output. The suite verifies behavior before measuring fresh processes.

[Current results and raw samples](results/current/README.md)

| Workload | Timed work |
| --- | --- |
| Request history | 40 model requests over an 800-turn history; final flush included, initial restore excluded. |
| Cold continuation | Restore the history, run 20 turns with 40 model requests and 160 tool calls, then flush. |
| Subagent catalog | First and repeated snapshot reads that discover 16 inactive children. |
| SDK session | Boot a subprocess, run 100 turns with 200 model requests and 800 real file views, then shut down. |

## Run

Install the repository with Python 3.11+ and Rust (`pip install -e .`). The chart labels the pinned TypeScript harness built on Cordis as **Cordis (TypeScript)** and this package as **pydis (Python)**. These are harness workloads, not standalone Cordis core benchmarks. The suite uses the reference to check the shared workload. The reference checkout must be clean at `2e39e70496aa02986ca6a820c5d497e816b69d7e`, with its original benchmark and production library builds present.

On macOS ARM64, `python benchmarks/harness/prepare.py` prepares the reference build and its pinned Node runtime. An existing clean build can be reused.

```sh
python benchmarks/harness/run.py \
  --source benchmarks/harness/upstream \
  --node benchmarks/harness/runtime/node-v26.12.1-darwin-arm64/bin/node \
  --output benchmarks/results/continuation \
  --samples 5

python benchmarks/harness/profile.py \
  --source benchmarks/harness/upstream \
  --node benchmarks/harness/runtime/node-v26.12.1-darwin-arm64/bin/node \
  --output benchmarks/results/sdk \
  --samples 5
```

Run from the repository root, with other benchmarks and builds stopped. Output directories must not already exist. `--scenarios` selects individual continuation/catalog workloads. No paid model or inference calls are made.

## What is checked

- Every actual model request: ordered conversation contents, model, system prompt and complete tool declarations.
- Stored stream chunks, tool call/result links, tool output and final responses.
- Queue admission identities and effective request configuration. The reference header/context pair is checked before normalization to pydis request/config; unexpected fields reject.
- All 17 catalog logs, including metadata, explicit parent/child sources and first/repeated projections.
- Fresh-process reloads and exact persisted event prefixes. The reference's extra resume marker is checked explicitly.
- Every SDK event notification, status transition and real file-view result.

pydis uses `Durability`, `SessionSnapshots`, `Subagents` and the required `pydis.codec` extension. Its catalog projections are `subagents.list`, `subagents.identity` and `subagents.timing`. Mutation tests ensure the verification gates reject missing records, changed schemas, broken identities and corrupt logs.

## Measurement boundaries

The runners alternate runtime order and retain every sample. Verification runs once per workload/runtime before timing; verification observers and hashes are absent from timed runs. Fixture generation, seeding, directory copies, setup and teardown are outside continuation timings. Final flush is inside. Catalog timings include both reads and revision checks. Cold means a fresh process, not an empty OS file cache.

Continuation CPU covers the same interval as wall time. Its peak RSS covers the whole child process. SDK CPU covers the client/runtime process tree lifetime; SDK RSS is the largest individual process high-water mark, not a simultaneous memory sum. Stored-byte counts include all session files.

The output contains raw samples, verification results, summaries, and provenance: source/runtime versions, input hashes, native binary hashes and hardware specifications. Metadata uses checkout-relative artifact paths and package names/versions, without local install paths or package-index URLs. Large generated histories and witnesses remain under ignored `benchmarks/results/`; the published result set keeps the information needed to review and reproduce the measurements.

## Scope

These are synthetic local workloads, not model latency, server capacity or complete SDK parity. The pydis SDK adapter is benchmark-only and implements the exercised regular-file view operation. The reference installs additional services, including retry/compaction, token metering, auth, PTY, image and inventory support. Those features are not exercised here, but their orchestration can affect timing.

Queue vocabulary, initial setup order, model-selection events and request configuration formats differ. The verifier checks the corresponding logical contents explicitly. Both implementations flush checksummed Zstandard logs; compression levels, storage mechanics and locking differ. pydis uses level 2 for batches of at least 256 KiB and level 13 otherwise; the reference uses level 3. pydis assumes a single writer per path.
