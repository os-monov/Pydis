# pydis workflow

- Spell the project name `pydis`.
- Keep public docs focused on current usage, plugin contributions and measured performance. Do not add delivery checklists, per-PR tracking files or roadmap history.
- Preserve the MIT license and upstream copyright notices. Consolidate attribution in the README and license; retain exact source revisions and hashes in technical evidence.
- Work on local `main`, leaving review changes staged and uncommitted. Preserve unrelated edits. Publish through a separate `codex/` branch and worktree; do not push to remote main or merge without the user's instruction.

## Implementation

- Framework primitives belong in `pydis/core/`, the application wrapper in `pydis/harness/`, and application plugins in `pydis/plugins/`.
- Python owns composition and orchestration. The single required Rust/PyO3 codec is `pydis.codec`, built from `rust/codec/`; do not add decoder fallbacks or backend flags.
- Prefer cohesive, typed objects and idiomatic Python. Reuse existing operations before adding helpers or compatibility wrappers.
- Discuss new abstractions or material contract changes with a compact interface and usage example before implementation. Once agreed, proceed without repeated confirmation.
- Preserve ordering, identity, ownership, lifecycle, cancellation and persistence guarantees. Consult the pinned source when equivalence is uncertain; document intentional Python adaptations.
- Use native Python protocols only where they preserve those guarantees. Cover observable behavior, failures and cleanup with meaningful tests.
- Keep review units small. Run relevant tests and report material limits. Preserve executed differential fixtures and their provenance; do not claim full parity from adapted APIs.

## Releases and evidence

- Use `0.x.y`; bump the patch once per functional PR and the minor for coherent milestones or breaking APIs. Keep `pyproject.toml` and `pydis.__version__` synchronized. Do not publish releases or tags without instruction.
- Keep benchmark claims tied to the measured implementation, equivalent workloads, raw samples and reproducible provenance. Keep profiling separate from timing; no general speedup claims from incomplete comparisons.
- Keep credentials, personal paths, local environment dumps and private scan reports out of tracked files. Published benchmark metadata should use relative artifact paths and package names/versions.
