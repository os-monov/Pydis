# Subagent projections

`Subagents` installs three incremental projections. It requires Sessions and
Projection; combine it with SessionSnapshots and persistence for passive reads
of stored histories.

```python
from pydis.plugins import Subagents

builder.plugin(Subagents)
app = await builder.build()
snapshot = await app.sessions.snapshots.get("parent")
children = snapshot.views["subagents.list"]
```

The projections use dotted string keys in `snapshot.views`; these do not create
nested objects. The projections are:

| Key | Value |
| --- | --- |
| `subagents.list` | Child rows in event order: `id`, `createdAt`, `mode`, optional `label`/`name`. |
| `subagents.identity` | Latest valid descriptor's `mode`, optional `label`, and `seq`; otherwise None. |
| `subagents.timing` | `settledMs`, optional active `{since, through}` interval and `lastTurnCompleted`. |

The implementation follows the same names under `pydis/plugins/subagents/`:

| Module | Class | Responsibility |
| --- | --- | --- |
| `service.py` | `Subagents` | Register all three projections. |
| `list.py` | `ListView` | Build `subagents.list`. |
| `identity.py` | `IdentityView` | Build `subagents.identity`. |
| `timing.py` | `TimingView` | Build `subagents.timing`. |
| `events.py` | — | Validate the recorded event vocabulary. |

These are discovery records, not live child handles. The plugin does not create,
run, resume, message, cancel or load child sessions. Parent rows are not checked
against the existence of child files. Snapshots keep the usual immutable-view
and passive-read guarantees. Missing child identity is represented by None.

## Recorded vocabulary

Parent logs contain `subagent/catalog` records. For example, an existing
version-0 benchmark record can be appended as:

```python
parent.append("subagent/catalog", {
    "version": 0,
    "childId": "research",
    "childCreatedAt": 100,
    "mode": "continuable",
    "label": "Research competitors",
})
```

Version 0 supports one-shot/continuable children, version 1 also permits unknown
mode, version 2 describes external children, and version 3 adds a validated name
to continuable/external children. Continuable rows require a label. These schemas
read existing histories; they do not implement the corresponding execution modes.

A child log contains `subagent/descriptor`, with current version 3, provider,
mode (one-shot or continuable), and a required label for continuable children.
Optional continuable configuration fields are agentProvider, agentModel,
agentReasoningEffort, persona, and toolFilter. Descriptor configuration stays in
the event; the identity projection exports only mode, label and sequence.
Unknown integer descriptor versions are retained but clear projected identity.
Malformed known-version payloads reject at the Session append/replay boundary.

`session/end-seed` accepts an empty payload or `{inherited: true}`. It is a
recorded marker; child-list ownership comes from `event.source`:

```python
child = app.sessions.create("child", events=parent.events)
# Copied records retain source == parent.id.
child.append("subagent/catalog", {
    "version": 0, "childId": "grandchild", "childCreatedAt": 200,
    "mode": "one-shot",
})  # Session assigns source == child.id.
```

The list view receives its session's ID through its factory and selects
matching sources. Foreign and unknown sources are excluded, even when interleaved
with local events. There is no `own=True` flag or inherited-count Session API.
For imported records, supply provenance only when it is known; old records with
no source stay readable but cannot appear in a source-filtered child list.

Identity and timing read the whole log;
each descriptor replaces identity and resets timing, allowing the child's own
descriptor to supersede an ancestor's. An active turn at the descriptor boundary
retains its original start. Closed durations are clamped at zero if timestamps
regress; active intervals reflect recorded timestamps, not wall-clock polling.

Python turn-end records may use `status`, while imported records may use
`reason.kind`; timing accepts both. Record schemas are validated eagerly even
without the Subagents plugin installed. Versions are integer-only in pydis.
This plugin does not implement schema migration, checkpointed projections,
lineage traversal or child execution.

## Validation

`tools/subagent_oracle.mjs CHECKOUT OUTPUT` runs the pinned production catalog,
identity and timing folds. `tests/fixtures/subagent-projections.json` records the
source revision, source/dependency hashes, executed bundle hash, and ten cases.
Tests adapt the fixture's known inherited prefix to source IDs, then compare
every intermediate projection result, including inherited entries,
versioned records, identity resets, descriptor timing and clock regression.

The catalog workload verification uses 16 children, 17 persisted logs and 80
inherited turns per child. Its adapter assigns known producer IDs to source-authored
records. Comparison removes only the new envelope field when checking legacy
record hashes; source IDs are checked separately. See the
[benchmark suite](../benchmarks/harness/README.md) for reproduction and results.
