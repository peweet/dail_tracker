---
status: ACTIVE
domain: infra
updated: 2026-12-16
read_when: locating any public Dáil Tracker orientation brain, dataset manifest, source registry, schema, data-grain rule, or research doc
---

# Dáil Tracker Metadata Index

Single public front door to every authoritative metadata, manifest, schema, provenance, and navigation file in the public Dáil Tracker repository. Authoritative files stay at their tool-pinned paths and are indexed here so humans and agents do not hunt across directories.

## 1. Orientation brain & manifest authority

| Role | Canonical path | Verification / notes |
| --- | --- | --- |
| Compact orientation brain (`<= 1,024` tokens) | [doc/PUBLIC_BRAIN.md](doc/PUBLIC_BRAIN.md) | `python tools/public_brain.py --check` |
| Machine-checked manifest registry | [data/_meta/PUBLIC_MANIFEST.json](data/_meta/PUBLIC_MANIFEST.json) | Schema `dail-public-brain/1` |
| Orientation brain verifier | [tools/public_brain.py](tools/public_brain.py) | Enforces token ceiling, zero broken links, zero rule-dump chatter |
| Repository harness & coding contract | [AGENTS.md](AGENTS.md) | Git ownership, provenance invariants, TDD protocol |
| Public documentation index | [doc/INDEX.md](doc/INDEX.md) | `python tools/build_doc_index.py --check` |

## 2. Source registries, dataset manifests & extraction wiring

| Role | Canonical path | Verification / notes |
| --- | --- | --- |
| Dataset & parquet runtime manifest | [manifest.py](manifest.py) | Canonical dataset paths and loader wiring |
| Generated source registry | [data/_meta/source_registry.generated.json](data/_meta/source_registry.generated.json) | Machine-generated registry of public civic extractors |
| Source catalogue & upstream inventory | [doc/SOURCES.md](doc/SOURCES.md) | Upstream portals, licences, and dataset provenance |
| Live vs experimental extractor map | [doc/SANDBOX_MAP.md](doc/SANDBOX_MAP.md) | Declares which extractors are live vs `pipeline_sandbox/` |
| Source cadence procedure | [doc/SOURCE_CADENCE_PROCEDURE.md](doc/SOURCE_CADENCE_PROCEDURE.md) | Refresh cadence rules and monitoring windows |
| Source confidence & grading system | [doc/SOURCE_CONFIDENCE_SYSTEM.md](doc/SOURCE_CONFIDENCE_SYSTEM.md) | Evidence grading and reliability boundaries |
| Source recovery runbook | [doc/SOURCE_RECOVERY_RUNBOOK.md](doc/SOURCE_RECOVERY_RUNBOOK.md) | Recovery steps for upstream schema/endpoint breaks |

## 3. Schemas, data grains, joins & quality metadata

| Role | Canonical path | Verification / notes |
| --- | --- | --- |
| Money & dataset grain rules | [doc/DATA_GRAINS.md](doc/DATA_GRAINS.md) | Prevents invalid summing across incompatible financial stages |
| Cross-dataset join map | [doc/JOIN_MAP.md](doc/JOIN_MAP.md) | Authoritative join keys and entity linkage contracts |
| Known data limitations | [doc/DATA_LIMITATIONS.md](doc/DATA_LIMITATIONS.md) | Coverage caveats and boundary conditions |
| Public payments fact schema | [doc/PUBLIC_PAYMENTS_FACT_SCHEMA.md](doc/PUBLIC_PAYMENTS_FACT_SCHEMA.md) | Fact table column definitions and units |
| Fact contracts & grain tables | [data/_meta/fact_contracts.yaml](data/_meta/fact_contracts.yaml), [data/_meta/fact_grain.csv](data/_meta/fact_grain.csv) | Machine-checked fact contracts and grain declarations |
| Gold quality & freshness telemetry | [data/_meta/gold_quality.json](data/_meta/gold_quality.json), [data/_meta/freshness.json](data/_meta/freshness.json) | Automated gold-table quality & freshness baselines |
| JSON Schemas (Oireachtas entities) | [debates.json](services/schemas/debates.json), [legislation.json](services/schemas/legislation.json), [members.json](services/schemas/members.json), [questions.json](services/schemas/questions.json), [votes.json](services/schemas/votes.json) | Native JSON Schema contracts under `services/schemas/` |

## 4. Competitive landscape, navigation & engineering memory

| Role | Canonical path | Verification / notes |
| --- | --- | --- |
| Public civic-data competitor landscape | [doc/COMPETITOR_LANDSCAPE.md](doc/COMPETITOR_LANDSCAPE.md) | Public civic/procurement benchmarking |
| Commercialisation notes | [doc/COMMERCIALISATION_PLAN.md](doc/COMMERCIALISATION_PLAN.md) | Public product sustainability notes |
| UI navigation graph | [doc/NAVIGATION_GRAPH.md](doc/NAVIGATION_GRAPH.md) | Checked by `test/tools/test_nav_graph.py` |
| Engineering memory cards | [memory/README.md](memory/README.md) | Checked-in engineering lessons and platform gotchas |
| Refactor ledger | [tools/refactor_ledger.jsonl](tools/refactor_ledger.jsonl) | Append-only record of structural refactors |
| MCP navigation guide | [mcp_server/AGENTS.md](mcp_server/AGENTS.md) | Bounded symbol/SQL/doc navigation surface |
