---
tier: 1
status: LIVE
domain: infra
updated: 2026-12-08
read_when: orienting in an unfamiliar public Dáil Tracker session or checking money-grain and parquet invariants
key: public_brain
---

# Public Dáil Tracker Orientation Brain

Compact (`<= 1,024` tokens) architectural map paired with [PUBLIC_MANIFEST.json](../data/_meta/PUBLIC_MANIFEST.json) and checked by [public_brain.py](../tools/public_brain.py). Counts and dataset schemas live in manifests rather than prose.

## 1. Context Roadmap

- **Root harness:** [AGENTS.md](../AGENTS.md) and [tools/dev.py](../tools/dev.py) — verification profiles, git roots, discovery CLI.
- **Extraction:** `extractors/` and `planning/civic/extractors/` — Polars ETL writing gold parquet via [parquet_io.py](../services/parquet_io.py).
- **SQL views:** `sql_views/` and `test/sql_views/` — registered DuckDB views ([sql_views/AGENTS.md](../sql_views/AGENTS.md)).
- **Core & API:** `dail_tracker_core/` and `api/` — DuckDB connections ([db.py](../dail_tracker_core/db.py)), query modules, routers ([dail_tracker_core/AGENTS.md](../dail_tracker_core/AGENTS.md)).
- **Streamlit UI:** `utility/pages_code/` and `utility/data_access/` — presentation layer ([utility/pages_code/AGENTS.md](../utility/pages_code/AGENTS.md)).
- **MCP server:** `mcp_server/` — indexed repo and SQL dependency navigation ([mcp_server/AGENTS.md](../mcp_server/AGENTS.md)).
- **Private Siting:** `planning/product/` — isolated nested Git repository (`planning/product/agent_brain/`).

## 2. Authority Manifests

- **Coverage & schemas:** `data/_meta/gold_quality.json` and `data/_meta/*_coverage.json`
- **Source & sandbox wiring:** [SOURCES.md](SOURCES.md) and [SANDBOX_MAP.md](SANDBOX_MAP.md)
- **Money grains & joins:** [DATA_GRAINS.md](DATA_GRAINS.md) and [JOIN_MAP.md](JOIN_MAP.md)
- **Doc index, metadata & ledger:** [METADATA_INDEX.md](../METADATA_INDEX.md), [INDEX.md](INDEX.md) and `tools/refactor_ledger.jsonl`

## 3. Domain Constants & Invariants

- **Incompatible money grains:** Procurement awards, public-body payments, and budgets represent distinct stages; overlapping TED notice values cannot be summed or unioned ([DATA_GRAINS.md](DATA_GRAINS.md)).
- **Thread-cap import order:** [runtime_env.py](../services/runtime_env.py) precedes NumPy or pandas in memory-heavy entry points.
- **Atomic parquet writes:** Gold writes use `services.parquet_io.save_parquet` with compression and row-loss protection.
- **Dataframe boundary:** Polars in ETL; pandas in presentation only.
- **Entity normalisation:** Reuse [name_norm.py](../shared/name_norm.py) and [normalise_join_key.py](../shared/normalise_join_key.py).
- **Corpus safety:** Query parquet or JSONL via DuckDB or Polars with `LIMIT` rather than loading raw files into context.

## 4. Verification

- `python tools/public_brain.py --check` and `python tools/build_doc_index.py --check`
- `uv run --locked --group dev --extra pipeline --extra api --extra mcp python tools/dev.py verify`
