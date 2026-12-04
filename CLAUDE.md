# CLAUDE.md — Dáil Tracker

Front-load conventions so sessions don't re-discover them by exploring (the biggest recurring token cost), and codify the data/UI boundaries that keep the project correct.

## Default subject — an unqualified request means SPECPLAN

"The app", "the deploy", "push changes", "how are we" with no stack named = **specplan**, the
private planning/siting product: code in `planning/product/`, compose project `redline-review` on
the Hetzner box, public host `specplan.ie`. **Not** the civic Streamlit app — dailtracker.ie, the
`dailtracker` compose project — which must be named explicitly. Both stacks share one server, so
`docker ps`, disk and RAM evidence look identical and never disambiguate; resolve the subject
before running the check, not after. When scope is genuinely unclear, `python tools/dev.py roots`
reports all three roots at once.

## Never-break rules

**When rules collide:** correctness and provenance beat token economy beat speed.

- **Never `Read` data files** — tracked parquet/CSV run to tens of MB and flood the context window. Query via the `dail-tracker` MCP (deferred; small structured results) or `duckdb`/`polars` with a `LIMIT`. The MCP is a stdio subprocess Claude Code starts and kills automatically — never launch it; use `/mcp` to restart.
- **Three money grains never union/sum together** (procurement awarded vs. payments vs. budget; never sum TED). See the data map in memory before touching money facts.
- **Provenance is the user's domain** — don't invent figures, don't promote to gold without data-anchored evidence, don't infer values in UI copy.
- **Polars for ETL, pandas only in the UI layer.** Don't mix.
- Parquet writes are **atomic, zstd + statistics**, with a **row-floor guard** — use the `save_parquet` helper, don't bypass it.
- Join key for members is the **normalised TD name** (NFKD accent-fold). Reuse the existing normaliser; don't invent matching.

## Multi-root git layout — commercially sensitive code stays out of the public repo

This checkout is **three independent git repos**, deliberately, so the public civic data
(useful for enriching the commercial products) and the MCP tooling stay under one root while
the commercial IP stays out of the public remote:

| Root | Remote | Visibility |
|---|---|---|
| repo root (`dail_tracker`) | `github.com/peweet/dail_tracker` | **public** — civic lane only |
| `planning/product/` (siting engine) | `github.com/peweet/dail-siting-private` | private |
| `apps/public-signal/` | `github.com/peweet/public-signal` | private |

`planning/product/` and `apps/public-signal/` are gitignored in the root repo (`.gitignore`),
so **root `git status`/`git add`/`git commit` is blind to both** — that's the point, not a bug.
Work inside them with a normal `cd planning/product && git ...`, or the repointed global
aliases `git siting <cmd>` / `git publicsignal <cmd>` (delegate via `git -C`, work from any
directory). Before ending a session, run `python tools/dev.py roots` — it reports
uncommitted/unpushed state across all three roots in one shot, so private-repo work doesn't silently pile up uncommitted. It walks every
`git worktree` of each root, not just the primary checkout, and flags commits reachable from
**no remote** rather than commits ahead of an upstream — a branch pushed with `push HEAD:main`
leaves its own tracking ref behind and is not unpushed work.

The public remote is guarded independently: `.githooks/pre-push` runs
`tools/check_no_private_ip.py` (same check in CI) to block engine/product files from ever
reaching `dail_tracker`, even via `git add -f`. Don't broaden its allowlist to cover a new
private path without checking `DENY_DIR_PREFIXES` in that script first.

The agent harness and operations tooling (hooks, evals, hygiene and session gates, backup, box
and worktree scripts) moved to `planning/product/tools/` on 2026-11-19. `tools/dev.py` merges
that checkout's tasks (`roots`, `verify`, `wiki`, `hygiene`, `code-context`, `discoveries`, …)
when it is present, and hooks run through `.claude/run_hook.py`, which finds each script in
either repo. The guard also blocks every public path the private `tools/withdrawn_public_paths.txt`
lists, so a moved file cannot come back.

## First move — route the question (reflex, not a mandate)

Reach for the cheap path **first**; escalate to reading files only when it genuinely can't answer.

| The question | First move | Instead of |
|---|---|---|
| columns / rows / grain / freshness of dataset X? | `describe_dataset("X")` | Reading a parquet or `fact_cards.json` |
| which dataset / view / doc covers topic T? | `search_project("T")` | repo-wide `Grep` |
| where is function/class F defined? | `code_outline(path)` → `Read(offset=,limit=)` that span; for the private tree, worktrees or TS/TSX, `python tools/outline.py <path> [--grep F]` | Reading the whole file |
| what does this >1,500-line file do? | its `# ── SECTION MAP ──` header (`limit:60`) | Reading the whole file |
| will renaming/reordering a SQL view break things? | `view_deps` | grepping `sql_views/` |
| will renaming a **column** break views? | `column_deps(view, col)` — sqlglot lineage; `mode:'regex'` hits need a read | grepping `sql_views/` |
| who **calls/uses** Python symbol F? (rename, signature change) | `py_refs(module, name)` — jedi call sites + import bindings; blind to `_LazyModule`/getattr | grepping the repo for the name |
| what was decided, tried or measured about file F? (before refactoring or speeding it up) | `python tools/dev.py code-context show F` (engine: add `--root planning/product --rev origin/main`); record verdicts with `add` | re-reading ADRs, ledgers and memory to rebuild it |
| what logic is duplicated and could become one shared function? | `python tools/dev.py consolidation census --repo planning/product --rev origin/main` (and `--repo .`), then the `code-hygiene` skill's consolidation pass | grouping files by similar names, or reading them one at a time |
| who said / who's asking about topic T? | `search_speeches` / `search_questions` (BM25-ranked, corpus-wide) | ILIKE trawls via member feeds |
| can I sum these money columns? | never-sum grain rule (above) | assuming |
| which doc covers X? | `doc/INDEX.md` | grepping `doc/` |
| is this LIVE or experimental? | `doc/SANDBOX_MAP.md` | inferring from the path |
| several lookups where each needs the last one's answer (a name, then its callers, then their tests) | one Python script through Bash that chains them and prints only the answer with `file:line` (a scratchpad file if it needs backslashes); the nightly review counts how often this is skipped | one Read or Grep call per step |
| understand a whole module / cross-cutting behaviour | Read the file if it fits, else one scoped `Explore` subagent | iterating small scoped tools |
| a sweep across many files | one scoped `Explore` subagent: the project's Haiku copy, dumps stay in its context | many main-thread Reads, or a general-purpose agent on the main model |
| a well-briefed build (files+constraints+check known) | a lean implementation subagent; brief must name files, change, acceptance check | building in a long main thread |
| brief agents on one change (review, verify, fan-out) | `python tools/code_packet.py --repo <checkout> --base origin/main --out <file>` once; every brief points at the packet | each agent re-reading the same modules |
| find files by name or pattern? | `Glob` **with a `path`** (for private files, a path inside `planning/product`) | Glob with no path: it walks ignored trees and timed out 19 times of 19 (transcript audit, 31 days to 2026-11-20) |

**Escalate explicitly:** after 2–3 scoped calls without an answer, say the cheap path can't answer and Read the specific span. Don't tool-fragment a small file — if it fits in one bounded Read, read it.

## Token & context discipline

- **Delegate broad sweeps** only when output is much smaller than input (a conclusion from bulky reading). A subagent pays its own context cost, so batch related questions into one spawn and never spawn for a bounded lookup a cheap tool answers. Scope every `Grep`/`Glob`; throwaway scripts print counts/top-N, never raw dumps.
- **Batch independent lookups.** Reads, searches and listings that do not depend on each other go in one message: every model call re-reads the whole context, and 72% of tool-using calls carried a single tool call (transcript audit, 31 days to 2026-11-20).
- **`/clear` between unrelated tasks.** Before re-deriving a known trap, run `python tools/dev.py discoveries <topic>`. Optional local memory is supplemental and may be stale; verify every named file or flag in the current tree.
- **When compacting or summarizing a session,** preserve verbatim: the modified-file list, commands still to run, and the user's requirements and errors.

## Streamlit conventions

- **Logic firewall:** pages (`utility/pages_code/`) contain **no business logic** — queries/transforms go through `utility/data_access/`, and pages render from registered contracts. The firewall checker enforces this.
- Dataframes are secondary UI; prefer deliberate components and shared design tokens. Use the `civic-ui-review` / `impeccable` skills when they are installed.

## Explaining systems

- When a comment, doc, or chat answer needs to explain how a multi-part system fits together — a pipeline stage graph, a request path across the logic-firewall boundary, a join across money grains — a small ASCII diagram beats a paragraph of prose. Reserve it for genuine multi-part flows; don't diagram a single function or a one-hop call.

## Environment & commands

- The environment is managed with `uv`; run development tasks with `uv run --locked --group dev --extra pipeline --extra api --extra mcp python tools/dev.py ...` so they use the CI-equivalent profile across platforms. The runner handles legacy console encodings safely; do not depend on a user-local UTF-8 override.
- **Memory (added 2026-07-26 after two OOM session crashes):** `services/runtime_env.py` caps
  the BLAS thread count and must stay the **first** import in every entry point — uncapped,
  `import pandas` reserves ~650 MB of commit per process on this 20-core box. Each open Claude
  session also holds ~1.2 GB (client + its own MCP server), so close surplus windows before a
  siting run (`pytest planning/product/test` — moved from `test/siting` 2026-07-31 — commits 5.4 GB). The memory-guard hook blocks heavy
  commands below 1.5 GB free. Measure **private bytes**, never working set — Windows trims the
  latter, which reads ~30 MB while the process commits 714 MB.
- Canonical tasks: `uv run --locked --group dev --extra pipeline --extra api --extra mcp python tools/dev.py list`; focused verification: the same command with `verify`; deterministic local gates: the same command with `check`. **Before a push or release, use `preflight`** — `check` plus the guards that previously lived only in CI or a git hook (private-IP, expected-failures, and the three committed-gold data-contract guards). It is the CI-equivalent set minus what needs Docker (`delivery`) or a long run (`pytest -m sql`), so a red build surfaces locally in about a minute instead of after a push. `pytest --testmon` remains opt-in because its database invalidates on wide refactors.
- App: `uv run streamlit run utility/app.py`. ETL: `uv run python pipeline.py`. The task runner exposes the firewall, convention, MCP-catalog, dependency, type, and test checks.
- **UI audit: `python tools/ui_capture.py {routes|capture|diff|a11y|probe}`** — THE screenshot/accessibility harness (replaced 88 ad-hoc `audit_screenshots/_*.py` probes). Routes are AST-parsed from `utility/app.py`, so never hardcode a route list. `--serve` starts its own Streamlit (~1 GB; siting routes excluded unless `--include-heavy`). `a11y` needs `npm install --no-save axe-core` and attributes each violation `ours`/`vendor` — **only `ours` is actionable**. Used by the `civic-ui-review` skill.

## Where to look first

- `doc/INDEX.md` — generated doc map; scan before grepping `doc/`. `doc/SANDBOX_MAP.md` — LIVE vs. experimental (`pipeline_sandbox/` = experiments; LIVE extractors are DO-NOT-DELETE).
- `python tools/dev.py discoveries <topic>` and tracked `memory/` notes — hints for known decisions; verify them against current source.
- **The wiki is two tiers of small pages:** personal cross-project rules in `~/.claude/rules/` (installed by `python planning/product/tools/wiki.py setup-global`), project rules/lessons/reference here. `python tools/dev.py wiki` measures both and lists the upkeep backlog; the `wiki` skill says where a fact belongs.
- `dail_tracker_core/queries/`, `sql_queries/`, `utility/data_access/` — the data-access surface.
- Dataset schema/grain: `describe_dataset` / `list_datasets` (served from `data/_meta/fact_cards.json`) — never scan a parquet.
