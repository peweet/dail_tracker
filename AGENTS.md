# Dáil Tracker

Irish civic-data pipeline: extractors write parquet, SQL views and a data-access layer serve it, and a
Streamlit app and an MCP server read it. The private planning engine is a separate git repo nested at
`planning/product/`, with its own `AGENTS.md`.

Automated checks enforce the coding conventions: `python tools/dev.py check` runs the local gates and
`python -m pytest <file>` runs one test file. Start metadata lookups from [METADATA_INDEX.md](METADATA_INDEX.md)
and [doc/PUBLIC_BRAIN.md](doc/PUBLIC_BRAIN.md). This file holds only what those checks cannot.

## Git ownership and closeout

- Commit and push are separate responsibilities. Report the commit SHA after a successful commit.
  Push only when the user or the selected repository's release instructions explicitly authorize
  it; otherwise give one precise sentence naming the repo, checkout/branch, commit, and remaining
  push command or blocker.
- If the selected nested repo is absent from the current checkout, stop rather than writing the
  same paths into the public parent. Hand off to its actual checkout and state that boundary.
- Never run `git stash`, `git checkout -- <path>`, `git restore` or `git reset --hard` in a checkout another
  session may share: each one discards that session's uncommitted work. To compare against a base, use a
  separate worktree.

## Subagent policy

- Scouts and reviewers stay read-only, return concise evidence with file references, and never post externally or make product, legal, or commercial decisions.
- A worker owns only the files named in its brief, preserves concurrent edits, and returns changed files plus verification evidence to the captain; it never commits, pushes, or posts externally.
- Permit at most one write-capable agent in a checkout. Parallel implementation requires separate Git worktrees and explicit integration ownership; do not improvise worktrees for the nested `planning/product` repository.

### Review, test, and repair contract

- Keep private-release verification gates serial; do not bypass or parallelize them.

## Repository invariants

- Preserve provenance. Do not invent values, promote inferred facts to gold, or move data transformations into UI copy.
- `pipeline_sandbox/` is experimental. Do not replace or delete a live extractor based only on a similarly named sandbox script.
- `doc/SANDBOX_MAP.md` says which extractors are live. A live extractor is never deleted.
- A file that moved to the private repo never returns to the public one. The pre-push guard catches a
  withdrawn path only where the private checkout is present; public CI cannot see that list.

## Streamlit conventions

- Dataframes are secondary UI; prefer deliberate components and shared design tokens. Use the `civic-ui-review` / `impeccable` skills when they are installed.

## Test-first change protocol

For a behaviour change or bug fix, name the observable seam before changing production code.
Proceed when it is explicit; ask the user only when the seam is **ambiguous or contract-changing**.

- **Red:** add one focused test or contract check, run it, and record the exact failing node and
  isolated reason. Use a small real fixture, real query result, or existing lower-layer contract
  where appropriate; never build a fixture from production parquet.
- **Green:** make the smallest change that passes, then record the exact green command and result.
- **Refactor:** refactor only after green; keep a substantial refactor separately reviewable.
- Use fakes at UI/API seams to exercise rendering, transport, unavailable, and error states, while
  retaining real query/data-contract coverage below that seam. Do not mock the contract being proved.
- At handoff, report the seam, red evidence, green evidence, and any focused, mocked, manual, or
  `NOT RUN` limitation. A final tree cannot prove chronology by itself.

The default fast lane is deterministic and excludes integration, external-source, large-data,
slow/stress, and symbolic-execution tests. Run those lanes explicitly when their seam changes.
Use `tools/dev.py test-integration`, `tools/dev.py test-sources`, or `tools/dev.py test-slow`
as the evidence scope requires.

## Windows shell

- PowerShell 5.1 tool shells reject `&&` and `||`; run separate lines checking `$LASTEXITCODE`, without assuming POSIX `rg`, `head`, `tail`, or `tr`.
- Run Python via `.venv\Scripts\python.exe` (or `tools/dev_env.py` for private checks); pipe inline scripts via a multi-line `@'`...`'@` here-string piped to `& .venv\Scripts\python.exe -`.
- User handover commands must be one command per line, valid in `cmd.exe` and PowerShell, with no inline comments or placeholders.

## Verification

- Focused: `uv run --locked --group dev --extra pipeline --extra api --extra mcp python tools/dev.py verify`
