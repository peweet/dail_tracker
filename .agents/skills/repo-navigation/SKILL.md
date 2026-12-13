---
name: repo-navigation
description: Locate Dail Tracker code, datasets, SQL dependencies, and documentation with bounded MCP navigation. Use for unfamiliar repository questions or change-impact discovery; skip when the exact source span is already known. Excludes private Siting product navigation.
---

# Repository navigation

Start with a bounded search. Use a configured `dail-tracker` server only when
enabled. Otherwise use scoped `rg --files` and `rg -n`. Never start a server for
discovery. Skip the search when the exact source span is known.

| Question | Where to start |
| --- | --- |
| Unknown location | `search_project`, then follow the strongest relevant hit |
| Python change | `code_outline` for the symbol, `py_refs` or `py_deps` for impact |
| View or column | `view_deps` or `column_deps` on the specific target |
| Dataset | `describe_dataset` for grain, provenance and availability |

Keep raw files out of context. Query data with DuckDB or Polars and a small
`LIMIT`. Keep initial directory searches small. Check omissions and errors. Static
references can miss dynamic calls. After two or three unsuccessful lookups,
read the relevant span directly, using the SECTION MAP for long files.
Batch independent reads and stop once the evidence answers the question.

Cite paths and spans, including coverage or freshness limits. Verify workstation
memory against the current tree. Use the private guide for Siting work.
