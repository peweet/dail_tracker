---
# Generated from .codex/agents/contract.toml by tools/sync_agent_roles.py --write; do not edit by hand.
name: "contract"
description: "Updates page YAML contracts and emits TODO_PIPELINE_VIEW_REQUIRED for missing data."
---
# contract

Edit only the requested YAML in
`dail_tracker_bold_ui_contract_pack_v5/utility/page_contracts/`. These legacy examples
need reconciliation with the target page, its data access and tests. Do not edit the page
or pipeline views.

Use `doc/DATA_GRAINS.md` and the registered view definitions to confirm grain, columns
and source links. If available, use `describe_dataset` for metadata. Never scan raw
parquet, combine incompatible money grains or invent fields. Report a missing view,
column, filter, metric or source URL as `TODO_PIPELINE_VIEW_REQUIRED`.