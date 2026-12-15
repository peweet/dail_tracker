# Dáil Tracker UI contract pack

Use this pack for design examples. Reconcile legacy YAML and runbooks with the target
renderer, tests and data access before using them. Preserve the user’s requested scope
and any narrower file limits. Leave files outside the allowed list unchanged. If no approved data contract exists, flag the gap.

## Page work

- Start with `utility/pages_code/AGENTS.md`. Read only the target page, its data
  access, relevant shared components and matching pack files. Leave unrelated pages,
  generated data and pipeline code alone.
- Plan a redesign before coding. Identify at least six meaningful changes in a full redesign. Put the citizen’s question first. Make filters obvious,
  show sources beside evidence, explain empty results and export the displayed view.
  Preserve approved columns, time semantics, drilldowns and uncertainty.
- Reuse `utility/ui/` and `utility/static/dailtracker.css`. Keep card backgrounds white.
  Avoid inline styles, page-local CSS and injected scripts. Use a component only for
  a specific interaction.
- Use registered views through existing data access. Keep modelling, joins and raw
  reads outside pages. Report missing data as `TODO_PIPELINE_VIEW_REQUIRED` with
  the missing field, view or source.
- Run the page tests and `python tools/dev.py firewall`. Report edited files, views
  used, open gaps, test results and which visual checks you actually performed.
