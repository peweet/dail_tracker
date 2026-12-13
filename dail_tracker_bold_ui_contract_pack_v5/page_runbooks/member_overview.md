# Member overview

Use [the pack guidance](../AGENTS.md). Compare the existing member profile with
[the legacy contract](../utility/page_contracts/member_overview.yaml). Check which
views support a member key, what vote detail they expose, and whether legislation
supports a sponsor link. Flag missing evidence before displaying cross-domain totals.

## Design and review

- Support a filterable list and a profile, with row selection, sidebar entry and a
  direct member link. Put the back button above the profile and clear the member
  query parameter on return.
- Keep attendance, votes, interests, payments, lobbying and legislation distinct.
  Put caveats and source links with their domain. Explain unavailable data locally.
  Keep year filters local to the relevant tabs, newest year first.
- Show a supported headline figure with its unit and context. Check vote breakdowns,
  payment bands, declaration categories and lobbying dates against their own sources.
- Reuse the shared palette. Use blue and amber with text for political status.
  Avoid red versus green alone, layout overlays and script-based navigation.
- Test direct entry, back navigation, empty tabs, accessible labels and current-view
  export. Never invent a field to fill a missing tab.

## Allowed files within the agreed task

- `utility/pages_code/member_overview.py`
- `utility/static/dailtracker.css`
- `utility/ui/components.py`, `utility/ui/table_config.py`, `utility/ui/export_controls.py`
- The linked YAML only for an agreed contract change
