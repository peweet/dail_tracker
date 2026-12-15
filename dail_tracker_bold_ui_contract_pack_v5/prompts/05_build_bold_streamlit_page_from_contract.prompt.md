Build page: `<PAGE_ID>` from its contract.

This is a bold UI redesign, not a safe refactor.

If an existing page file exists: it is a functional reference, not a design reference.
If no existing page file exists (greenfield): use the approved contract and agreed scope.

Use pack files when available. Reconcile legacy examples with the target page and tests.
Read only these files and the relevant data-access contract.

1. repository `AGENTS.md` and `utility/pages_code/AGENTS.md`
2. `dail_tracker_bold_ui_contract_pack_v5/page_runbooks/<PAGE_ID>.md`
3. `dail_tracker_bold_ui_contract_pack_v5/utility/page_contracts/<PAGE_ID>.yaml`
4. `dail_tracker_bold_ui_contract_pack_v5/utility/page_contracts/_shared_ui_policy.yaml`
5. `dail_tracker_bold_ui_contract_pack_v5/utility/page_contracts/_interaction_patterns.yaml`
6. matching page file (if it exists)
7. `utility/static/dailtracker.css` ← primary CSS file; read before adding any new classes
8. relevant `utility/ui` helpers

Stay within the request and any narrower runbook limits. If a new page lacks an
approved contract or build scope, report the gap before writing code.

Required:

- materially different layout (or strong civic design if greenfield)
- stronger editorial hero
- clearer controls
- better table/chart presentation
- source/provenance display only if the contract's source_links section requires it
- CSV current-view export
- empty states
- shared CSS and helper reuse

Mandatory API rules — do not use the forbidden alternatives:

- `st.html(...)` — not `st.markdown(..., unsafe_allow_html=True)`
- `width="stretch"` on buttons — not `use_container_width=True`
- `st.segmented_control` — not `st.radio(horizontal=True)`
- `st.space(n)` — not `st.write("")` spacer
- `html.escape(value)` on all dynamic text inside HTML strings
- `background: #ffffff` on cards — not `var(--surface)`
- `:material/icon_name:` for icons — not emoji strings
- All new CSS in `utility/static/dailtracker.css` — not page-local blocks

Forbidden:

- backend changes
- raw Parquet scans
- persistent DuckDB file assumption
- view registration in Streamlit
- joins/groupby/metric definitions in Streamlit
- page-local CSS system
- any forbidden API listed above

Missing data:
`TODO_PIPELINE_VIEW_REQUIRED: <specific missing item>`

Result contract:

- changed files and why
- acceptance checks with commands and observed results
- visual checks distinguished from automated checks
- unresolved TODOs and residual risk
