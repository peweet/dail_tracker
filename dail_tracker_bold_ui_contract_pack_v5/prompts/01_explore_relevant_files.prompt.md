Explore the relevant files for page: `<PAGE_ID>`.

Do not edit files.

Use pack files when available. Reconcile legacy examples with the target page and tests.
Read only these files and the relevant data-access contract.

1. repository `AGENTS.md` and `utility/pages_code/AGENTS.md`
2. `dail_tracker_bold_ui_contract_pack_v5/page_runbooks/<PAGE_ID>.md`
3. `dail_tracker_bold_ui_contract_pack_v5/utility/page_contracts/<PAGE_ID>.yaml`
4. matching page file in `utility/pages_code/`
5. `utility/static/dailtracker.css`
6. relevant `utility/ui/` helpers

Do not scan generated data folders.
Do not inspect unrelated pages.
Do not read every contract.

Return:

1. exact files relevant to this page
2. current page structure in 6 bullets
3. apparent data access pattern
4. likely UI redesign opportunities
5. files that must not be modified

For each claim, cite the file or contract section that supports it. Mark unresolved questions
instead of filling gaps from another page.
