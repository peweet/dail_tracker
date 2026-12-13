Review page `<PAGE_ID>` for logic-firewall violations.

Check:

- no backend files modified
- no `read_parquet`
- no `parquet_scan`
- no persistent `.duckdb` shortcut
- no `CREATE VIEW`
- no joins/groupby used for modelling
- no pandas/polars business logic
- no API calls
- no PDF parsing
- no hardcoded absolute paths
- TODO_PIPELINE_VIEW_REQUIRED used for missing data

Run if possible:

```powershell
python tools/check_streamlit_logic_firewall.py utility/pages_code/<PAGE_FILE>.py
```

For an existing legacy contract, substitute the page ID and run the shape check from the repository root.

```powershell
python dail_tracker_bold_ui_contract_pack_v5/tools/check_contract_shape.py dail_tracker_bold_ui_contract_pack_v5/utility/page_contracts/<PAGE_ID>.yaml
```

Result contract:

- `Verdict: PASS | FAIL` (`PASS` requires no blocker or major finding)
- each finding with `Severity`, `Evidence: path:line`, consequence, and required action
- commands run and observed results; label unavailable checks `NOT RUN`
