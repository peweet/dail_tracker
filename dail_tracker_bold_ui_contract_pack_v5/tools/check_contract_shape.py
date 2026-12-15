"""Validate the declared data access boundary of a page contract."""

from __future__ import annotations

import sys
from pathlib import Path

import yaml


class ContractLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        mapping = super().construct_mapping(node, deep=deep)
        if len(mapping) != len(node.value):
            raise ValueError(f"duplicate mapping key near line {node.start_mark.line + 1}")
        return mapping


def validate(text: str) -> None:
    page = yaml.load(text, Loader=ContractLoader)
    if not isinstance(page, dict):
        raise ValueError("expected a page mapping")
    for section, fields in {
        "data_access": {
            "mode": "duckdb_in_process_registered_analytical_views",
            "persistent_duckdb_file": None,
            "streamlit_may_register_views": False,
            "streamlit_may_read_parquet": False,
        },
        "retrieval_sql_policy": {
            "allowed_statements": ["SELECT"],
            "parameter_binding_required": True,
            "missing_data_action": "TODO_PIPELINE_VIEW_REQUIRED",
        },
    }.items():
        policy = page.get(section)
        if not isinstance(policy, dict):
            raise ValueError(f"missing mapping {section}")
        for key, expected in fields.items():
            value = policy.get(key)
            if key not in policy or type(value) is not type(expected) or value != expected:
                raise ValueError(f"{section}.{key} must be {expected!r}")
    views = page.get("approved_registered_views")
    if not isinstance(views, (dict, list)) or not views:
        raise ValueError("approved_registered_views must be a nonempty mapping or list")
    budget = page.get("ui_creativity_budget")
    if not isinstance(budget, dict) or not budget:
        raise ValueError("ui_creativity_budget must be a nonempty mapping")


def main() -> int:
    if len(sys.argv) != 2:
        print("Usage: python tools/check_contract_shape.py <contract.yaml>")
        return 2
    path = Path(sys.argv[1])
    try:
        validate(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, yaml.YAMLError) as exc:
        print(f"FAIL {path}: {exc}")
        return 1
    print(f"PASS {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
