"""tools/outline.py: definitions with line spans for any file on disk, tracked or not."""

from __future__ import annotations

import tools.outline as outline

PY = '''"""Module."""


class Box:
    def open(self):
        return 1

    async def close(self):
        return 2


def helper(x):
    return x
'''

TS = """import { a } from "b";

export const LIMIT = 5;

export function render(props: Props) {
  const onClick = (event: Event) => {
    event.stopPropagation();
  };
  return null;
}

export class Store {
  private items: string[] = [];

  async load(id: string) {
    if (id) {
      return id;
    }
  }
}

describe("store", () => {
  it("loads", () => {});
});
"""


MD = """---
name: card
# a comment in front matter
---

# Plan

Intro text.

## 1. Evidence

```bash
# not a heading
## also not a heading
```

### 1.1 Totals ###

Body.

## 2. Work packages

~~~
# still not a heading
~~~

Last line.

"""


def test_markdown_headings_get_section_spans_outside_fences_and_front_matter(tmp_path):
    plan = tmp_path / "PLAN.MD"
    plan.write_text(MD, encoding="utf-8")

    lines = outline.outline_file(plan)

    assert lines[0].endswith("(28 lines, markdown headings, exact spans)")
    assert lines[1:] == [
        "   h1 Plan 6-27",
        "   h2 1. Evidence 10-19",
        "   h3 1.1 Totals 17-19",
        "   h2 2. Work packages 21-27",
    ]


def test_show_prints_the_matching_section_numbered_in_one_call(tmp_path, capsys):
    plan = tmp_path / "plan.md"
    plan.write_text(MD, encoding="utf-8")

    assert outline.main([str(plan), "--grep", "work packages", "--show"]) == 0

    assert capsys.readouterr().out.splitlines()[1:] == [
        "   h2 2. Work packages 21-27",
        "-- h2 2. Work packages 21-27",
        "   21  ## 2. Work packages",
        "   22  ",
        "   23  ~~~",
        "   24  # still not a heading",
        "   25  ~~~",
        "   26  ",
        "   27  Last line.",
    ]


def test_show_prints_a_nested_span_once_and_names_what_the_line_budget_left_out(tmp_path, capsys):
    source = tmp_path / "mod.py"
    source.write_text(PY, encoding="utf-8")

    assert outline.main([str(source), "--grep", "box", "--show"]) == 0
    shown = capsys.readouterr().out.splitlines()
    assert [line for line in shown if line.startswith("-- ")] == ["-- class Box 4-9"]
    assert shown[-1] == "    9          return 2"

    assert outline.main([str(source), "--grep", "box", "--show", "--max-lines", "3"]) == 0
    capped = capsys.readouterr().out.splitlines()
    assert [line for line in capped if line.startswith("-- ")] == [
        "-- class Box 4-9: 6 lines, over the 3 left of --max-lines; narrow --grep or Read the span",
        "-- def Box.open 5-6",
        "-- async def Box.close 8-9: 2 lines, over the 1 left of --max-lines; narrow --grep or Read the span",
    ]


def test_show_needs_grep(tmp_path, capsys):
    source = tmp_path / "mod.py"
    source.write_text(PY, encoding="utf-8")

    try:
        outline.main([str(source), "--show"])
    except SystemExit as stop:
        assert stop.code == 2
    else:
        raise AssertionError("--show without --grep must be refused")
    assert "--show needs --grep" in capsys.readouterr().err


def test_directory_summary_counts_markdown_headings(tmp_path):
    (tmp_path / "mod.py").write_text(PY, encoding="utf-8")
    (tmp_path / "plan.md").write_text(MD, encoding="utf-8")

    assert outline.outline_dir(tmp_path)[1:] == ["   mod.py 13 lines, 4 definitions", "   plan.md 28 lines, 4 headings"]


def test_definitions_stays_code_only_so_a_diff_packet_for_markdown_is_unchanged(tmp_path):
    plan = tmp_path / "plan.md"
    plan.write_text(MD, encoding="utf-8")

    assert outline.definitions(plan) == ([], "none")


def test_python_spans_are_exact_and_untracked_files_work(tmp_path):
    source = tmp_path / "mod.py"
    source.write_text(PY, encoding="utf-8")

    lines = outline.outline_file(source)

    assert lines[0].endswith("(13 lines, python ast, exact spans)")
    assert lines[1:] == [
        "   class Box 4-9",
        "   def Box.open 5-6",
        "   async def Box.close 8-9",
        "   def helper 12-13",
    ]


def test_typescript_declarations_methods_and_nested_functions():
    assert outline.ts_outline(TS) == [
        "const LIMIT 3-3",
        "function render 5-10",
        "function render.onClick 6-8",
        "class Store 12-20",
        "method Store.load 15-19",
    ]


def test_grep_filters_and_limit_reports_the_rest(tmp_path):
    source = tmp_path / "mod.py"
    source.write_text(PY, encoding="utf-8")

    assert outline.outline_file(source, pattern="BOX.")[1:] == ["   def Box.open 5-6", "   async def Box.close 8-9"]
    assert outline.outline_file(source, limit=1)[1:] == ["   class Box 4-9", "   ... 3 more (narrow with --grep)"]


def test_section_map_header_is_announced(tmp_path):
    source = tmp_path / "big.py"
    source.write_text("# -- SECTION MAP --\n# 1-2 header\n\ndef f():\n    return 1\n", encoding="utf-8")

    assert "has a SECTION MAP" in outline.outline_file(source)[1]


def test_directory_summary_skips_vendored_trees(tmp_path):
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "mod.py").write_text(PY, encoding="utf-8")
    (tmp_path / "node_modules").mkdir()
    (tmp_path / "node_modules" / "dep.js").write_text("function x() {}\n", encoding="utf-8")
    (tmp_path / "bad.py").write_text("def broken(:\n", encoding="utf-8")

    lines = outline.outline_dir(tmp_path)

    assert lines[1:] == ["   bad.py 1 lines, unparseable definitions", "   pkg/mod.py 13 lines, 4 definitions"]


def test_cli_reports_a_missing_path_and_exits_one(tmp_path, capsys):
    source = tmp_path / "mod.py"
    source.write_text(PY, encoding="utf-8")

    assert outline.main([str(source)]) == 0
    assert outline.main([str(tmp_path / "missing.py")]) == 1
    assert "cannot outline: FileNotFoundError" in capsys.readouterr().out
