"""The Power BI project only points at fields that exist.

Power BI Desktop cannot run here, so these checks catch the usual
hand-written mistakes: a visual or a measure that names a missing column,
a measure that is not defined, or a table that reads a missing bi view.
"""
import importlib.util
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("build_pbip", ROOT / "powerbi" / "build_pbip.py")
pbip = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pbip)

ALL_MEASURES = {m for t in pbip.TABLES.values() for m in t["measures"]}


def _fields(obj):
    if isinstance(obj, dict):
        for kind in ("Column", "Measure"):
            if kind in obj and "Property" in obj[kind]:
                yield kind, obj[kind]["Expression"]["SourceRef"]["Entity"], obj[kind]["Property"]
        for value in obj.values():
            yield from _fields(value)
    elif isinstance(obj, list):
        for value in obj:
            yield from _fields(value)


def test_every_visual_field_exists():
    seen = 0
    for _, _, visuals in pbip.pages():
        for visual in visuals:
            for kind, table, prop in _fields(visual):
                seen += 1
                spec = pbip.TABLES[table]
                if kind == "Column":
                    assert prop in spec["cols"], f"{table}.{prop} is not a column"
                else:
                    assert prop in spec["measures"], f"[{prop}] is not a measure of {table}"
    assert seen > 30


def test_measures_only_use_known_columns_and_measures():
    for name, spec in pbip.TABLES.items():
        for measure, (dax, _) in spec["measures"].items():
            for table, column in re.findall(r"(\w+)\[(\w+)\]", dax):
                assert table in pbip.TABLES and column in pbip.TABLES[table]["cols"], (measure, column)
            for ref in re.findall(r"(?<![\w\]])\[([^\]]+)\]", dax):
                assert ref in ALL_MEASURES, (measure, ref)


def test_each_table_reads_a_bi_view_that_dbt_builds():
    for name, spec in pbip.TABLES.items():
        model = ROOT / "dbt" / "models" / "bi" / f"{spec['view']}.sql"
        assert model.exists(), f"{name} reads bi.{spec['view']} but there is no dbt model for it"
        for col_name in spec.get("sort", {}).values():
            assert col_name in spec["cols"]


def test_report_has_four_pages_for_the_three_questions():
    names = [display for _, display, _ in pbip.pages()]
    assert names[:3] == ["1 Funnel", "2 Revenue drivers", "3 Timing and missed demand"]
    assert len(names) == 4


def test_names_power_bi_desktop_accepts():
    # Power BI Desktop refused "Events" (measure) next to "events" (column): names are
    # compared ignoring case, measure names are unique in the whole model.
    assert pbip.check_names() == []


def test_name_check_catches_a_measure_named_like_a_column():
    table = pbip.TABLES["Headline"]
    table["measures"]["EVENTS"] = ("SUM(Headline[events])", "#,0")
    try:
        assert any("column Headline[events]" in p for p in pbip.check_names())
    finally:
        del table["measures"]["EVENTS"]


def test_no_table_uses_a_model_keyword_as_name():
    assert not [t for t in pbip.TABLES if t.casefold() in pbip.RESERVED]


def test_measures_quote_table_names_in_dax():
    text = pbip.table_tmdl("Headline", pbip.TABLES["Headline"])
    assert "SUM('Headline'[events])" in text
    assert "Headline[" not in text.replace("'Headline'[", "")
    funnel = pbip.table_tmdl("SessionFunnel", pbip.TABLES["SessionFunnel"])
    assert "[Funnel sessions]" in funnel and "'[Funnel" not in funnel
