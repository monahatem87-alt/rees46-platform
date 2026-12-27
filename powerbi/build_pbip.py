"""Generate the Power BI project (PBIP) in this folder.

Run:  python powerbi/build_pbip.py

It writes:
  REES46.pbip                    open this file in Power BI Desktop
  REES46.SemanticModel/          tables (import from the bi.* views), measures (TMDL)
  REES46.Report/                 4 report pages (PBIR)

The model has no credentials. Power BI Desktop asks for the SQL Server
user and password the first time it refreshes and keeps them on the PC.
Server and database are two parameters (DwServer, DwDatabase), so they can
be changed in Transform data > Edit parameters.
"""
from __future__ import annotations

import json
import re
import shutil
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
NAME = "REES46"
SERVER = "localhost,14330"
DATABASE = "rees46_dw"

# column types: i = int64, s = string, d = decimal number, t = date
TABLES: dict[str, dict] = {
    "Headline": {
        "view": "v_kpi",
        "cols": {"events": "i", "purchases": "i", "revenue_usd": "d", "revenue_eur": "d",
                 "view_to_purchase": "d", "users": "i", "sessions": "i"},
        "measures": {
            "Total events": ("SUM(Headline[events])", "#,0"),
            "Total users": ("SUM(Headline[users])", "#,0"),
            "Total sessions": ("SUM(Headline[sessions])", "#,0"),
            "Total purchases": ("SUM(Headline[purchases])", "#,0"),
            "Total revenue USD": ("SUM(Headline[revenue_usd])", "$#,0"),
            "Total revenue EUR": ("SUM(Headline[revenue_eur])", "#,0 €"),
            "Overall view to purchase": ("MAX(Headline[view_to_purchase])", "0.00%"),
        },
    },
    "SessionFunnel": {
        "view": "v_session_funnel",
        "cols": {"step_order": "i", "step": "s", "sessions": "i"},
        "sort": {"step": "step_order"},
        "measures": {
            "Funnel sessions": ("SUM(SessionFunnel[sessions])", "#,0"),
            "Share of all sessions": (
                "DIVIDE([Funnel sessions], CALCULATE([Funnel sessions], "
                "REMOVEFILTERS('SessionFunnel'), SessionFunnel[step_order] = 1))", "0.0%"),
        },
    },
    "CategoryFunnel": {
        "view": "v_category_funnel",
        "cols": {"category_l1": "s", "views": "i", "carts": "i", "purchases": "i",
                 "revenue_usd": "d", "view_to_purchase": "d", "cart_data_incomplete": "s"},
        "measures": {
            "Category views": ("SUM(CategoryFunnel[views])", "#,0"),
            "Category purchases": ("SUM(CategoryFunnel[purchases])", "#,0"),
            "Category view to purchase": ("DIVIDE([Category purchases], [Category views])", "0.00%"),
        },
    },
    "CategoryRevenue": {
        "view": "v_category_revenue",
        "cols": {"category_l1": "s", "category": "s", "purchases": "i", "revenue_usd": "d",
                 "revenue_rank": "i"},
        "measures": {"Category revenue USD": ("SUM(CategoryRevenue[revenue_usd])", "$#,0")},
    },
    "BrandRevenue": {
        "view": "v_brand_revenue",
        "cols": {"brand": "s", "purchases": "i", "revenue_usd": "d", "revenue_rank": "i"},
        "measures": {"Brand revenue USD": ("SUM(BrandRevenue[revenue_usd])", "$#,0")},
    },
    "DailyRevenue": {
        "view": "v_daily_revenue",
        "cols": {"full_date": "t", "day_name": "s", "views": "i", "purchases": "i", "revenue_usd": "d"},
        "measures": {
            "Daily revenue USD": ("SUM(DailyRevenue[revenue_usd])", "$#,0"),
            "Daily purchases": ("SUM(DailyRevenue[purchases])", "#,0"),
        },
    },
    "HourlyPurchases": {
        "view": "v_hourly_purchases",
        "cols": {"day_of_week": "i", "day_name": "s", "event_hour": "i", "purchases": "i",
                 "revenue_usd": "d"},
        "sort": {"day_name": "day_of_week"},
        "measures": {"Hourly purchases": ("SUM(HourlyPurchases[purchases])", "#,0")},
    },
    "MissedDemand": {
        "view": "v_missed_demand",
        "cols": {"product_id": "i", "category_code": "s", "brand": "s", "latest_price_usd": "d",
                 "views": "i", "purchases": "i", "view_to_purchase": "d", "missed_rank": "i"},
        "measures": {},
    },
    "Quality": {
        "view": "v_quality",
        "cols": {"run_date": "t", "run_id": "s", "raw_rows": "i", "silver_rows": "i",
                 "rejected_rows": "i", "duplicate_rows": "i", "error_rate_pct": "d",
                 "tests_pass": "i", "tests_warn": "i", "tests_fail": "i",
                 "silver_duration_sec": "d"},
        "measures": {
            "Rejected rows": ("SUM(Quality[rejected_rows])", "#,0"),
            "Duplicate rows": ("SUM(Quality[duplicate_rows])", "#,0"),
            "Failed tests": ("SUM(Quality[tests_fail])", "#,0"),
        },
    },
    "Performance": {
        "view": "v_performance",
        "cols": {"label": "s", "task_id": "s", "runs": "i", "avg_sec": "d", "min_sec": "d",
                 "max_sec": "d"},
        "measures": {
            "Average seconds": ("MAX(Performance[avg_sec])", "0.0"),
            "Slowest seconds": ("MAX(Performance[max_sec])", "0.0"),
        },
    },
}

NAME_OK = re.compile(r"^[A-Za-z][A-Za-z0-9 ]*$")
# Model object kinds and DAX keywords. Power BI refused SUM(KPI[events]): "The syntax for
# 'KPI' is incorrect". Measures quote table names anyway; table names avoid these words too.
RESERVED = {
    "kpi", "measure", "measures", "column", "columns", "table", "tables", "partition", "model",
    "database", "role", "perspective", "culture", "expression", "relationship", "hierarchy", "level",
    "calculationgroup", "annotation", "define", "evaluate", "order", "by", "start", "at", "asc", "desc",
    "var", "return", "true", "false", "not", "and", "or", "in", "blank", "date", "time", "datetime",
    "currency", "integer", "int64", "double", "decimal", "string", "boolean", "variant", "numeric",
    "calendar", "column", "if", "switch", "values", "filter", "all", "row",
}


def check_names() -> list[str]:
    """Naming rules Power BI Desktop enforces when it loads the model.

    The TMDL library accepts these models, but Desktop refuses to open them, so the
    generator stops before writing anything. Names are compared ignoring case.
    """
    problems = []
    tables = {t.casefold(): t for t in TABLES}
    if len(tables) != len(TABLES):
        problems.append("two tables have the same name")
    for t in TABLES:
        if t.casefold() in RESERVED:
            problems.append(f"table {t}: '{t}' is a model keyword, use another name")
    columns = {}
    for t, spec in TABLES.items():
        seen = set()
        for c in spec["cols"]:
            if c.casefold() in seen:
                problems.append(f"{t}: column {c} twice")
            seen.add(c.casefold())
            columns.setdefault(c.casefold(), f"{t}[{c}]")
    measures = {}
    for t, spec in TABLES.items():
        for m in spec["measures"]:
            key = m.casefold()
            if not NAME_OK.match(m):
                problems.append(f"measure '{m}': use only letters, digits and spaces")
            if key in measures:
                problems.append(f"measure '{m}' in {t} and {measures[key]}")
            if key in columns:
                problems.append(f"measure '{m}' in {t} has the name of column {columns[key]}")
            if key in tables:
                problems.append(f"measure '{m}' in {t} has the name of a table")
            measures[key] = t
    return problems


TMDL_TYPE = {"i": "int64", "s": "string", "d": "double", "t": "dateTime"}
TMDL_FMT = {"i": "#,0", "d": "#,0.00", "t": "yyyy-mm-dd"}


def q(name: str) -> str:
    """Quote a TMDL name when it has spaces."""
    return f"'{name}'" if " " in name else name


def stable_id(*parts: str) -> str:
    """Same input -> same 20-char id, so regenerating gives a clean git diff."""
    return uuid.uuid5(uuid.NAMESPACE_URL, "rees46/" + "/".join(parts)).hex[:20]


# ---------------------------------------------------------------- semantic model
def table_tmdl(name: str, spec: dict) -> str:
    lines = [f"table {name}", ""]
    for m_name, (expr, fmt) in spec["measures"].items():
        # always quote table names in DAX: 'Headline'[events] (an unquoted KPI[events] was refused)
        expr = re.sub(r"(?<![\w'])([A-Za-z]\w*)\[", r"'\1'[", expr)
        lines += [f"\tmeasure {q(m_name)} = {expr}", f"\t\tformatString: {fmt}", ""]
    for col, kind in spec["cols"].items():
        lines += [f"\tcolumn {col}", f"\t\tdataType: {TMDL_TYPE[kind]}"]
        if kind in TMDL_FMT:
            lines.append(f"\t\tformatString: {TMDL_FMT[kind]}")
        lines.append("\t\tsummarizeBy: none")
        lines.append(f"\t\tsourceColumn: {col}")
        if col in spec.get("sort", {}):
            lines.append(f"\t\tsortByColumn: {spec['sort'][col]}")
        lines.append("")
    lines += [
        f"\tpartition {name} = m",
        "\t\tmode: import",
        "\t\tsource =",
        "\t\t\t\tlet",
        "\t\t\t\t    Source = Sql.Database(DwServer, DwDatabase),",
        f'\t\t\t\t    Data = Source{{[Schema = "bi", Item = "{spec["view"]}"]}}[Data]',
        "\t\t\t\tin",
        "\t\t\t\t    Data",
        "",
    ]
    return "\n".join(lines)


def write_model(root: Path) -> None:
    d = root / "definition"
    (d / "tables").mkdir(parents=True)
    (root / "definition.pbism").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json",
        "version": "4.2",
        "settings": {},
    }, indent=2))
    (root / ".platform").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "SemanticModel", "displayName": NAME},
        "config": {"version": "2.0", "logicalId": str(uuid.uuid5(uuid.NAMESPACE_URL, "rees46/model"))},
    }, indent=2))
    (d / "database.tmdl").write_text("database\n\tcompatibilityLevel: 1601\n")
    model = ["model Model", "\tculture: en-US", "\tdefaultPowerBIDataSourceVersion: powerBI_V3",
             "\tdiscourageImplicitMeasures", "\tsourceQueryCulture: en-US",
             "\tdataAccessOptions", "\t\tlegacyRedirects", "\t\treturnErrorValuesAsNull", "",
             'annotation __PBI_TimeIntelligenceEnabled = 0', ""]
    model += [f"ref table {t}" for t in TABLES] + [""]
    (d / "model.tmdl").write_text("\n".join(model))
    (d / "expressions.tmdl").write_text(
        f'expression DwServer = "{SERVER}" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]\n'
        "\tlineageTag: " + str(uuid.uuid5(uuid.NAMESPACE_URL, "rees46/DwServer")) + "\n\n"
        f'expression DwDatabase = "{DATABASE}" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]\n'
        "\tlineageTag: " + str(uuid.uuid5(uuid.NAMESPACE_URL, "rees46/DwDatabase")) + "\n"
    )
    for name, spec in TABLES.items():
        (d / "tables" / f"{name}.tmdl").write_text(table_tmdl(name, spec))


# ---------------------------------------------------------------- report
VC = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.0.0/schema.json"


def lit(value: str) -> dict:
    return {"expr": {"Literal": {"Value": value}}}


def col(table: str, column: str) -> dict:
    return {"field": {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": column}},
            "queryRef": f"{table}.{column}", "nativeQueryRef": column}


def msr(table: str, measure: str) -> dict:
    return {"field": {"Measure": {"Expression": {"SourceRef": {"Entity": table}}, "Property": measure}},
            "queryRef": f"{table}.{measure}", "nativeQueryRef": measure}


def title_objects(text: str) -> dict:
    return {"title": [{"properties": {"show": lit("true"), "text": lit(f"'{text}'")}}]}


def visual(vid, x, y, w, h, vtype, roles, title=None, sort=None, objects=None) -> dict:
    v: dict = {"visualType": vtype,
               "query": {"queryState": {r: {"projections": p} for r, p in roles.items()}},
               "drillFilterOtherVisuals": True}
    if sort:
        field, direction = sort
        v["query"]["sortDefinition"] = {"sort": [{"field": field["field"], "direction": direction}],
                                        "isDefaultSort": True}
    if objects:
        v["objects"] = objects
    if title:
        v["visualContainerObjects"] = title_objects(title)
    return {"$schema": VC, "name": vid,
            "position": {"x": x, "y": y, "z": 1000, "width": w, "height": h, "tabOrder": 1000},
            "visual": v}


def textbox(vid, x, y, w, h, text, size="14pt", bold=False) -> dict:
    style = {"fontSize": size}
    if bold:
        style["fontWeight"] = "bold"
    return {"$schema": VC, "name": vid,
            "position": {"x": x, "y": y, "z": 0, "width": w, "height": h, "tabOrder": 0},
            "visual": {"visualType": "textbox",
                       "objects": {"general": [{"properties": {"paragraphs": [
                           {"textRuns": [{"value": text, "textStyle": style}]}]}}]},
                       "drillFilterOtherVisuals": True}}


# show whole numbers (10,598,386), not Power BI's automatic "11M" / "0M"
FULL_NUMBERS = {"labels": [{"properties": {"labelDisplayUnits": lit("1D")}}]}


# cards: whole numbers at 24 pt, so 10,598,386 fits the 200 px card (the default size cut it to "10,59...")
CARD_LABELS = {"labels": [{"properties": {"labelDisplayUnits": lit("1D"), "fontSize": lit("24D")}}]}


def card(vid, x, y, table, measure) -> dict:
    return visual(vid, x, y, 200, 110, "card", {"Values": [msr(table, measure)]}, objects=CARD_LABELS)


def pages() -> list[tuple[str, str, list[dict]]]:
    p1 = "funnel"
    # (visual id seed, measure): the seeds are the first measure names, so the visual
    # folders keep their names and a zip unpacked over an older copy leaves no stale visual
    kpis = [("Events", "Total events"), ("Users", "Total users"), ("Sessions", "Total sessions"),
            ("Purchases", "Total purchases"), ("Revenue USD", "Total revenue USD"),
            ("View to purchase", "Overall view to purchase")]
    v1 = [textbox(stable_id(p1, "title"), 20, 10, 1240, 50,
                  "Q1  Where do shoppers drop off between viewing and buying?", "20pt", True)]
    v1 += [card(stable_id(p1, seed), 20 + i * 208, 70, "Headline", m) for i, (seed, m) in enumerate(kpis)]
    v1.append(visual(stable_id(p1, "funnel"), 20, 195, 610, 430, "funnel",
                     {"Category": [col("SessionFunnel", "step")],
                      "Y": [msr("SessionFunnel", "Funnel sessions")]},
                     title="Sessions per funnel step", objects=FULL_NUMBERS))
    cat_rate = msr("CategoryFunnel", "Category view to purchase")
    v1.append(visual(stable_id(p1, "catrate"), 650, 195, 610, 430, "clusteredBarChart",
                     {"Category": [col("CategoryFunnel", "category_l1")], "Y": [cat_rate]},
                     title="View to purchase rate by category", sort=(cat_rate, "Descending")))
    v1.append(textbox(stable_id(p1, "note"), 20, 640, 1240, 60,
                      "Note: cart events are incomplete in the source data (some categories have more "
                      "purchases than carts), so compare categories with the view to purchase rate.",
                      "11pt"))

    p2 = "revenue"
    cr = msr("CategoryRevenue", "Category revenue USD")
    br = msr("BrandRevenue", "Brand revenue USD")
    v2 = [textbox(stable_id(p2, "title"), 20, 10, 1240, 50,
                  "Q2  Which categories and brands bring the revenue?", "20pt", True),
          visual(stable_id(p2, "cat"), 20, 70, 610, 380, "clusteredBarChart",
                 {"Category": [col("CategoryRevenue", "category")], "Y": [cr]},
                 title="Top 15 categories by revenue (USD)", sort=(cr, "Descending")),
          visual(stable_id(p2, "brand"), 650, 70, 610, 380, "clusteredBarChart",
                 {"Category": [col("BrandRevenue", "brand")], "Y": [br]},
                 title="Top 15 brands by revenue (USD)", sort=(br, "Descending")),
          visual(stable_id(p2, "daily"), 20, 465, 1240, 240, "lineChart",
                 {"Category": [col("DailyRevenue", "full_date")],
                  "Y": [msr("DailyRevenue", "Daily revenue USD")]},
                 title="Revenue per day, October 2019 (USD)")]

    p3 = "timing"
    md = [col("MissedDemand", c) for c in
          ("product_id", "category_code", "brand", "latest_price_usd", "views", "purchases",
           "view_to_purchase")]
    v3 = [textbox(stable_id(p3, "title"), 20, 10, 1240, 50,
                  "Q3  When do people buy, and which popular products do not sell?", "20pt", True),
          visual(stable_id(p3, "matrix"), 20, 70, 1240, 300, "pivotTable",
                 {"Rows": [col("HourlyPurchases", "day_name")],
                  "Columns": [col("HourlyPurchases", "event_hour")],
                  "Values": [msr("HourlyPurchases", "Hourly purchases")]},
                 title="Purchases by weekday and hour (UTC)"),
          visual(stable_id(p3, "missed"), 20, 385, 1240, 320, "tableEx", {"Values": md},
                 title="25 products with 500+ views and the lowest view to purchase rate",
                 sort=(md[6], "Ascending"))]

    p4 = "quality"
    qc = [col("Quality", c) for c in
          ("run_date", "raw_rows", "silver_rows", "rejected_rows", "duplicate_rows",
           "error_rate_pct", "tests_pass", "tests_fail")]
    v4 = [textbox(stable_id(p4, "title"), 20, 10, 1240, 50,
                  "Data quality and performance", "20pt", True),
          card(stable_id(p4, "rej"), 20, 70, "Quality", "Rejected rows"),
          card(stable_id(p4, "dup"), 228, 70, "Quality", "Duplicate rows"),
          card(stable_id(p4, "fail"), 436, 70, "Quality", "Failed tests"),
          visual(stable_id(p4, "perf"), 650, 70, 610, 330, "clusteredColumnChart",
                 {"Category": [col("Performance", "task_id")], "Series": [col("Performance", "label")],
                  "Y": [msr("Performance", "Average seconds")]},
                 title="Average seconds per task: before vs after incremental gold"),
          visual(stable_id(p4, "runs"), 20, 410, 1240, 295, "tableEx", {"Values": qc},
                 title="Every daily run", sort=(qc[0], "Ascending"))]
    return [(stable_id(p1), "1 Funnel", v1), (stable_id(p2), "2 Revenue drivers", v2),
            (stable_id(p3), "3 Timing and missed demand", v3),
            (stable_id(p4), "4 Quality and performance", v4)]


def write_report(root: Path) -> None:
    d = root / "definition"
    d.mkdir(parents=True)
    (root / "definition.pbir").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/1.0.0/schema.json",
        "version": "4.0",
        "datasetReference": {"byPath": {"path": f"../{NAME}.SemanticModel"}},
    }, indent=2))
    (root / ".platform").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "Report", "displayName": NAME},
        "config": {"version": "2.0", "logicalId": str(uuid.uuid5(uuid.NAMESPACE_URL, "rees46/report"))},
    }, indent=2))
    (d / "version.json").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json",
        "version": "2.0.0"}, indent=2))
    theme = "CY24SU10"
    (d / "report.json").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/1.3.0/schema.json",
        "layoutOptimization": "None",
        "themeCollection": {"baseTheme": {"name": theme, "reportVersionAtImport": "5.61",
                                          "type": "SharedResources"}},
        "resourcePackages": [{"name": "SharedResources", "type": "SharedResources",
                              "items": [{"name": theme, "path": f"BaseThemes/{theme}.json",
                                         "type": "BaseTheme"}]}],
        "settings": {"useStylableVisualContainerHeader": True,
                     "defaultDrillFilterOtherVisuals": True,
                     "useEnhancedTooltips": True},
    }, indent=2))
    theme_dir = root / "StaticResources" / "SharedResources" / "BaseThemes"
    theme_dir.mkdir(parents=True)
    shutil.copy(HERE / "theme" / f"{theme}.json", theme_dir / f"{theme}.json")
    page_list = pages()
    (d / "pages").mkdir()
    (d / "pages" / "pages.json").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json",
        "pageOrder": [p[0] for p in page_list], "activePageName": page_list[0][0]}, indent=2))
    for pid, display, visuals in page_list:
        pdir = d / "pages" / pid
        (pdir / "visuals").mkdir(parents=True)
        (pdir / "page.json").write_text(json.dumps({
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/1.4.0/schema.json",
            "name": pid, "displayName": display, "displayOption": "FitToPage",
            "height": 720, "width": 1280}, indent=2))
        for i, v in enumerate(visuals):
            v["position"]["z"] = v["position"]["tabOrder"] = i * 1000
            (pdir / "visuals" / v["name"]).mkdir()
            (pdir / "visuals" / v["name"] / "visual.json").write_text(json.dumps(v, indent=2,
                                                                                  ensure_ascii=False))


def main() -> None:
    problems = check_names()
    if problems:
        raise SystemExit("Power BI would refuse this model:\n  " + "\n  ".join(problems))
    for sub in (f"{NAME}.SemanticModel", f"{NAME}.Report"):
        shutil.rmtree(HERE / sub, ignore_errors=True)
    write_model(HERE / f"{NAME}.SemanticModel")
    write_report(HERE / f"{NAME}.Report")
    (HERE / f"{NAME}.pbip").write_text(json.dumps({
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json",
        "version": "1.0",
        "artifacts": [{"report": {"path": f"{NAME}.Report"}}],
        "settings": {"enableAutoRecovery": True},
    }, indent=2))
    print(f"written {HERE / (NAME + '.pbip')}")


if __name__ == "__main__":
    main()
