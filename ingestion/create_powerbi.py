"""Create an editable Power BI Desktop project beside the local report data."""
from ingestion.environment import DATABASE, DATA
import json
import argparse
from pathlib import Path

BASE = "https://developer.microsoft.com/json-schemas/fabric/"
ROOT = DATA
PROJECT = ROOT / "PowerBI-Direct"
REPORT = PROJECT / "Daily.Report"
MODEL = PROJECT / "Daily.SemanticModel"
DEFINITION = REPORT / "definition"


def write(file, schema, **content):
    file.parent.mkdir(parents=True, exist_ok=True)
    if schema:
        content = {"$schema": BASE + schema + "/schema.json", **content}
    file.write_text(json.dumps(content, indent=2, ensure_ascii=False), encoding="utf-8")


def table(name, fields, metrics, snapshot=True):
    columns = [{"name": col, "dataType": typ, "sourceColumn": col,
                "summarizeBy": "none", **({"formatString": "yyyy-MM-dd"} if typ == "dateTime" else {})}
               for col, typ in fields]
    query = [
        "let",
        f'    Source = PostgreSQL.Database("localhost:5432", "{DATABASE}"),',
        '    Report = Source{[Schema="reporting",Item="bi_' + name.lower() + '"]}[Data]',
        "in", "    Report",
    ]
    for column in columns:
        if column["name"].endswith(" WIB"):
            column["formatString"] = "yyyy-MM-dd HH:mm:ss"
    if snapshot:
        columns.append({"name": "Snapshot", "sourceColumn": "Snapshot", "dataType": "dateTime",
                    "formatString": "yyyy-MM-dd", "summarizeBy": "none"})
    return {"name": name, "columns": columns,
            "partitions": [{"name": name, "mode": "directQuery",
                            "source": {"type": "m", "expression": query}}],
            "measures": [{"name": key, "expression": value, "formatString": fmt}
                         for key, (value, fmt) in metrics.items()]}


def expression(value):
    return {"expr": {"Literal": {"Value": "'" + value.replace("'", "''") + "'"}}}


def page(index, entity, metrics, date, filters, trend, breakdown, *, definition=DEFINITION, detail=None):
    key = f"{index:020x}"
    folder = definition / "pages" / key
    write(folder / "page.json", "item/report/definition/page/2.0.0",
          name=key, displayName=entity,
          objects={"pageRefresh": [{"properties": {
              "show": {"expr": {"Literal": {"Value": "true"}}},
              "duration": expression("00:05:00")
          }}]}, displayOption="FitToPage", width=1280, height=800)
    def visual(n, kind, title, rect, **roles):
        uid = f"{index:02x}{n:018x}"
        state = {}
        for role, fields in roles.items():
            projections = []
            for col in fields:
                field_type = "Measure" if col in metrics else "Column"
                field = {field_type: {"Expression": {"SourceRef": {"Entity": entity}}, "Property": col}}
                projections.append({"field": field, "queryRef": f"{entity}.{col}", "nativeQueryRef": col})
            state[role] = {"projections": projections}
        x, y, w, h = rect
        props = {"show": {"expr": {"Literal": {"Value": "true"}}}, "text": expression(title)}
        write(folder / "visuals" / uid / "visual.json", "item/report/definition/visualContainer/2.3.0",
              name=uid, position={"x": x, "y": y, "width": w, "height": h, "z": n, "tabOrder": n},
              visual={"visualType": kind, "query": {"queryState": state},
                      "visualContainerObjects": {"title": [{"properties": props}]}})
    names = list(metrics)
    slicers = [date, *filters]
    width = 1248 // len(slicers)
    for i, col in enumerate(slicers):
        visual(1+i, "slicer", col, (16+i*width, 10, width-8, 114), Values=[col])
    for i, metric in enumerate(names):
        visual(5+i, "card", metric, (16+312*i, 136, 304, 112), Values=[metric])
    visual(10, "clusteredColumnChart", trend+" by date", (16, 262, 764, 280),
           Category=[date], Y=[trend])
    visual(11, "clusteredBarChart", breakdown[1]+" by "+breakdown[0], (792, 262, 464, 280),
           Category=[breakdown[0]], Y=[breakdown[1]])
    detail = detail or [date] + (["Status"] if entity == "Transactions" else []) + names + ["Snapshot"]
    visual(12, "tableEx", entity+" | Details", (16, 554, 1240, 232), Values=detail)
    return key


def monitoring_pages(definition):
    common = [("Run date", "dateTime"), ("DAG", "string"), ("Run ID", "string"),
              ("State", "string"), ("Milliseconds", "int64"),
              ("Started WIB", "dateTime"), ("Ended WIB", "dateTime")]
    tables, keys = [], []
    for i, entity in enumerate(("Runs", "Tasks"), start=1):
        metrics = {
            f"Total {entity.lower()}": (f"COUNTROWS({entity})", "#,0"),
            "Failed " + entity.lower(): (f'COALESCE(CALCULATE(COUNTROWS({entity}), KEEPFILTERS({entity}[State] = "failed")), 0)', "#,0"),
            "Success rate " + entity.lower(): (
                f'DIVIDE(COALESCE(CALCULATE(COUNTROWS({entity}), KEEPFILTERS({entity}[State] = "success")), 0), '
                f'CALCULATE(COUNTROWS({entity}), KEEPFILTERS({entity}[State] IN {{"success", "failed"}})))', "0.0%"),
            "Avg seconds " + entity.lower(): (f"AVERAGE({entity}[Milliseconds]) / 1000", "#,0.00"),
        }
        extra = ["Task"] if i == 2 else []
        tables.append(table(entity, common + [(c, "string") for c in extra], metrics, snapshot=False))
        keys.append(page(i, entity, metrics, "Run date", ["DAG", "State", *extra],
                         list(metrics)[0], ("Task" if extra else "DAG", list(metrics)[3]),
                         definition=definition, detail=["DAG", *extra, "State", "Started WIB", "Ended WIB",
                                                        list(metrics)[3], "Run ID"]))
    metrics = {
        "Publications": ('COALESCE(CALCULATE(COUNTROWS(Snapshots), Snapshots[Publication ID] > 0), 0)', "#,0"),
    }
    for label, column in [("Latest age in days", "Age days"), ("Latest sales lines", "Sales rows"),
                          ("Latest transactions", "Transaction rows")]:
        metrics[label] = (f"MAXX(TOPN(1, Snapshots, Snapshots[Publication ID], DESC), Snapshots[{column}])", "#,0")
    fields = [("Publication ID", "int64"), ("Published WIB", "dateTime"), ("Source", "string"),
              ("Age days", "int64"), ("Sales rows", "int64"), ("Transaction rows", "int64")]
    tables.append(table("Snapshots", fields, metrics))
    keys.append(page(3, "Snapshots", metrics, "Snapshot", ["Source"], "Latest sales lines",
                     ("Snapshot", "Latest transactions"), definition=definition,
                     detail=["Publication ID", "Snapshot", "Published WIB", "Age days", "Sales rows",
                             "Transaction rows", "Source"]))
    return tables, keys


def daily_pages():
    money, count = "#,0.00", "#,0"
    sales = {
        "Total sales": ("SUM(Sales[Sales cents]) / 100", money),
        "Units sold": ("SUM(Sales[Units])", count),
        "Sales lines": ("SUM(Sales[Lines])", count),
        "Average per line": ("DIVIDE([Total sales], [Sales lines])", money),
    }
    transactions = {
        "Successful amount": ("SUM(Transactions[Successful cents]) / 100", money),
        "Reported amount": ("SUM(Transactions[Reported cents]) / 100", money),
        "Transaction count": ("SUM(Transactions[Records])", count),
        "Success rate": ('DIVIDE(COALESCE(CALCULATE([Transaction count], KEEPFILTERS(Transactions[Status] = "SUCCESS")), 0), [Transaction count])', "0.0%"),
    }
    tables = [
        table("Sales", [("Sale date","dateTime"), ("Region","string"), ("Category","string"),
                        ("Lines","int64"), ("Units","int64"), ("Sales cents","int64")], sales),
        table("Transactions", [("Transaction date","dateTime"), ("Status","string"), ("Records","int64"),
                               ("Reported cents","int64"), ("Successful cents","int64")], transactions),
    ]
    keys = [page(1,"Sales",sales,"Sale date",["Region","Category"],"Total sales",("Category","Total sales")),
            page(2,"Transactions",transactions,"Transaction date",["Status"],"Reported amount",("Status","Transaction count"))]
    return tables, keys


def main():
    parser = argparse.ArgumentParser(description="Create a local PostgreSQL DirectQuery project.")
    parser.add_argument("--direct", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--monitoring", action="store_true", help="Create a separate pipeline monitoring report")
    args = parser.parse_args()
    name = "Pipeline" if args.monitoring else "Daily"
    project = ROOT / "PowerBI-Monitoring" if args.monitoring else PROJECT
    report = project / f"{name}.Report"
    model = project / f"{name}.SemanticModel"
    definition = report / "definition"
    if project.exists():
        raise SystemExit(f"Project exists. Open {project / (name + '.pbip')} or back it up before regenerating.")
    tables, keys = monitoring_pages(definition) if args.monitoring else daily_pages()
    write(model / "definition.pbism", "item/semanticModel/definitionProperties/1.0.0", version="1.0", settings={})
    write(model / "model.bim", None, name=name, compatibilityLevel=1600,
          model={"culture":"en-US","defaultPowerBIDataSourceVersion":"powerBI_V3","tables":tables})
    write(report / "definition.pbir", "item/report/definitionProperties/2.0.0",
          version="4.0", datasetReference={"byPath":{"path":f"../{name}.SemanticModel"}})
    write(definition / "version.json", "item/report/definition/versionMetadata/1.0.0", version="2.0.0")
    write(definition / "report.json", "item/report/definition/report/2.0.0",
          themeCollection={"baseTheme":{"name":"CY24SU06","reportVersionAtImport":"5.55","type":"SharedResources"}})
    write(definition / "pages" / "pages.json", "item/report/definition/pagesMetadata/1.0.0",
          pageOrder=keys, activePageName=keys[0])
    write(project / f"{name}.pbip", "pbip/pbipProperties/1.0.0", version="1.0",
          artifacts=[{"report":{"path":f"{name}.Report"}}], settings={"enableAutoRecovery":True})
    print(project / f"{name}.pbip")


if __name__ == "__main__":
    main()
