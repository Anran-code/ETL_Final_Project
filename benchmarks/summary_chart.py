"""Draw a standalone SVG of adapter times using only the standard library."""
import json
from xml.etree import ElementTree as ET


def write_chart(summary, path):
    reports = summary["reports"]
    all_rows = [row for report in reports for row in report["rows"]]
    largest = max((row["max_ms"] or 0 for row in all_rows), default=0)
    height = 150 + 28 * len(all_rows) + 54 * len(reports[0]["cases"])
    root = ET.Element("svg", xmlns="http://www.w3.org/2000/svg", width="1120",
                      height=str(height), viewBox=f"0 0 1120 {height}", role="img")

    def label(x, y, content, **attrs):
        ET.SubElement(root, "text", x=str(x), y=str(y), **attrs).text = content

    ET.SubElement(root, "title").text = "Query execution times by target and parameter set"
    ET.SubElement(root, "desc").text = "Dots show medians. Lines show the observed minimum and maximum."
    ET.SubElement(root, "rect", width="100%", height="100%", fill="#fff")
    root.set("font-family", "Arial, sans-serif")
    root.set("font-size", "15")
    root.set("fill", "#192c3c")
    label(22, 34, "Query execution times", **{"font-size": "25", "font-weight": "bold"})
    kind = {"artificial": "Artificial sample", "snapshot": "Formal snapshot", "unverified": "Unverified data"}
    status = "Complete" if summary["complete"] else "Partial results (successful measurements only)"
    label(22, 61, f"{kind[summary['dataset_kind']]}  |  {reports[0]['snapshot_id']}  |  {status}")
    label(22, 87, f"Adapter time (ms)   •   dot = median, line = min–max   •   limit {reports[0]['limit']}"
          f"   •   {reports[0]['repeats']} planned measurements; warmup excluded")
    by_case = {}
    for number, report in enumerate(reports, 1):
        for row in report["rows"]:
            target = report["targets"][row["target"]]
            name = f"{target['engine']} / {target['layout']}"
            if len(reports) > 1:
                name = f"Run {number}: {name}"
            by_case.setdefault(row["case_index"], []).append((name, row))
    y = 121
    for index, items in by_case.items():
        case = reports[0]["cases"][index]
        params = json.dumps(case["params"], ensure_ascii=False, sort_keys=True)
        label(22, y, f"{case['query_id']}   {params}", **{"font-weight": "bold"})
        y += 28
        for name, row in items:
            label(30, y, name)
            if row["median_ms"] is None:
                label(302, y, "No successful measurement", fill="#995527")
            else:
                def position(value):
                    return 302 + 476 * value / (largest or 1)

                low, middle, high = (row[key] for key in ("min_ms", "median_ms", "max_ms"))
                ET.SubElement(root, "line", x1=str(position(low)), x2=str(position(high)), y1=str(y - 5),
                              y2=str(y - 5), stroke="#317d79", **{"stroke-width": "3"})
                ET.SubElement(root, "circle", cx=str(position(middle)), cy=str(y - 5), r="5", fill="#155d59")
                label(800, y, f"{middle:,.2f}  [{low:,.2f} – {high:,.2f}]  n={len(row['measurements'])}")
            y += 28
        y += 26
    path.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(root).write(path, encoding="utf-8", xml_declaration=True)
