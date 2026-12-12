"""Builds the report PDF from report.md and the results of the last run.

    python report/render.py        # writes report/raft-election-report.pdf

No number in the report is typed by hand. Every [[table.row.column:format]]
in report.md is filled from results/*_summary.csv (or summary.csv and
paired.csv), and __MAIN_TABLE__ and __TIMEOUT_TABLE__ are built from the same
files. A placeholder that names a missing value stops the build. Needs
pandoc, node and Playwright's Chromium.
"""
from __future__ import annotations

import math
import re
import subprocess
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
RESULTS = ROOT / "results"
sys.path.insert(0, str(ROOT / "experiments"))
import settings as S               # noqa: E402


RUN_FILES = ("runs.csv", "size_sweep.csv", "timeout_sweep.csv",
             "latency_sweep.csv", "latency_check.csv")
SUMMARIES = ("summary.csv", "size_summary.csv", "timeout_summary.csv", "latency_summary.csv")


def outside_interval() -> tuple[int, int]:
    """How many predicted means fall outside the 95% interval of their
    measurement, over every configuration (time and messages)."""
    total = outside = 0
    for f in SUMMARIES:
        for r in pd.read_csv(RESULTS / f).to_dict("records"):
            for m in ("time", "msgs"):
                mean, th, ci = r.get(f"{m}_mean"), r.get(f"{m}_theory"), r.get(f"{m}_ci")
                if mean is None or pd.isna(mean) or math.isinf(th):
                    continue
                total += 1
                outside += abs(mean - th) > ci
    return total, outside


def load_tables() -> dict[str, dict[str, dict]]:
    runs = pd.read_csv(RESULTS / "runs.csv")
    s2 = runs[runs.config == "scenario_2"]
    split = s2[s2.election_rounds > 1].election_time
    total = sum(len(pd.read_csv(RESULTS / f)) for f in RUN_FILES)
    unsafe = sum(int((~pd.read_csv(RESULTS / f).safety_ok).sum()) for f in RUN_FILES)
    if unsafe:
        raise SystemExit(f"{unsafe} runs violated safety: the report text says none did")
    n_compared, n_outside = outside_interval()
    tables = {
        "main": {r["scenario"]: r for r in pd.read_csv(RESULTS / "summary.csv").to_dict("records")},
        "size": {str(r["replicas"]): r for r in pd.read_csv(RESULTS / "size_summary.csv").to_dict("records")},
        "timeout": {r["timeout"]: r for r in pd.read_csv(RESULTS / "timeout_summary.csv").to_dict("records")},
        "paired": {"all": pd.read_csv(RESULTS / "paired.csv").to_dict("records")[0]},
        "latency": {str(r["latency"]): r for r in pd.read_csv(RESULTS / "latency_summary.csv").to_dict("records")},
        "check": {str(r["latency"]): r for r in pd.read_csv(RESULTS / "latency_check_summary.csv").to_dict("records")},
        "x": {"runs": S.RUNS, "all_runs": f"{total:,}", "s2_splits": len(split),
              "s2_split_min": int(split.min()), "s2_split_max": int(split.max()),
              "n_compared": n_compared, "n_outside": n_outside,
              "check_seeds": f"{len(S.CHECK_SEEDS):,}"},
    }
    return tables


def fill(text: str, tables) -> str:
    def one(m):
        table, row, col, spec = m.group(1), m.group(2), m.group(3), m.group(4)
        if table == "x":
            value = tables["x"][row]
        else:
            try:
                value = tables[table][row][col]
            except KeyError:
                raise SystemExit(f"no value for [[{m.group(0)[2:-2]}]]")
        if spec is None:
            return str(value)
        if spec == "d":
            return str(int(value))
        return format(value, spec)
    pattern = r"\[\[(\w+)\.([\w-]+)(?:\.(\w+))?(?::([^\]]+))?\]\]"
    return re.sub(pattern, one, text)


def main_table(tables) -> str:
    names = {"baseline": "Baseline, 3", "scenario_1": "Scenario 1, 5",
             "scenario_2": "Scenario 2, 3, crash"}
    lines = ["| | Election time, mean [95% CI] | Theory | Median | Wait for 1st timer + rest "
             "| Messages, mean [95% CI] | Theory | Rival candidate, measured (theory) "
             "| Lost first term, measured (theory) | One leader per term |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    for key, r in tables["main"].items():
        lines.append(
            f"| {names[key]} | {r['time_mean']:.1f} [±{r['time_ci']:.1f}] | {r['time_theory']:.1f} "
            f"| {r['time_median']:g} | {r['wait_mean']:.1f} + {r['rest_mean']:.1f} "
            f"| {r['msgs_mean']:.2f} [±{r['msgs_ci']:.2f}] | {r['msgs_theory']:.2f} "
            f"| {r['extra_rate']:.1%} ({r['extra_theory']:.1%}) "
            f"| {r['split_rate']:.1%} ({r['split_theory']:.2%}) "
            f"| {r['safety_ok']}/{r['runs']} |")
    return "\n".join(lines)


def timeout_table(tables) -> str:
    lines = ["| Timeout range | Elected | Re-election time, mean [95% CI] | Theory "
             "| Median [max] | Lost first term, measured (theory) | Messages, mean (theory) |",
             "|---|---|---|---|---|---|---|"]
    for key, r in tables["timeout"].items():
        if r["converged"] == 0:
            lines.append(f"| {key} | 0/{r['runs']} | no leader within {S.MAX_TICKS:,} ticks "
                         f"| never | - | 100% ({r['split_theory']:.0%}) | - (never) |")
            continue
        th = "never" if math.isinf(r["time_theory"]) else f"{r['time_theory']:.1f}"
        lines.append(
            f"| {key} | {r['converged']}/{r['runs']} | {r['time_mean']:.1f} [±{r['time_ci']:.1f}] "
            f"| {th} | {r['time_median']:g} [{r['time_max']:g}] "
            f"| {r['split_rate']:.1%} ({r['split_theory']:.1%}) "
            f"| {r['msgs_mean']:.2f} ({r['msgs_theory']:.2f}) |")
    return "\n".join(lines)


def main() -> None:
    tables = load_tables()
    text = (HERE / "report.md").read_text()
    text = text.replace("__MAIN_TABLE__", main_table(tables))
    text = text.replace("__TIMEOUT_TABLE__", timeout_table(tables))
    text = fill(text, tables)
    left = re.findall(r"\[\[[^\]]*\]\]|__\w+__", text)
    if left:
        raise SystemExit(f"unfilled placeholders: {left}")

    html = HERE / "raft-election-report.html"
    pdf = HERE / "raft-election-report.pdf"
    subprocess.run(["pandoc", "-f", "markdown", "-t", "html5", "-s",
                    "--css", "report.css", "-o", str(html)],
                   input=text, text=True, check=True, cwd=HERE)
    subprocess.run(["node", "-e", f"""
      const {{chromium}} = require('playwright');
      (async () => {{
        const browser = await chromium.launch();
        const page = await browser.newPage();
        await page.goto('file://{html}');
        await page.pdf({{path: '{pdf}', format: 'A4', printBackground: true}});
        await browser.close();
      }})();
    """], check=True)
    html.unlink()
    (HERE / "report-filled.md").write_text(text)
    print(f"{pdf} written")


if __name__ == "__main__":
    main()
