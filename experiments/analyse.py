"""Builds the tables and figures from the per-run data.

    python experiments/analyse.py

Reads results/runs.csv and the three sweeps. Writes summary.csv/.md,
paired.csv, size_summary, timeout_summary and latency_summary (.csv and .md),
comparison.png and extensions.png, all in results/.

Confidence intervals are 95%, mean ± 1.96 standard errors (normal
approximation; every group has 1000 runs).
"""
from __future__ import annotations

import math
import sys
from pathlib import Path

import matplotlib
import matplotlib.ticker
matplotlib.use("Agg")
import matplotlib.pyplot as plt          # noqa: E402
import numpy as np                       # noqa: E402
import pandas as pd                      # noqa: E402
from matplotlib.lines import Line2D      # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "experiments"))
import settings as S                     # noqa: E402
import theory as T                       # noqa: E402

RESULTS = ROOT / "results"
Z = 1.96
MEAN_PHASE = (S.CRASH_JITTER - 1) / 2    # crash jitter is uniform on 0..CRASH_JITTER-1


def ci(x: pd.Series) -> float:
    return Z * x.std() / math.sqrt(len(x))


def predict(replicas: int, crash: bool, timeout=None, latency=None) -> dict:
    lo, hi = timeout or S.ELECTION_TIMEOUT
    L = latency or S.LATENCY
    if crash:
        if replicas != 3:
            raise ValueError("the re-election theory covers 3-node clusters")
        th = T.reelection_3(lo, hi, L, MEAN_PHASE)
        return {"time": th["time"], "messages": th["messages"],
                "p_extra": th["p_split"], "p_split": th["p_split"]}
    th = T.cold_start(replicas, lo, hi, L)
    return {"time": th["time"], "messages": th["messages"],
            "p_extra": th["p_extra_candidate"], "p_split": th["p_split"]}


def describe(d: pd.DataFrame, pred: dict) -> dict:
    ok = d[d.converged]
    t = ok.election_time
    return {
        "runs": len(d),
        "converged": int(d.converged.sum()),
        "time_mean": t.mean(), "time_ci": ci(t), "time_sd": t.std(),
        "time_median": t.median(), "time_min": t.min(), "time_max": t.max(),
        "time_theory": pred["time"],
        "wait_mean": ok.time_to_first_candidate.mean(),
        "rest_mean": (t - ok.time_to_first_candidate).mean(),
        "msgs_mean": ok.messages.mean(), "msgs_ci": ci(ok.messages),
        "msgs_min": ok.messages.min(), "msgs_max": ok.messages.max(),
        "msgs_theory": pred["messages"],
        "delivered_mean": ok.delivered.mean(),
        "dropped_mean": ok.dropped.mean(),
        "crashed_sent_mean": ok.sent_by_crashed_node.mean(),
        "extra_rate": (ok.first_term_candidates > 1).mean(),
        "extra_theory": pred["p_extra"],
        "split_rate": (ok.election_rounds > 1).mean(),
        "split_theory": pred["p_split"],
        "lost_rounds_mean": (ok.election_rounds - 1).mean(),
        "safety_ok": int(d.safety_ok.sum()),
    }


def summarise_main(runs: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for name, cfg in S.SCENARIOS.items():
        d = runs[runs.config == name]
        rows.append({"scenario": name, "replicas": cfg["replicas"],
                     "leader_crash": cfg["crash_leader"],
                     **describe(d, predict(cfg["replicas"], cfg["crash_leader"]))})
    return pd.DataFrame(rows)


def paired(runs: pd.DataFrame) -> pd.DataFrame:
    """Baseline against Scenario 1, run by run (same seed, same timers for nodes 1-3)."""
    b = runs[runs.config == "baseline"].set_index("seed").election_time
    s = runs[runs.config == "scenario_1"].set_index("seed").election_time
    d = (b - s).dropna()
    return pd.DataFrame([{
        "pairs": len(d), "diff_mean": d.mean(), "diff_sd": d.std(), "diff_ci": ci(d),
        "z": d.mean() / (d.std() / math.sqrt(len(d))),
        "five_faster": int((d > 0).sum()), "equal": int((d == 0).sum()),
        "five_slower": int((d < 0).sum()),
        "diff_theory": predict(3, False)["time"] - predict(5, False)["time"],
    }])


def summarise_size(z: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame([{"replicas": n, **describe(z[z.replicas == n], predict(n, False))}
                         for n in S.SIZE_SWEEP])


def summarise_timeout(t: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for lo, hi in S.TIMEOUT_SWEEP:
        d = t[(t.timeout_lo == lo) & (t.timeout_hi == hi)]
        pred = predict(3, True, (lo, hi))
        if d.converged.any():
            row = describe(d, pred)
        else:
            row = {"runs": len(d), "converged": 0, "time_theory": pred["time"],
                   "split_theory": pred["p_split"], "msgs_theory": pred["messages"],
                   "safety_ok": int(d.safety_ok.sum()),
                   "rounds_without_leader": d.election_rounds.mean()}
        rows.append({"timeout": f"{lo}-{hi}", "lo": lo, "hi": hi, **row})
    return pd.DataFrame(rows)


def summarise_latency(d: pd.DataFrame, latencies=None) -> pd.DataFrame:
    return pd.DataFrame([{"latency": L, **describe(d[d.latency == L], predict(3, True, latency=L))}
                         for L in (latencies or S.LATENCY_SWEEP)])


# ---------------------------------------------------------------------------
# Markdown tables
# ---------------------------------------------------------------------------

def fmt(x, nd=1):
    if isinstance(x, float) and math.isinf(x):
        return "never"
    return f"{x:.{nd}f}"


def main_markdown(s: pd.DataFrame) -> str:
    lines = ["| Scenario | Runs | Election time, mean [95% CI] | Theory | Median [min-max] "
             "| Wait for 1st timeout + rest | Messages, mean [95% CI] | Theory "
             "| Rival candidate: measured / theory | Split vote: measured / theory "
             "| One leader per term |",
             "|---|---|---|---|---|---|---|---|---|---|---|"]
    names = {"baseline": "Baseline (3)", "scenario_1": "Scenario 1 (5)",
             "scenario_2": "Scenario 2 (3, leader crash)"}
    for r in s.itertuples():
        lines.append(
            f"| {names[r.scenario]} | {r.runs} "
            f"| {r.time_mean:.1f} [±{r.time_ci:.1f}] | {r.time_theory:.1f} "
            f"| {r.time_median:g} [{r.time_min:g}-{r.time_max:g}] "
            f"| {r.wait_mean:.1f} + {r.rest_mean:.1f} "
            f"| {r.msgs_mean:.2f} [±{r.msgs_ci:.2f}] | {r.msgs_theory:.2f} "
            f"| {r.extra_rate:.1%} / {r.extra_theory:.1%} "
            f"| {r.split_rate:.1%} / {r.split_theory:.2%} "
            f"| {r.safety_ok}/{r.runs} |")
    return "\n".join(lines) + "\n"


def size_markdown(s: pd.DataFrame) -> str:
    lines = ["| Replicas | Election time, mean [95% CI] | Theory | Messages, mean [95% CI] "
             "| Theory | 4(n-1) | Rival candidate: measured / theory | One leader per term |",
             "|---|---|---|---|---|---|---|---|"]
    for r in s.itertuples():
        lines.append(
            f"| {r.replicas} | {r.time_mean:.1f} [±{r.time_ci:.1f}] | {r.time_theory:.1f} "
            f"| {r.msgs_mean:.2f} [±{r.msgs_ci:.2f}] | {r.msgs_theory:.2f} | {4 * (r.replicas - 1)} "
            f"| {r.extra_rate:.1%} / {r.extra_theory:.1%} | {r.safety_ok}/{r.runs} |")
    return "\n".join(lines) + "\n"


def timeout_markdown(s: pd.DataFrame) -> str:
    lines = ["| Timeout range | Converged | Re-election time, mean [95% CI] | Theory "
             "| Median [max] | Split in 1st round: measured / theory "
             "| Lost rounds per run | Messages, mean | Theory | One leader per term |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    for r in s.itertuples():
        if r.converged == 0:
            lines.append(f"| {r.timeout} | 0/{r.runs} | none within {S.MAX_TICKS:,} ticks "
                         f"| never | - | 100% / {r.split_theory:.0%} "
                         f"| {r.rounds_without_leader:.0f} lost, no leader | - | never "
                         f"| {r.safety_ok}/{r.runs} |")
            continue
        lines.append(
            f"| {r.timeout} | {r.converged}/{r.runs} "
            f"| {r.time_mean:.1f} [±{r.time_ci:.1f}] | {fmt(r.time_theory)} "
            f"| {r.time_median:g} [{r.time_max:g}] "
            f"| {r.split_rate:.1%} / {r.split_theory:.1%} "
            f"| {r.lost_rounds_mean:.2f} | {r.msgs_mean:.2f} | {fmt(r.msgs_theory, 2)} "
            f"| {r.safety_ok}/{r.runs} |")
    return "\n".join(lines) + "\n"


def latency_markdown(s: pd.DataFrame) -> str:
    lines = ["| Message delay (ticks) | Re-election time, mean [95% CI] | Theory "
             "| Split in 1st round: measured / theory | Messages, mean | Theory "
             "| One leader per term |",
             "|---|---|---|---|---|---|---|"]
    for r in s.itertuples():
        lines.append(
            f"| {r.latency} | {r.time_mean:.1f} [±{r.time_ci:.1f}] | {r.time_theory:.1f} "
            f"| {r.split_rate:.1%} / {r.split_theory:.1%} "
            f"| {r.msgs_mean:.2f} | {r.msgs_theory:.2f} | {r.safety_ok}/{r.runs} |")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Figures
# ---------------------------------------------------------------------------

MEASURED = "#257de0"
THEORY = "#f47230"
INK = "#191919"
INK_2 = "#666666"
GRID = "#e6e6e6"


def style(ax) -> None:
    ax.grid(axis="y", color=GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def base_rc() -> None:
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 10,
        "axes.edgecolor": INK_2, "axes.labelcolor": INK, "axes.titlecolor": INK,
        "xtick.color": INK_2, "ytick.color": INK_2, "text.color": INK,
    })


def legend(fig, extra=()):
    handles = [
        Line2D([], [], marker="o", linestyle="", color=MEASURED, label="one run"),
        Line2D([], [], color=INK, linewidth=2, label="measured mean"),
        Line2D([], [], color=THEORY, linewidth=2, linestyle=(0, (3, 2)),
               marker="<", markersize=7, label="theory"),
        *extra,
    ]
    fig.legend(handles=handles, loc="lower center", ncol=len(handles), frameon=False,
               bbox_to_anchor=(0.5, -0.01), fontsize=9)


def plot_main(runs: pd.DataFrame, s: pd.DataFrame, out: Path) -> None:
    base_rc()
    fig, (ax_t, ax_m) = plt.subplots(1, 2, figsize=(10, 4.4), dpi=200,
                                     gridspec_kw={"width_ratios": [1.35, 1]})
    names = list(S.SCENARIOS)
    x = np.arange(len(names))
    rng = np.random.default_rng(0)   # horizontal jitter of the dots only

    for i, sc in enumerate(names):
        t = runs.loc[runs.scenario_name == sc, "election_time"].to_numpy()
        ax_t.scatter(i + rng.uniform(-0.24, 0.24, len(t)), t, s=5, color=MEASURED,
                     alpha=0.3, linewidth=0, zorder=2)
        ax_t.hlines(t.mean(), i - 0.3, i + 0.3, color=INK, linewidth=2, zorder=3)
        ax_t.scatter(i + 0.38, s.time_theory[i], marker="<", s=60, color=THEORY, zorder=4)
        ax_t.annotate(f"{t.mean():.0f}", (i - 0.3, t.mean()), xytext=(-4, 0),
                      textcoords="offset points", ha="right", va="center", fontsize=9)

    split = runs[(runs.scenario_name == "scenario_2") & (runs.election_rounds > 1)]
    if len(split):
        ax_t.annotate(f"{len(split)} split votes:\na second round",
                      (1.74, split.election_time.median()), xytext=(-30, 0),
                      textcoords="offset points", fontsize=8.5, color=INK_2,
                      ha="right", va="center",
                      arrowprops={"arrowstyle": "-", "color": INK_2, "lw": 0.8})
    ax_t.set_title("Election time per run", loc="left", fontsize=11, fontweight="bold")
    ax_t.set_ylabel("Ticks until all live replicas follow one leader")
    ax_t.set_ylim(0, runs.election_time.max() * 1.08)
    ax_t.set_xlim(-0.75, len(names) - 0.4)

    means = s.msgs_mean.to_numpy()
    ax_m.bar(x, means, width=0.5, color=MEASURED, zorder=2)
    for i in x:
        ax_m.hlines(s.msgs_theory[i], i - 0.33, i + 0.33, color=THEORY,
                    linewidth=2, linestyles=(0, (3, 2)), zorder=3)
        ax_m.annotate(f"{means[i]:.2f}", (i, means[i]), xytext=(0, 4),
                      textcoords="offset points", ha="center", fontsize=9)
    ax_m.set_title("Control messages per election (mean)", loc="left",
                   fontsize=11, fontweight="bold")
    ax_m.set_ylabel("Messages sent by live replicas")
    ax_m.set_ylim(0, max(means.max(), s.msgs_theory.max()) * 1.2)
    ax_m.yaxis.set_major_locator(matplotlib.ticker.MultipleLocator(4))

    for ax in (ax_t, ax_m):
        ax.set_xticks(x, [S.LABELS[n] for n in names], fontsize=9)
        ax.tick_params(axis="x", length=0)
        style(ax)
    legend(fig)
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def plot_extensions(size: pd.DataFrame, tout: pd.DataFrame, out: Path) -> None:
    base_rc()
    fig, (ax_m, ax_t, ax_r) = plt.subplots(1, 3, figsize=(11, 3.9), dpi=200,
                                           gridspec_kw={"width_ratios": [1, 1, 1.35]})
    n = size.replicas.to_numpy()

    def means_with_theory(ax, y, err, th, label_fmt):
        ax.errorbar(n, y, yerr=err, fmt="o", color=MEASURED, markersize=6,
                    capsize=3, zorder=3)
        ax.plot(n, th, color=THEORY, linewidth=2, linestyle=(0, (3, 2)), zorder=2)
        for xi, yi in zip(n, y):
            ax.annotate(label_fmt(yi), (xi, yi), xytext=(0, 8), textcoords="offset points",
                        ha="center", fontsize=8.5)
        ax.set_xticks(n)
        ax.set_xlabel("Replicas (cold start)")
        style(ax)

    means_with_theory(ax_m, size.msgs_mean, size.msgs_ci, size.msgs_theory, lambda v: f"{v:.1f}")
    ax_m.set_title("A. Messages per election", loc="left", fontsize=10.5, fontweight="bold")
    ax_m.set_ylim(0, size.msgs_mean.max() * 1.22)

    means_with_theory(ax_t, size.time_mean, size.time_ci, size.time_theory, lambda v: f"{v:.0f}")
    ax_t.set_title("B. Election time (ticks)", loc="left", fontsize=10.5, fontweight="bold")
    lo_t = size.time_theory.min()
    ax_t.set_ylim(lo_t - 25, size.time_mean.max() + 18)

    ok = tout[tout.converged > 0].reset_index(drop=True)
    xi = np.arange(len(tout))
    pos = {r.timeout: i for i, r in tout.iterrows()}
    xs = [pos[r] for r in ok.timeout]
    ax_r.errorbar(xs, ok.time_mean, yerr=ok.time_ci, fmt="o", color=MEASURED,
                  markersize=6, capsize=3, zorder=3)
    ax_r.plot(xs, ok.time_theory, color=THEORY, linewidth=2, linestyle=(0, (3, 2)), zorder=2)
    for x_, y_ in zip(xs, ok.time_mean):
        ax_r.annotate(f"{y_:.0f}", (x_, y_), xytext=(7, 4), textcoords="offset points",
                      fontsize=8.5)
    ax_r.set_yscale("log")
    ax_r.set_ylim(80, 3000)
    ax_r.set_xlim(-0.6, len(tout) - 0.4)
    for _, r in tout[tout.converged == 0].iterrows():
        ax_r.text(pos[r.timeout], 110, f"no leader\nin {S.MAX_TICKS:,}\nticks\n(theory:\nnever)",
                  ha="center", va="bottom", fontsize=8, color=INK_2)
    ax_r.yaxis.set_major_formatter(matplotlib.ticker.ScalarFormatter())
    ax_r.yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
    ax_r.set_yticks([100, 200, 500, 1000, 2000])
    ax_r.set_xticks(xi, list(tout.timeout), fontsize=8.5)
    ax_r.set_xlabel("Election timeout range (3 replicas, leader crash)")
    ax_r.set_title("C. Re-election time (ticks, log scale)", loc="left",
                   fontsize=10.5, fontweight="bold")
    style(ax_r)

    handles = [
        Line2D([], [], marker="o", color=MEASURED, linestyle="", label="measured mean, 95% CI"),
        Line2D([], [], color=THEORY, linewidth=2, linestyle=(0, (3, 2)), label="theory"),
    ]
    fig.legend(handles=handles, loc="lower center", ncol=2, frameon=False,
               bbox_to_anchor=(0.5, -0.01), fontsize=9)
    fig.tight_layout(rect=(0, 0.07, 1, 1))
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def main() -> None:
    runs = pd.read_csv(RESULTS / "runs.csv")
    runs["scenario_name"] = runs.config
    size = pd.read_csv(RESULTS / "size_sweep.csv")
    tout = pd.read_csv(RESULTS / "timeout_sweep.csv")
    lat = pd.read_csv(RESULTS / "latency_sweep.csv")
    chk = pd.read_csv(RESULTS / "latency_check.csv")

    s = summarise_main(runs)
    p = paired(runs)
    zs = summarise_size(size)
    ts = summarise_timeout(tout)
    ls = summarise_latency(lat)
    cs = summarise_latency(chk, S.CHECK_LATENCIES)

    s.to_csv(RESULTS / "summary.csv", index=False, float_format="%.10g")
    p.to_csv(RESULTS / "paired.csv", index=False, float_format="%.10g")
    zs.to_csv(RESULTS / "size_summary.csv", index=False, float_format="%.10g")
    ts.to_csv(RESULTS / "timeout_summary.csv", index=False, float_format="%.10g")
    ls.to_csv(RESULTS / "latency_summary.csv", index=False, float_format="%.10g")
    cs.to_csv(RESULTS / "latency_check_summary.csv", index=False, float_format="%.10g")
    (RESULTS / "summary.md").write_text(main_markdown(s))
    (RESULTS / "size_summary.md").write_text(size_markdown(zs))
    (RESULTS / "timeout_summary.md").write_text(timeout_markdown(ts))
    (RESULTS / "latency_summary.md").write_text(latency_markdown(ls))
    (RESULTS / "latency_check_summary.md").write_text(latency_markdown(cs))

    plot_main(runs, s, RESULTS / "comparison.png")
    plot_extensions(zs, ts, RESULTS / "extensions.png")

    print(main_markdown(s))
    print(p.round(3).to_string(index=False), "\n")
    print(size_markdown(zs))
    print(timeout_markdown(ts))
    print(latency_markdown(ls))
    print(latency_markdown(cs))


if __name__ == "__main__":
    main()
