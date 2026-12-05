"""Rank the model runs of experiments/model-select.ps1 and print the choice (PLAN.md 5c).

John Chester | CISC 5950 Big Data Computing | Practical project | 12/5/2026

Reads <dir>/<model>-t<threshold>/results/summary.csv, keeps the "all" row of rule "model",
writes <dir>/model-choice.csv (all runs, best first) and prints the winner: highest F1,
ties broken by the higher median lead.

Usage:  python experiments/model_table.py out/model/sat
"""

import csv
import glob
import os
import sys

d = sys.argv[1]
rows = []
for f in glob.glob(os.path.join(d, "*-t*", "results", "summary.csv")):
    run = os.path.basename(os.path.dirname(os.path.dirname(f)))
    model, t = run.rsplit("-t", 1)
    for r in csv.DictReader(open(f)):
        if r["empty_outs_counted"] == "all" and r["rule"] == "model":
            rows.append(dict(model=model, threshold=t, **{k: r[k] for k in (
                "alerts", "precision", "precision_lo95", "precision_hi95", "recall", "recall_lo95",
                "recall_hi95", "f1", "lead_median_min", "hits_with_10min_warning", "recall_10min")}))
num = lambda x: float(x) if x not in ("", None) else float("-inf")
rows.sort(key=lambda r: (num(r["f1"]), num(r["lead_median_min"])), reverse=True)
with open(os.path.join(d, "model-choice.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, list(rows[0].keys()))
    w.writeheader()
    w.writerows(rows)
for r in rows:
    print("%-9s t=%-5s alerts %5s  P %s  R %s  F1 %s  lead %s  recall_10min %s" % (
        r["model"], r["threshold"], r["alerts"], r["precision"], r["recall"], r["f1"], r["lead_median_min"],
        r["recall_10min"]))
print("CHOICE: model=%s threshold=%s" % (rows[0]["model"], rows[0]["threshold"]))
