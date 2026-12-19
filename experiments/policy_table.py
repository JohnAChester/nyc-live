# John Chester | CISC 5950 Big Data Computing | nyc-live | 12/19/2026
#
# Compares the ways to alert that alert-policies.ps1 ran. First checks that alerting once, as
# the live jobs do, gives the counts the stream (bikes) and "evaluate" (subway) gave.
# "Honest" F1: the way and the threshold are chosen on the other five days, for the model and
# for the rules alike, so trying more options earns nothing by itself.
#
# Usage: python experiments/policy_table.py <select dir> <policies dir>
import csv
import json
import os
import sys

from feature_table import pool_counts, leave_day_out

DAYS = ["2026-12-%d" % d for d in range(12, 18)]
COUNTS = ("alerts", "hits", "events", "caught")


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def check_bikes(select, choice, day, rows):
    root = os.path.join(select, "thresholds", "bikes", "%s-%s" % (choice["variant"], choice["model"]), day)
    bad = []
    for name in sorted(os.listdir(root)):
        for r in read_csv(os.path.join(root, name, "results", "summary.csv")):
            key = {"model": ("model", float(name[1:]), "false"), "low_count": ("bikes<=1", 0.0, "false")}.get(r["rule"])
            if r["empty_outs_counted"] == "all" and key:
                want = tuple(int(r[k]) for k in ("alerts", "hits", "empty_outs", "caught"))
                if rows[key] != want:
                    bad.append((day, key, rows[key], want))
    return bad


def check_subway(select, choice, day, rows):
    bad = []
    for r in read_csv(os.path.join(select, "eval", "subway", choice["variant"], day, "rules.csv")):
        t = float(r["threshold"])
        key = ("flagged_15>=%d" % t, 0.0, "false") if r["rule"] == "flagged_15" else (r["rule"], t, "false")
        want = tuple(int(r[k]) for k in ("scored_alerts", "correct", "incidents", "caught"))
        if rows[key] != want:
            bad.append((day, key, rows[key], want))
    return bad


def main(select, out):
    with open(os.path.join(select, "thresholds.json")) as f:
        choice = json.load(f)
    lines = ["# Ways to turn scores into alerts, 12/12 - 12/17", ""]
    for task in ("bikes", "subway"):
        c = choice[task]
        by, bad = {}, []
        for day in DAYS:
            rows = {(r["rule"], float(r["threshold"]), r["repeat"]): tuple(int(r[k]) for k in COUNTS)
                    for r in read_csv(os.path.join(out, "%s-%s.csv" % (task, day)))}
            bad += (check_bikes if task == "bikes" else check_subway)(select, c, day, rows)
            for k, v in rows.items():
                by.setdefault(k, []).append(v)
        lines += ["## " + task.capitalize(), "", "Alerting once vs the recorded results: " +
                  ("identical" if not bad else "%d DIFFERENCES, e.g. %s" % (len(bad), bad[:3])), ""]
        model = "model" if task == "bikes" else c["model"]
        groups = {
            "Rule, once": lambda k: k[1] == 0 and k[2] == "false",
            "Rule, repeat": lambda k: k[1] == 0 and k[2] == "true",
            "Model, once (today)": lambda k: k[0] == model and k[2] == "false",
            "Model, repeat": lambda k: k[0] == model and k[2] == "true",
            "Model filters the rule, once": lambda k: k[0].startswith(model + "&") and k[2] == "false",
            "Model filters the rule, repeat": lambda k: k[0].startswith(model + "&") and k[2] == "true",
            "**Any rule**": lambda k: k[1] == 0,
            "**Any model**": lambda k: k[0] == model or k[0].startswith(model + "&"),
        }
        lines += ["| Way to alert | Best setting | Alerts | Precision | Recall | F1 | Honest F1 | F1 per day |",
                  "|---|---|---|---|---|---|---|---|"]
        for name, f in groups.items():
            g = {k: v for k, v in by.items() if f(k)}
            best = max(g, key=lambda k: pool_counts(g[k])[2])
            p, r, f1, n = pool_counts(g[best])
            lines.append("| %s | %s, p >= %g%s | %d | %.3f | %.3f | %.3f | %.3f | %s |" % (
                name, best[0], best[1], ", repeat" if best[2] == "true" else "", n, p, r, f1, leave_day_out(g),
                " ".join("%.2f" % pool_counts([d])[2] for d in g[best])))
        lines.append("")
        lines += ["All rules: " + "; ".join("%s%s %.3f" % (k[0], " repeat" if k[2] == "true" else "", pool_counts(v)[2])
                                           for k, v in sorted(by.items()) if k[1] == 0), ""]
    with open(os.path.join(out, "POLICIES.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    print("\n".join(lines))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
