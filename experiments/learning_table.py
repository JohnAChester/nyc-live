"""Table and chart of the learning-curve run (experiments/learning-curve.ps1).

John Chester | CISC 5950 Big Data Computing | After the holdout | 12/18/2026

Reads out/learning/bikes/test/* and out/learning/subway/test/*, writes RESULTS.md and
learning-curve.png in the same folder.
Usage (from final-project/):  python experiments/learning_table.py out/learning
"""
import csv
import os
import re
import sys

WINDOWS = [("dec9", "Dec 5-8 (deployed, 12/9)", 4), ("w4", "Dec 12-15", 4),
           ("w7", "Dec 9-15", 7), ("w11", "Dec 5-15", 11)]
RULE_LINE = re.compile(r"^\s+(\S+)\s+([\d.]+):\s+(\d+) alerts, precision (\S+) .*?recall (\d+)/(\d+) = (\S+) .*?F1 (\S+), lead (\S+) min")


def pr_auc(path, model):
    for line in open(path, encoding="utf-8"):
        if line.startswith(model + ":"):
            m = re.search(r"precision-recall curve ([\d.]+), under ROC curve ([\d.]+)", line)
            return float(m.group(1)), float(m.group(2))
    return None, None


def bike_rows(path):
    rows = {}
    with open(path, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["empty_outs_counted"] == "all":
                rows[r["rule"]] = r
    return rows


def subway_rules(path):
    rules = {}
    for line in open(path, encoding="utf-8"):
        m = RULE_LINE.match(line)
        if m:
            rules[(m.group(1), m.group(2))] = dict(alerts=int(m.group(3)), p=m.group(4), caught=m.group(5),
                                                    n=m.group(6), r=m.group(7), f1=float(m.group(8)), lead=m.group(9))
    return rules


def main(out):
    bt, st = os.path.join(out, "bikes", "test"), os.path.join(out, "subway", "test")
    lines = ["# Learning curve: more training days, same test days", "",
             "Test days: Wed 12/16 and Thu 12/17 (no model trained on them). Every training window ends",
             "Tue 12/15, except the deployed 12/9 model (trained Dec 5-8). Same jar and settings as the 12/9",
             "retrain: bikes gbt at threshold 0.3, subway logistic at 0.10.", "",
             "## Citi Bike (empty-outs within 20 minutes)", "",
             "| Training days | Window | gbt PR-AUC | logistic PR-AUC | gbt ROC-AUC | gbt@0.3 alerts | P | R | F1 | median lead (min) |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    bikes, rule_rows = {}, None
    for w, label, n in WINDOWS:
        g, groc = pr_auc(os.path.join(bt, "auc-%s.txt" % w), "gbt")
        lg, _ = pr_auc(os.path.join(bt, "auc-%s.txt" % w), "logistic")
        rows = bike_rows(os.path.join(bt, w, "results", "summary.csv"))
        m = rows["model"]
        rule_rows = rule_rows or rows
        bikes[w] = (n, g, float(m["f1"]))
        lines.append("| %d | %s | %.3f | %.3f | %.3f | %s | %s | %s | %s | %s |" % (
            n, label, g, lg, groc, m["alerts"], m["precision"], m["recall"], m["f1"], m["lead_median_min"]))
    ref = pr_auc(os.path.join(bt, "auc-w4.txt"), "reference, fewer bikes (these rows)")[0]
    lines += ["", "Rules on the same days (no training): " + "; ".join(
        "%s F1 %s (P %s, R %s)" % (k, rule_rows[k]["f1"], rule_rows[k]["precision"], rule_rows[k]["recall"])
        for k in ("low_count", "drain_rate")) + ". Fewer-bikes reference PR-AUC %.3f." % ref, ""]

    lines += ["## Subway (new unplanned incident on the route within 30 minutes)", "",
              "| Training days | Window | logistic PR-AUC | gbt PR-AUC | logistic@0.10 alerts | P | R | F1 | best model, threshold (F1) |",
              "|---|---|---|---|---|---|---|---|---|"]
    subway, srule = {}, None
    for w, label, n in WINDOWS:
        path = os.path.join(st, w, "summary.txt")
        lg, _ = pr_auc(path, "logistic")
        g, _ = pr_auc(path, "gbt")
        rules = subway_rules(path)
        m = rules[("logistic", "0.10")]
        best = max(((k, v) for k, v in rules.items() if k[0] in ("logistic", "gbt")), key=lambda kv: kv[1]["f1"])
        srule = srule or rules.get(("flagged_15", "3.00"))
        subway[w] = (n, lg, m["f1"])
        lines.append("| %d | %s | %.3f | %.3f | %d | %s | %s/%s = %s | %.3f | %s %s (%.3f) |" % (
            n, label, lg, g, m["alerts"], m["p"], m["caught"], m["n"], m["r"], m["f1"], best[0][0], best[0][1], best[1]["f1"]))
    ref = pr_auc(os.path.join(st, "w4", "summary.txt"), "reference, flagged_15")[0]
    if srule:
        lines += ["", "3-platform rule on the same days: F1 %.3f (P %s, R %s/%s). flagged_15 reference PR-AUC %.3f." % (
            srule["f1"], srule["p"], srule["caught"], srule["n"], ref)]
    open(os.path.join(out, "RESULTS.md"), "w", encoding="utf-8").write("\n".join(lines) + "\n")
    print("\n".join(lines))

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    for ax, data, title, rule_f1, name in (
            (axes[0], bikes, "Citi Bike", float(rule_rows["low_count"]["f1"]), "gbt"),
            (axes[1], subway, "Subway", srule["f1"] if srule else None, "logistic")):
        ws = ["w4", "w7", "w11"]
        xs = [data[w][0] for w in ws]
        ax.plot(xs, [data[w][1] for w in ws], "o-", label="%s PR-AUC" % name)
        ax.plot(xs, [data[w][2] for w in ws], "s-", label="%s F1" % name)
        ax.plot([4], [data["dec9"][1]], "o", mfc="none", color="C0", label="deployed (Dec 5-8)")
        ax.plot([4], [data["dec9"][2]], "s", mfc="none", color="C1")
        if rule_f1 is not None:
            ax.axhline(rule_f1, ls="--", color="gray", label="rule F1")
        ax.set_title(title + ", test Wed-Thu 12/16-17")
        ax.set_xlabel("training days")
        ax.set_xticks([4, 7, 11])
        ax.set_ylim(bottom=0)
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "learning-curve.png"), dpi=150)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "out/learning")
