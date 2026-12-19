"""Choice of the input groups, and the tables for it (experiments/feature-select.ps1).

John Chester | CISC 5950 Big Data Computing | nyc-live | 12/18/2026

Usage (from final-project/):
  python experiments/feature_table.py choose out/features/select   <jar hash> -> choice.json
  python experiments/feature_table.py report out/features/select   -> SELECTION.md, thresholds.json
  python experiments/feature_table.py test out/features/select out/features/test   -> RESULTS.md, features-test.png
  python experiments/feature_table.py --self-check
Rule for the choice, fixed before the run: the variant with the highest area under the
precision-recall curve over all validation days' rows together; a variant with fewer inputs
wins if it is within 0.005. Then the better of gbt and logistic for that variant.
"""
import csv
import json
import math
import os
import sys

# extra inputs per variant: bikes, subway
VARIANTS = {"base": (0, 0), "time": (3, 1), "time-dow": (9, 7), "time-history": (5, 3), "time-dow-history": (11, 9)}
TASKS = ("bikes", "subway")
TOLERANCE = 0.005


def read_csv(path):
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def choose(pooled, size):
    """pooled: {(variant, model): area}; size: {variant: number of extra inputs}."""
    ok = {k: v for k, v in pooled.items() if not math.isnan(v)}
    best = {}
    for (v, m), a in ok.items():
        if v not in best or a > best[v][1]:
            best[v] = (m, a)
    top = max(a for _, a in best.values())
    near = [v for v, (_, a) in best.items() if a >= top - TOLERANCE]
    v = min(near, key=lambda x: (size[x], -best[x][1]))
    return {"variant": v, "model": best[v][0], "pr_auc": best[v][1]}


def f1(alerts, hits, events, caught):
    p = hits / alerts if alerts else float("nan")
    r = caught / events if events else float("nan")
    return p, r, (2 * p * r / (p + r) if p + r > 0 else 0.0)


def pool_counts(days):
    """days: list of (alerts, hits, events, caught)."""
    return f1(*[sum(x) for x in zip(*days)]) + (sum(d[0] for d in days),)


def leave_day_out(counts):
    """F1 with each day's threshold chosen on the other days: {threshold: [per-day counts]}."""
    n = len(next(iter(counts.values())))
    picked = []
    for d in range(n):
        rest = {t: [c for i, c in enumerate(v) if i != d] for t, v in counts.items()}
        t = max(rest, key=lambda x: pool_counts(rest[x])[2] if rest[x] else 0.0)
        picked.append(counts[t][d])
    return pool_counts(picked)[2]


def load_pooled(out, task):
    rows = read_csv(os.path.join(out, "pooled-%s.csv" % task))
    return rows, {(r["variant"], r["model"]): float(r["pr_auc"]) for r in rows if r["scored"] == "pooled"}


def bike_counts(out, folds, choice):
    """{(rule, threshold): [per-day counts]}; the rules are the same in every replay."""
    thresholds = set()
    by_day = []  # per day: {(rule, threshold): counts}, and the day's number of empty-outs
    root = os.path.join(out, "thresholds", "bikes", "%s-%s" % (choice["variant"], choice["model"]))
    for d in folds:
        day = {}
        for name in sorted(os.listdir(os.path.join(root, d))):
            path = os.path.join(root, d, name, "results", "summary.csv")
            if not os.path.exists(path):
                continue
            thresholds.add(float(name[1:]))
            for r in read_csv(path):
                if r["empty_outs_counted"] == "all":
                    key = ("model", float(name[1:])) if r["rule"] == "model" else (r["rule"], None)
                    day[key] = tuple(int(r[c]) for c in ("alerts", "hits", "empty_outs", "caught"))
        by_day.append(day)
    res = {}
    for day in by_day:
        events = next(iter(day.values()))[2]
        # EvaluateAlerts has no row for a rule that never alerted: no alerts, nothing caught
        for key in {k for x in by_day for k in x} | {("model", t) for t in thresholds}:
            res.setdefault(key, []).append(day.get(key, (0, 0, events, 0)))
    return res


def subway_counts(out, folds, choice):
    res = {}
    for d in folds:
        for r in read_csv(os.path.join(out, "eval", "subway", choice["variant"], d, "rules.csv")):
            rule, t = r["rule"], float(r["threshold"])
            if rule == "stream" or (rule in ("gbt", "logistic") and rule != choice["model"]):
                continue
            key = ("model", t) if rule == choice["model"] else ("%s >= %g" % (rule, t), None)
            res.setdefault(key, []).append(tuple(int(r[c]) for c in ("scored_alerts", "correct", "incidents", "caught")))
    return res


def do_choose(out, jar):
    result = {"jar": jar}
    for i, task in enumerate(TASKS):
        rows, pooled = load_pooled(out, task)
        result["folds"] = sorted({os.path.basename(r["scored"].replace("\\", "/")) for r in rows if r["scored"] != "pooled"})
        result["variants"] = sorted({r["variant"] for r in rows})
        result[task] = choose(pooled, {v: n[i] for v, n in VARIANTS.items()})
    with open(os.path.join(out, "choice.json"), "w") as f:
        json.dump(result, f, indent=1)
    print(json.dumps(result))


def report(out):
    with open(os.path.join(out, "choice.json")) as f:
        choice = json.load(f)
    lines = ["# Choice of the input groups (walk-forward validation)", "",
             "Each validation day is scored by models trained on every full day from 12/5 to the day before.",
             "Area = area under the precision-recall curve; pooled = over all validation days' rows together.", ""]
    for task in TASKS:
        rows, pooled = load_pooled(out, task)
        folds = sorted({os.path.basename(r["scored"].replace("\\", "/")) for r in rows if r["scored"] != "pooled"})
        c = choice[task]
        lines += ["## " + task.capitalize(), "", "| Inputs | Model | pooled | " + " | ".join(folds) + " |",
                  "|---|---|---|" + "---|" * len(folds)]
        for v in VARIANTS:
            for m in ("gbt", "logistic"):
                if (v, m) not in pooled:
                    continue
                by = {os.path.basename(r["scored"].replace("\\", "/")): float(r["pr_auc"])
                      for r in rows if r["variant"] == v and r["model"] == m}
                mark = " **(chosen)**" if (v, m) == (c["variant"], c["model"]) else ""
                lines.append("| %s%s | %s | %.4f | %s |" % (v, mark, m, pooled[(v, m)],
                                                            " | ".join("%.3f" % by[d] for d in folds)))
        counts = bike_counts(out, folds, c) if task == "bikes" else subway_counts(out, folds, c)
        scores = {k: pool_counts(v) for k, v in counts.items() if len(v) == len(folds)}
        lines += ["", "Alerts over the validation days, %s with %s:" % (c["model"], c["variant"]), "",
                  "| Rule | Threshold | Alerts | Precision | Recall | F1 |", "|---|---|---|---|---|---|"]
        for (rule, t), (p, r, f, n) in sorted(scores.items(), key=lambda kv: -kv[1][2]):
            lines.append("| %s | %s | %d | %.3f | %.3f | %.3f |" % (rule, "" if t is None else "%g" % t, n, p, r, f))
        model = {k: s for k, s in scores.items() if k[0] == "model"}
        rules = {k: s for k, s in scores.items() if k[0] != "model"}
        bm = max(model, key=lambda k: model[k][2])
        br = max(rules, key=lambda k: rules[k][2])
        c.update(threshold=bm[1], f1=model[bm][2], best_rule=br[0], rule_f1=rules[br][2],
                 honest_f1=leave_day_out({t: counts[("model", t)] for _, t in model}))
        c["gate"] = "PASS" if c["honest_f1"] > c["rule_f1"] else "STOP"
        lines += ["", "**Gate: %s** - model F1 %.3f with each day's threshold chosen on the other days "
                  "(%.3f at the best single threshold, %g); best rule (%s) F1 %.3f." % (
                      c["gate"], c["honest_f1"], c["f1"], c["threshold"], br[0], c["rule_f1"]), ""]
    with open(os.path.join(out, "SELECTION.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    with open(os.path.join(out, "thresholds.json"), "w") as f:
        json.dump(choice, f, indent=1)
    print("\n".join(lines))


def test_report(select, out):
    with open(os.path.join(select, "thresholds.json")) as f:
        choice = json.load(f)
    lines = ["# The new inputs against the rules: Fri 12/18 - Sun 12/20", "",
             "Trained on 12/5 - 12/17; inputs, model and threshold chosen on 12/12 - 12/17. Scored once.", ""]
    bars = []
    for task in TASKS:
        c = choice[task]
        lines += ["## " + task.capitalize(), ""]
        if c["gate"] != "PASS":
            lines += ["Not tested: on the validation days the model (F1 %.3f) didn't beat the %s rule (F1 %.3f)." % (
                c["honest_f1"], c["best_rule"], c["rule_f1"]), ""]
            continue
        scores = {}
        counts_seen = set()  # the number of events
        if task == "bikes":
            for r in read_csv(os.path.join(out, "bikes", "run", "results", "summary.csv")):
                if r["empty_outs_counted"] == "all":
                    counts_seen.add(int(r["empty_outs"]))
                    scores[r["rule"]] = f1(*[int(r[k]) for k in ("alerts", "hits", "empty_outs", "caught")])
        else:
            for r in read_csv(os.path.join(out, "subway", "results", "rules.csv")):
                counts = [int(r[k]) for k in ("scored_alerts", "correct", "incidents", "caught")]
                counts_seen.add(counts[2])
                if r["rule"] == c["model"]:
                    scores["model"] = f1(*counts)
                elif r["rule"] not in ("stream", "gbt", "logistic"):
                    scores["%s >= %g" % (r["rule"], float(r["threshold"]))] = f1(*counts)
        events = next(iter(counts_seen))
        scores.setdefault("model", f1(0, 0, events, 0))  # no row: the model never alerted
        name = "model (%s, %s, threshold %g)" % (c["model"], c["variant"], c["threshold"])
        lines += ["| Rule | Precision | Recall | F1 |", "|---|---|---|---|"]
        for k, (p, r_, f) in sorted(scores.items(), key=lambda kv: -kv[1][2]):
            lines.append("| %s | %.3f | %.3f | %.3f |" % (name if k == "model" else k, p, r_, f))
        best = max((k for k in scores if k != "model"), key=lambda k: scores[k][2])
        won = scores["model"][2] > scores[best][2]
        lines += ["", "**%s**: the model's F1 is %.3f, the best rule's (%s) %.3f." % (
            "PASS" if won else "The rule wins", scores["model"][2], best, scores[best][2]), ""]
        margin = scores["model"][2] - scores[best][2]
        if abs(margin) < 0.02:
            lines += ["A margin of %+.3f is too small to tell from luck on three days." % margin, ""]
        bars.append((task, scores))
    with open(os.path.join(out, "RESULTS.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    print("\n".join(lines))
    if not bars:
        return
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(1, len(bars), figsize=(5 * len(bars), 3.5), squeeze=False)
    for ax, (task, scores) in zip(axes[0], bars):
        names = sorted(scores, key=lambda k: scores[k][2])
        ax.barh(names, [scores[k][2] for k in names], color=["C1" if k == "model" else "0.7" for k in names])
        ax.set_title(task.capitalize() + ", F1 on 12/18-12/20")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "features-test.png"), dpi=150)


def self_check():
    size = {"base": 0, "time": 3, "time-history": 5}
    nan = float("nan")
    # within the tolerance the smaller variant wins, then its better model
    assert choose({("base", "gbt"): 0.180, ("time", "gbt"): 0.196, ("time", "logistic"): 0.1,
                   ("time-history", "gbt"): 0.200}, size)["variant"] == "time"
    c = choose({("base", "gbt"): 0.10, ("base", "logistic"): 0.12, ("time", "gbt"): nan}, size)
    assert (c["variant"], c["model"]) == ("base", "logistic")
    assert choose({("base", "gbt"): 0.180, ("time-history", "gbt"): 0.200}, size)["variant"] == "time-history"
    # counts are added over days, and a day with no events doesn't break the pooled score
    p, r, f, n = pool_counts([(10, 5, 8, 4), (10, 0, 0, 0)])
    assert (p, r, n) == (0.25, 0.5, 20) and abs(f - 1 / 3) < 1e-12
    assert pool_counts([(0, 0, 0, 0)])[2] == 0.0
    # a threshold picked for one lucky day doesn't count on that day
    lucky = {0.1: [(10, 5, 10, 5), (10, 5, 10, 5)], 0.3: [(10, 10, 10, 10), (10, 0, 10, 0)]}
    assert leave_day_out(lucky) < pool_counts(lucky[0.3])[2] + 1e-12 and abs(leave_day_out(lucky) - 0.25) < 1e-9
    # a day on which the model never alerted still counts, and a half-made folder is skipped
    import shutil
    import tempfile
    tmp = tempfile.mkdtemp()
    try:
        head = "empty_outs_counted,rule,alerts,hits,empty_outs,caught\n"
        for d, t, rows in (("a", "t0.3", "all,model,4,2,10,2\nall,low_count,9,5,10,5\n"),
                           ("b", "t0.3", "all,low_count,9,5,20,5\n"), ("b", "t0.05", None)):
            p = os.path.join(tmp, "thresholds", "bikes", "time-gbt", d, t, "results")
            os.makedirs(p)
            if rows:
                with open(os.path.join(p, "summary.csv"), "w") as f:
                    f.write(head + rows)
        got = bike_counts(tmp, ["a", "b"], {"variant": "time", "model": "gbt"})
        assert got == {("model", 0.3): [(4, 2, 10, 2), (0, 0, 20, 0)],
                       ("low_count", None): [(9, 5, 10, 5), (9, 5, 20, 5)]}, got
    finally:
        shutil.rmtree(tmp)
    print("self-check passed")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-check"]:
        self_check()
    elif len(sys.argv) == 4 and sys.argv[1] == "choose":
        do_choose(sys.argv[2], sys.argv[3])
    elif len(sys.argv) == 3 and sys.argv[1] == "report":
        report(sys.argv[2])
    elif len(sys.argv) == 4 and sys.argv[1] == "test":
        test_report(sys.argv[2], sys.argv[3])
    else:
        sys.exit(__doc__)
