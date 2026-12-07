"""
Sensitivity of the priority score to its weights and category thresholds (needs no Kafka, no Gemini).
Re-scores the Phase 2 requests with perturbed settings and reports how much the High set changes.

    python -m scripts.evaluate_priority            # prints a table and writes docs/evaluation_priority.md
"""
import json
import numpy as np
import pandas as pd

from backend.config import PHASE2_CONFIG, REQUESTS_CSV, ROOT

COMP = {"severity": "severity_score", "domain_stress": "domain_stress_score",
        "facility_impact": "facility_impact_score", "complaint_density": "complaint_density_score"}


def score(df, weights):
    num, den = 0, 0
    for k, col in COMP.items():
        present = df[col].notna()
        num = num + np.where(present, weights[k] * df[col].fillna(0), 0)
        den = den + np.where(present, weights[k], 0)
    return pd.Series(num / den, index=df.index)


def spearman(a, b):
    return float(a.rank().corr(b.rank()))


def main():
    cfg = json.loads(PHASE2_CONFIG.read_text())
    df = pd.read_csv(REQUESTS_CSV)
    base_w, (med, high, _) = cfg["weights"], cfg["priority_bins"][1:]
    base = score(df, base_w)
    assert (base.round(2) - df["priority_score"]).abs().max() < 0.02, "baseline does not reproduce the stored score"
    base_high = base > high
    rows = []

    def record(label, s, hi_threshold=high, med_threshold=med):
        h = s > hi_threshold
        cat_base = pd.cut(base, [-1, med, high, 101], labels=False)
        cat = pd.cut(s, [-1, med_threshold, hi_threshold, 101], labels=False)
        rows.append({"scenario": label, "high_count": int(h.sum()),
                     "high_overlap_%": round(100 * (h & base_high).sum() / max(1, (h | base_high).sum()), 1),
                     "category_changed_%": round(100 * float((cat != cat_base).mean()), 1),
                     "rank_corr": round(spearman(base, s), 4)})

    record("baseline", base)
    for k in base_w:
        for delta in (-0.10, +0.10):
            w = dict(base_w); w[k] = max(0.0, w[k] + delta)
            tot = sum(w.values()); w = {a: b / tot for a, b in w.items()}
            record(f"{k} weight {delta:+.2f} (renormalised)", score(df, w))
    record("equal weights (0.25 each)", score(df, {k: 0.25 for k in base_w}))
    for d in (-5, +5):
        record(f"High threshold {high + d}", base, hi_threshold=high + d)
        record(f"Medium threshold {med + d}", base, med_threshold=med + d)
    table = pd.DataFrame(rows)
    print(table.to_string(index=False))
    md = ["# Priority score sensitivity", "",
          f"Re-scored {len(df)} synthetic Phase 2 requests. Baseline: weights {base_w}, High > {high}, Medium > {med}.",
          "The weights are heuristic, not a validated municipal policy; this shows how much conclusions depend on them.", "",
          table.to_markdown(index=False) if _has_tabulate() else "```\n" + table.to_string(index=False) + "\n```"]
    (ROOT / "docs" / "evaluation_priority.md").write_text("\n".join(md) + "\n")


def _has_tabulate():
    try:
        import tabulate  # noqa: F401
        return True
    except ImportError:
        return False


if __name__ == "__main__":
    main()
