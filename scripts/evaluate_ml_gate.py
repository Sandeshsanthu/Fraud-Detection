# filename: scripts/evaluate_ml_gate.py
"""Reserved-test comparison of raw v1/v2 ML scores; no model promotion."""
import argparse
import hashlib
import json
import math
from pathlib import Path

import numpy as np

FEATURES = [
    "count_excess", "new_device", "country_changed",
    "ratio_excess", "tiny_burst", "ecom",
]


def load(path):
    raw = Path(path).read_bytes()
    return json.loads(raw), hashlib.sha256(raw).hexdigest()


def probabilities(model, matrix):
    weights = model.get("weights")
    if not isinstance(weights, dict) or set(weights) != set(FEATURES):
        raise ValueError("Unexpected model feature names.")
    values = [model["bias"], *(weights[name] for name in FEATURES)]
    if not all(
        type(value) in (int, float) and math.isfinite(value)
        for value in values
    ):
        raise ValueError("Invalid model coefficients.")
    logits = model["bias"] + matrix @ np.array(
        [weights[name] for name in FEATURES], dtype=float
    )
    # Stable sigmoid avoids overflow on extreme finite logits.
    return np.exp(-np.logaddexp(0, -logits))


def metrics(labels, scores, approve, decline):
    fraud, normal = labels == 1, labels == 0
    flagged, declined = scores >= approve, scores > decline
    return {
        "fraud_rows": int(fraud.sum()),
        "normal_rows": int(normal.sum()),
        "fraud_flagged": int((flagged & fraud).sum()),
        "normal_flagged": int((flagged & normal).sum()),
        "fraud_recall": float(flagged[fraud].mean()),
        "false_positive_rate": float(flagged[normal].mean()),
        "fraud_declined": int((declined & fraud).sum()),
        "normal_declined": int((declined & normal).sum()),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--training-dir", required=True)
    parser.add_argument("--baseline", required=True)
    parser.add_argument("--config", default="config/config.json")
    args = parser.parse_args()

    training = Path(args.training_dir).resolve()
    output = training / "test-gate.json"
    if output.exists():
        parser.error("Test gate already exists; inspect it rather than overwrite.")

    raw = Path(args.dataset).read_bytes()
    dataset_hash = hashlib.sha256(raw).hexdigest()
    rows = [json.loads(line) for line in raw.decode().splitlines() if line.strip()]
    metadata, _ = load(training / "evaluation.json")
    if metadata["dataset_sha256"] != dataset_hash:
        parser.error("Dataset differs from the one used for training.")

    splits, _ = load(training / "splits.json")
    if set(splits) != {"train", "validation", "test"}:
        parser.error("Unexpected split names.")
    membership = {}
    for split, ids in splits.items():
        for event_id in ids:
            if event_id in membership:
                parser.error("Duplicate or overlapping split membership.")
            membership[event_id] = split
    if len({row["transaction_id"] for row in rows}) != len(rows):
        parser.error("Duplicate dataset transaction IDs.")
    if set(membership) != {row["transaction_id"] for row in rows}:
        parser.error("Split membership does not match the dataset.")

    # Verify direct card/scenario separation across all three splits.
    owners = {}
    for row in rows:
        split = membership[row["transaction_id"]]
        keys = [("card", row["card_token"])]
        if row.get("scenario_id") not in (None, ""):
            keys.append(("scenario", str(row["scenario_id"])))
        for key in keys:
            if key in owners and owners[key] != split:
                parser.error("A card/scenario crosses split boundaries.")
            owners[key] = split

    test = [row for row in rows if membership[row["transaction_id"]] == "test"]
    labels = np.array([row["label"] for row in test])
    if any(type(row["label"]) is not int for row in test):
        parser.error("Labels must be binary integers.")
    if set(labels.tolist()) != {0, 1}:
        parser.error("Test set must contain both classes.")
    matrix = np.array([
        [row["features"][name] for name in FEATURES] for row in test
    ], dtype=float)
    if not np.isfinite(matrix).all():
        parser.error("Non-finite test features.")

    baseline, baseline_hash = load(args.baseline)
    candidate, candidate_hash = load(training / "model_v2.json")
    config, config_hash = load(args.config)
    approve = config["policy"]["approve_below"]
    decline = config["policy"]["decline_above"]
    if not 0 <= approve <= decline <= 1:
        parser.error("Invalid policy thresholds.")

    results = {}
    for name, model in (("baseline", baseline), ("candidate", candidate)):
        results[name] = metrics(
            labels, probabilities(model, matrix), approve, decline
        )
        print(name, json.dumps(results[name], indent=2))

    base, proposed = results["baseline"], results["candidate"]
    passed = (
        proposed["fraud_flagged"] >= base["fraud_flagged"]
        and proposed["normal_flagged"] <= base["normal_flagged"]
    )
    report = {
        "dataset_sha256": dataset_hash,
        "baseline_sha256": baseline_hash,
        "candidate_sha256": candidate_hash,
        "config_sha256": config_hash,
        "thresholds": {"approve_below": approve, "decline_above": decline},
        "evaluation_scope": "raw ML only; no rules or stale-score adjustment",
        "metrics": results,
        "experimental_gate_passed": passed,
        "promotion_approved": False,
        "limitations": [
            "Small synthetic test with one scenario per fraud category.",
            "Unknown-device feature strongly separates synthetic classes.",
            "No temporal validation or production-prevalence calibration.",
            "No statistical noninferiority or subgroup safety assessment.",
        ],
    }
    # Exclusive creation preserves the original test result.
    with output.open("x", encoding="utf-8") as target:
        json.dump(report, target, indent=2, allow_nan=False)
    print(f"\nExperimental gate: {'PASS' if passed else 'FAIL'}")
    print(f"Report: {output}")
    print("Promotion remains blocked. Running v1 was not changed.")


if __name__ == "__main__":
    main()

