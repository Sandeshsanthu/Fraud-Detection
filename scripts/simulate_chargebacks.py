"""Simulate delayed bank chargeback dispute files from txn_generator.py outputs."""
import argparse
import hashlib
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--payments", required=True, help="Payments JSONL from txn_generator.py")
    parser.add_argument("--labels", required=True, help="Labels JSONL from txn_generator.py")
    parser.add_argument("--bucket", default="fraud-labels-215409407944-us-east-1")
    parser.add_argument("--delay-days", type=int, default=30)
    parser.add_argument("--dispute-rate", type=float, default=0.70)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    event_times = {}
    with Path(args.payments).open("r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                row = json.loads(line)
                event_times[row["transaction_id"]] = row["event_time"]

    disputes = []
    with Path(args.labels).open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            row = json.loads(line)
            tid = row["transaction_id"]
            if row["label"] == "normal" or tid not in event_times:
                continue
            if rng.random() > args.dispute_rate:
                continue

            occurred = datetime.fromisoformat(event_times[tid])
            effective_dt = occurred + timedelta(days=args.delay_days)
            received_dt = effective_dt + timedelta(hours=rng.randint(1, 12))
            cb_id = hashlib.sha256(f"cb:{tid}".encode()).hexdigest()[:24]

            disputes.append({
                "dispute_id": cb_id,
                "transaction_id": tid,
                "reason_code": "10.4",
                "outcome": "fraud",
                "effective_at": effective_dt.isoformat(),
                "received_at": received_dt.isoformat(),
            })

    payload = "\n".join(json.dumps(d) for d in disputes) + ("\n" if disputes else "")
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    key = f"incoming_bank_files/dt={today_utc}/bank_disputes_{args.seed}.jsonl"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.put_object(Bucket=args.bucket, Key=key, Body=payload.encode("utf-8"))
    print(f"Uploaded {len(disputes)} simulated bank disputes to s3://{args.bucket}/{key}")


if __name__ == "__main__":
    main()
