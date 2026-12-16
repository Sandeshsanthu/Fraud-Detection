# filename: aws-all.sh
# CONFIRM_SYNTHETIC=yes STEPUP_TEST_OTP=123456 RUN_REPLAY=yes CONFIRM_SHARED_REPLAY=yes bash aws-all.sh
set -euo pipefail
umask 077
cd "$HOME/Fraud-Detection"
[[ "${CONFIRM_SYNTHETIC:-}" == yes ]] || {
  echo "Set CONFIRM_SYNTHETIC=yes for synthetic sandbox writes."
  exit 1
}
if [[ "${RUN_REPLAY:-no}" == yes &&
      "${CONFIRM_SHARED_REPLAY:-no}" != yes ]]; then
  echo "Replay uses shared seeded cards; add CONFIRM_SHARED_REPLAY=yes."
  exit 1
fi
export AWS_REGION="us-east-1" AWS_DEFAULT_REGION="us-east-1"
export AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true
unset AWS_ENDPOINT_URL AWS_ENDPOINT_URL_DYNAMODB
unset AWS_ENDPOINT_URL_KINESIS AWS_ENDPOINT_URL_STS
export LABEL_BUCKET="fraud-labels-215409407944-us-east-1"
export BASE_URL="http://127.0.0.1:8080"
export DECIDE_URL="$BASE_URL/v1/decide"
export VERIFY_URL="$BASE_URL/v1/stepup/verify"
FAILURES=0
step() { printf '\n========== %s ==========\n' "$1"; }
fail() {
  printf 'FAIL: %s\n' "$*" >&2
  FAILURES=$((FAILURES + 1))
}
aws_real() { aws --region "$AWS_REGION" --no-cli-pager "$@"; }
field() {
  python3 - "$1" "$2" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as source:
    value = json.load(source).get(sys.argv[2], "")
print("" if value is None else value)
PY
}
run_check() {
  local name="$1" status=0
  shift
  "$@" >"$RESULTS/$name.log" 2>&1 || status=$?
  cat "$RESULTS/$name.log"
  if ((status != 0)) ||
      grep -Eq '^[[:space:]]*FAIL([[:space:]:]|$)' "$RESULTS/$name.log"; then
    fail "$name failed; see $RESULTS/$name.log"
    return 1
  fi
}
summary() {
  step "Summary"
  echo "Results: $RESULTS"
  echo "Recorded failures: $FAILURES"
  echo "Not certified: model accuracy, latency SLA, full replay persistence,"
  echo "subscriber delivery, disposition contents, or closure-conflict rejection."
  echo "Synthetic fixtures retained for asynchronous consumers."
  echo "Private results may contain challenge tokens; do not publish."
}
require_success() {
  if ((FAILURES > 0)); then
    summary
    exit 1
  fi
}
post_json() {
  local status
  if status="$(curl --noproxy '*' --silent --show-error --max-time 15 \
      -o "$3" -w '%{http_code}' -H 'Content-Type: application/json' \
      --data-binary "@$2" "$1")"; then
    printf '%s' "$status"
  else
    printf 'transport_error'
  fi
}
check_decision() {
  python3 - "$1" "$2" "$3" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as source:
    reply = json.load(source)
reasons = reply.get("reasons")
print(
    f"decision={reply.get('decision')}, "
    f"fallback={reply.get('fallback')}, reasons={reasons}"
)
sys.exit(0 if (
    reply.get("decision") == sys.argv[2]
    and reply.get("fallback") is False
    and isinstance(reasons, list)
    and sys.argv[3] in reasons
    and "FEATURES_STALE" not in reasons
) else 1)
PY
}
case_for_event() {
  python3 - "$1" <<'PY'
import sys, time
import boto3
table = boto3.resource(
    "dynamodb", region_name="us-east-1",
    endpoint_url="https://dynamodb.us-east-1.amazonaws.com",
).Table("cases")
event = sys.argv[1]
for _ in range(30):
    pointer = table.get_item(
        Key={"case_id": "evt#" + event}, ConsistentRead=True,
    ).get("Item", {})
    case_id = pointer.get("case")
    if case_id:
        case = table.get_item(
            Key={"case_id": case_id}, ConsistentRead=True,
        ).get("Item", {})
        members = set(case.get("txn_ids", []))
        if event in members:
            if members != {event}:
                sys.exit("Refusing closure: case contains other payments.")
            print(case_id)
            sys.exit(0)
    time.sleep(1)
sys.exit("No isolated event-correlated case found.")
PY
}
close_case_test() {
  local event="$1" outcome="$2" case_id object_key
  if ! case_id="$(case_for_event "$event")"; then
    fail "No isolated case available for the requested synthetic closure."
    return 1
  fi
  run_check "close-$event" python3 -m scripts.close_case \
    "$case_id" "$outcome" --analyst synthetic.analyst || return 1
  run_check "repeat-close-$event" python3 -m scripts.close_case \
    "$case_id" "$outcome" --analyst synthetic.analyst || return 1
  if ! python3 - "$case_id" "$outcome" "$event" <<'PY'
import boto3, sys
table = boto3.resource(
    "dynamodb", region_name="us-east-1",
    endpoint_url="https://dynamodb.us-east-1.amazonaws.com",
).Table("cases")
case = table.get_item(
    Key={"case_id": sys.argv[1]}, ConsistentRead=True,
).get("Item", {})
sys.exit(0 if (
    case.get("status") == "CLOSED"
    and case.get("outcome") == sys.argv[2]
    and set(case.get("txn_ids", [])) == {sys.argv[3]}
) else 1)
PY
  then
    fail "Closed case outcome or payment membership was incorrect."
    return 1
  fi
  object_key="dispositions/${case_id//#/_}.json"
  if ! aws_real s3api head-object --bucket "$LABEL_BUCKET" \
      --key "$object_key" >"$RESULTS/disposition-$event.json"; then
    fail "Matching S3 disposition missing or inaccessible."
    return 1
  fi
}
step "0. Preconditions"
for command in aws python3 curl grep mktemp; do
  command -v "$command" >/dev/null || {
    echo "Missing command: $command" >&2
    exit 1
  }
done
python3 -c 'import httpx, boto3'
: "${STEPUP_TEST_OTP:?Supply the existing sandbox STEPUP_TEST_OTP}"
export STEPUP_TEST_OTP
ACCOUNT="$(aws_real sts get-caller-identity --query Account --output text)"
[[ "$ACCOUNT" == 215409407944 ]] || {
  echo "Unexpected AWS account; stopping." >&2
  exit 1
}
mkdir -p "$HOME/fraud-aws-setup"
RESULTS="$(mktemp -d "$HOME/fraud-aws-setup/aws-e2e-XXXXXXXX")"
export LABELS_FILE="$RESULTS/labels.jsonl"
export PAYMENTS_FILE="$RESULTS/payments.jsonl"
export CARDS_FILE="$RESULTS/cards.jsonl"
echo "Results: $RESULTS"
trap 'rm -f "$RESULTS/otp-request.json"' EXIT
step "1. Check existing API"
curl --noproxy '*' --fail --silent --show-error --max-time 5 \
  "$BASE_URL/healthz"
printf '\n'
curl --noproxy '*' --fail --silent --show-error --max-time 5 \
  "$BASE_URL/metrics" >"$RESULTS/metrics.txt"
step "2. Smoke test"
run_check smoke python3 scripts/smoke.py \
  --url "$DECIDE_URL" --confirm-synthetic || true
require_success
step "3. Create isolated manual-test fixtures"
run_check fixtures python3 - "$RESULTS" <<'PY'
import json, math, sys, time, uuid
from datetime import datetime, timezone
from pathlib import Path
import boto3
root = Path(sys.argv[1])
cfg = json.loads(Path("config/config.json").read_text())
multiple = cfg["rules"]["large_amount_multiple"]
if type(multiple) not in (int, float) or not math.isfinite(multiple):
    raise ValueError("Invalid large-amount threshold.")
if not 0 < multiple <= 100:
    raise ValueError("Unsupported large-amount threshold.")
table = boto3.resource(
    "dynamodb", region_name="us-east-1",
    endpoint_url="https://dynamodb.us-east-1.amazonaws.com",
).Table("card_features")
for name in ("decline", "stepup"):
    now = int(time.time())
    token = f"synthetic_manual_{name}_{uuid.uuid4().hex}"
    # Fresh cards isolate history, case membership, and synthetic outcomes.
    table.put_item(
        ConditionExpression="attribute_not_exists(card_token)",
        Item={
            "card_token": token, "known_devices": {"synthetic_known"},
            "blocked": name == "decline", "avg_amount_30d": 50,
            "avg_n": 20, "recent": "[]", "txn_count_5m": 0,
            "last_country": "US", "last_event_ts": now - 10,
            "updated_at": now,
        },
    )
    body = {
        "schema_version": "1.0", "transaction_id": str(uuid.uuid4()),
        "event_time": datetime.now(timezone.utc).isoformat(),
        "card_token": token, "card_bin": "999001",
        "amount_minor": (
            3000 if name == "decline" else math.ceil(5000 * (multiple + 0.5))
        ),
        "currency": "USD", "channel": "ECOM", "entry_mode": "ecom",
        "merchant": {"id": "synthetic_manual", "mcc": "5411", "country": "US"},
        "device_id": "synthetic_known" if name == "decline" else "synthetic_new",
    }
    (root / f"{name}-request.json").write_text(json.dumps(body))
print("Created separate fresh cards for synthetic fraud and legitimate fixtures.")
PY
require_success
step "4. DECLINE and isolated synthetic fraud case closure"
code="$(post_json "$DECIDE_URL" "$RESULTS/decline-request.json" \
  "$RESULTS/decline-response.json")"
if [[ "$code" == 200 ]] &&
    check_decision "$RESULTS/decline-response.json" DECLINE RULE_BLOCKED; then
  close_case_test "$(field "$RESULTS/decline-request.json" transaction_id)" \
    fraud || true
else
  fail "Expected fresh, non-fallback RULE_BLOCKED DECLINE; HTTP $code."
fi
require_success
step "5. STEP_UP, OTP verification, and replay rejection"
code="$(post_json "$DECIDE_URL" "$RESULTS/stepup-request.json" \
  "$RESULTS/stepup-response.json")"
if [[ "$code" == 200 ]] &&
    check_decision "$RESULTS/stepup-response.json" STEP_UP RULE_LARGE_NEW_DEVICE &&
    [[ -n "$(field "$RESULTS/stepup-response.json" challenge_token)" ]]; then
  python3 - "$RESULTS" <<'PY'
import json, os, pathlib, sys
root = pathlib.Path(sys.argv[1])
reply = json.loads((root / "stepup-response.json").read_text())
(root / "otp-request.json").write_text(json.dumps({
    "token": reply["challenge_token"], "otp": os.environ["STEPUP_TEST_OTP"],
}))
PY
  code="$(post_json "$VERIFY_URL" "$RESULTS/otp-request.json" \
    "$RESULTS/otp-response.json")"
  if [[ "$code" == 200 ]] &&
      [[ "$(field "$RESULTS/otp-response.json" status)" == verified ]]; then
    echo "PASS: OTP verification."
    code="$(post_json "$VERIFY_URL" "$RESULTS/otp-request.json" \
      "$RESULTS/replay-response.json")"
    if [[ "$code" == 400 ]]; then
      echo "PASS: challenge replay rejected."
      close_case_test "$(field "$RESULTS/stepup-request.json" transaction_id)" \
        not_fraud || true
    else
      fail "Challenge replay expected HTTP 400; received $code."
    fi
  else
    fail "OTP verification failed; HTTP $code."
  fi
  rm -f "$RESULTS/otp-request.json"
else
  fail "Expected fresh, non-fallback STEP_UP with challenge; HTTP $code."
fi
require_success
if [[ "${RUN_REPLAY:-no}" != yes ]]; then
  echo "Replay skipped by default; isolated functional checks completed."
  summary
  exit 0
fi
step "6. Generate and seed shared replay cards"
python3 txn_generator.py --tps 100 --duration 10 --seed 42 \
  --out "$PAYMENTS_FILE" --labels "$LABELS_FILE" --cards-out "$CARDS_FILE"
python3 - <<'PY'
from common.aws import resource
from scripts.setup_infra import seed
seed(resource("dynamodb"))
PY
step "7. Live synthetic replay"
echo "About ten minutes; shared card history is not reset."
run_check traffic python3 txn_generator.py \
  --tps 25 --duration 10 --seed 42 --speedup 1 --timeout-ms 3000 \
  --url "$DECIDE_URL" --out "$PAYMENTS_FILE" \
  --labels "$LABELS_FILE" --cards-out "$CARDS_FILE" || true
if ! python3 - "$RESULTS/traffic.log" <<'PY'
import ast, pathlib, re, sys
matches = re.findall(
    r"outcomes=(\{[^\n]+\})", pathlib.Path(sys.argv[1]).read_text(),
)
if not matches:
    sys.exit("No traffic outcomes found.")
counts = ast.literal_eval(matches[-1])
sys.exit(0 if (
    counts.get("ok", 0) > 0
    and all(value == 0 for key, value in counts.items() if key != "ok")
) else 1)
PY
then
  fail "Traffic outcomes missing or include errors."
fi
step "8. Post-replay reports"
sleep 10
run_check scoreboard python3 -m scripts.check || true
run_check shadow python3 -m scripts.shadow_report || true
summary
((FAILURES == 0)) || exit 1
echo "Configured assertions passed; this is not production certification."

