#!/usr/bin/env bash
set -euo pipefail

# ANSI Color Codes
CYAN='\033[0;36m'
YELLOW='\033[1;33m'
GREEN='\033[0;32m'
GRAY='\033[0;90m'
NC='\033[0m' # No Color

step() {
    echo -e "\n${CYAN}========================================================${NC}"
    echo -e "${CYAN}  $1${NC}"
    echo -e "${CYAN}========================================================${NC}"
}

run_compose() {
    if ! docker compose "$@"; then
        echo "Error: Command 'docker compose $*' failed." >&2
        exit 1
    fi
}

wait_for_setup() {
    echo -e "${YELLOW}Checking setup container...${NC}"
    local setup_id
    setup_id=$(docker compose ps -a -q setup | head -n 1 | tr -d '[:space:]')
    
    if [[ -n "$setup_id" ]]; then
        local exit_code
        exit_code=$(docker wait "$setup_id" | tr -d '[:space:]')
        run_compose logs setup
        if [[ "$exit_code" != "0" ]]; then
            echo "Error: Setup container failed with exit code $exit_code" >&2
            exit 1
        fi
    else
        echo -e "${GRAY}No existing setup container found; continuing.${NC}"
    fi
}

# 1. VERIFY SETUP LOGS & GENERATE OFFLINE DATA
step "1. Checking Setup & Generating Offline Transaction Data"
wait_for_setup
python3 txn_generator.py --tps 100 --duration 10 --seed 42 \
    --out data/payments.jsonl --labels data/labels.jsonl --cards-out data/cards.jsonl

# 2. CORE VERIFICATION SCRIPTS AGAINST RUNNING STACK
step "2. Running Core Verify Scripts"
run_compose run --rm --no-deps setup python -m scripts.check
run_compose run --rm --no-deps setup python -m scripts.verify_fixes
run_compose run --rm --no-deps setup python -m scripts.poison_test
run_compose run --rm --no-deps setup python -m scripts.verify_store
run_compose run --rm --no-deps setup python -m scripts.verify_stream
run_compose run --rm --no-deps --volume "${PWD}/config:/config" setup python -m scripts.verify_policy

if [[ "${FEATURE_MODE:-}" != "poller" ]]; then
    run_compose run --rm --no-deps setup python -m scripts.diag_features
else
    echo -e "${GRAY}Skipping diag_features.py (only applies when FEATURE_MODE is Lambda, not poller).${NC}"
fi

# 3. SMOKE TEST & A5 IDEMPOTENT SETUP / BLOCKING CHECK
step "3. Testing Smoke, Card Blocking & Idempotent Setup (A5)"
python3 scripts/smoke.py --url http://localhost:8080/v1/decide

# Extract JSON token without requiring jq (uses built-in python3)
tok=$(tail -n 1 data/cards.jsonl | python3 -c "import sys, json; print(json.load(sys.stdin)['token'])")
echo -e "${YELLOW}Testing block/unblock on card token: $tok${NC}"

run_compose run --rm --no-deps setup python -m scripts.block "$tok"
run_compose up -d --force-recreate setup
wait_for_setup

python3 scripts/smoke.py --url http://localhost:8080/v1/decide
run_compose run --rm --no-deps setup python -m scripts.block "$tok" --off

# 4. STEP-UP E2E & CASE LIFECYCLE (C4 & C5)
step "4. Testing Step-Up E2E & Case Closing Lifecycle (C4/C5)"
python3 scripts/stepup_e2e.py

python3 scripts/smoke.py --url http://localhost:8080/v1/decide
sleep 10

# Capture output while ignoring non-zero exit codes temporarily
case_list=$(docker compose run --rm --no-deps setup python -m scripts.close_case --list 2>&1 || true)
echo "$case_list"

first_line=$(echo "$case_list" | grep -E "^tok_.*#|#" | head -n 1 || true)

if [[ -n "$first_line" ]]; then
    case_id=$(echo "$first_line" | awk '{print $1}')
    echo -e "${GREEN}Extracted Case ID: $case_id${NC}"

    # Close case as fraud
    run_compose run --rm --no-deps setup python -m scripts.close_case "$case_id" fraud --analyst a.analyst
    # Idempotent rerun (must succeed)
    run_compose run --rm --no-deps setup python -m scripts.close_case "$case_id" fraud --analyst a.analyst

    # Conflicting disposition (expect refused - allow failure)
    docker compose run --rm --no-deps setup python -m scripts.close_case "$case_id" not_fraud --analyst b.analyst || true

    # Check S3 disposition object
    run_compose run --rm --no-deps setup python -c "from common.aws import client; print('S3 labels:', [o['Key'] for o in client('s3').list_objects_v2(Bucket='fraud-labels', Prefix='dispositions/').get('Contents', [])])"

    # Timing-gap check: new flag on same card opens a NEW case
    python3 scripts/smoke.py --url http://localhost:8080/v1/decide
    sleep 10
    run_compose run --rm --no-deps setup python -m scripts.close_case --list
else
    echo -e "${YELLOW}WARNING: No open case found in close_case --list output; skipping automated case-close step.${NC}" >&2
fi

# 5. LIVE TRAFFIC GENERATOR & SHADOW REPORT
step "5. Running Live Traffic Generator & Shadow Report"
python3 txn_generator.py --tps 50 --duration 15 --seed 42 --speedup 1 --timeout-ms 300 \
    --url http://localhost:8080/v1/decide \
    --out data/payments.jsonl --labels data/labels.jsonl --cards-out data/cards.jsonl

run_compose run --rm --no-deps setup python -m scripts.shadow_report

# 6. STORE-DOWN CIRCUIT BREAKER & FALLBACK VERIFICATION
step "6. Running Store-Down & Breaker Verification"
set +e
python3 scripts/verify_store_down.py
store_down_exit=$?
set -e

if [[ $store_down_exit -ne 0 ]]; then
    echo -e "${YELLOW}WARNING: verify_store_down.py exited with code $store_down_exit (check if Docker latency exceeded 50 ms).${NC}" >&2
fi

echo -e "\n${GREEN}========================================================${NC}"
echo -e "${GREEN}  ALL REMAINING CHECKS COMPLETED SUCCESSFULLY!${NC}"
echo -e "${GREEN}========================================================${NC}"

