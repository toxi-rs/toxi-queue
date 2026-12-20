#!/usr/bin/env bash
# Run the queue battletest against real backing services.
#
# Without the service URLs the backends that need a server skip themselves,
# which makes for a cheerful and nearly worthless run. Point it at real
# ones. The known gaps are reprinted at the end: those are tests that are
# asserting true things the queue does not do yet.
set -uo pipefail

: "${TOXI_QUEUE_TEST_DATABASE_URL:=}"
: "${TOXI_QUEUE_TEST_REDIS_URL:=}"
: "${TOXI_QUEUE_TEST_REDIS_DISRUPT_URL:=}"
export TOXI_QUEUE_TEST_DATABASE_URL TOXI_QUEUE_TEST_REDIS_URL TOXI_QUEUE_TEST_REDIS_DISRUPT_URL

out=$(mktemp)
trap 'rm -f "$out"' EXIT

cargo test --test battletest -- --nocapture "$@" 2>&1 | tee "$out"
status=${PIPESTATUS[0]}

echo
echo "=============================================================="
if grep -q '^SKIP ' "$out"; then
    echo "SKIPPED BACKENDS (these ran against nothing):"
    grep '^SKIP ' "$out" | sort -u | sed 's/^/  /'
    echo
fi
if grep -q '^KNOWN GAP ' "$out"; then
    echo "KNOWN GAPS (asserted, still failing, recorded in common.rs):"
    grep -A1 '^KNOWN GAP ' "$out" | grep -v '^--$' | sed 's/^/  /'
    echo
    echo "  $(grep -c '^KNOWN GAP ' "$out") behaviours the queue is advertised"
    echo "  to have and does not. They are bugs, not test debt."
else
    echo "No known gaps reported."
fi
echo "=============================================================="
exit "$status"
