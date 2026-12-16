#!/bin/bash
set -e # Enable exit on error

source "$(dirname "$0")/rpc_version.env"
if [ -z "$RPC_VERSION" ]; then
  echo "Error: RPC_VERSION is not set in rpc_version.env"
  exit 1
fi

# The workspace directory, no default because run_rpc_tests has it
WORKSPACE="$1"
# The result directory, no default because run_rpc_tests has it
RESULT_DIR="$2"
# The host address where the reference client runs
REFERENCE_HOST="$3"
# The response dump mode
DUMP_RESPONSE="$4"

if [ -z "$REFERENCE_HOST" ]; then
    echo "*WARNING*: REFERENCE_HOST is not set, RPC tests on latest will run without reference comparison"
    echo "*WARNING*: RPC responses are available for inspection in results directory"
    DUMP_RESPONSE="always-dump-response"
fi

# Disabled tests for Ethereum mainnet
DISABLED_TEST_LIST=(
   # Erigon reports the struct log refund before the step since #27534 (execution-apis spec).
   # Geth does the same since ethereum/go-ethereum#36370, merged after v1.17.11 and not released yet.
   # Re-enable once the reference system runs a version with this fix (new geth release).
   debug_traceBlockByNumber/test_24.json
   debug_traceBlockByNumber/test_30.json # huge JSON response => slow diff
   # Erigon's default --rpc.gascap is 200M since #27707, so calls without gas start from 200M.
   # Geth does the same since ethereum/go-ethereum#36372, merged after v1.17.11 and not released yet.
   # Re-enable once the reference system runs a version with this change (new geth release).
   debug_traceCall/test_41.json
   debug_traceCall/test_42.json
   debug_traceCall/test_43.json
   debug_traceCallMany
   erigon_
   eth_callBundle
   eth_fillTransaction/test_13.json # Geth returns -32000 for differing data/input, Erigon -32602 (invalid params)
   # A call without gas gets a different gas than in geth v1.17.11, so the transaction and block hashes differ:
   # with validation, the EIP-7825 gas cap since #27444 (ethereum/go-ethereum#36337); without validation,
   # the 200M --rpc.gascap since #27707 (ethereum/go-ethereum#36372). Both geth changes are merged after v1.17.11.
   # Re-enable once the reference system runs a version with these changes (new geth release).
   eth_simulateV1
   ots_
   parity_
   trace_
)

# Transform the array into a comma-separated string
DISABLED_TESTS=$(IFS=,; echo "${DISABLED_TEST_LIST[*]}")

# Call the main test runner script with the required and optional parameters
"$(dirname "$0")/run_rpc_tests.sh" mainnet "$RPC_VERSION" "$DISABLED_TESTS" "$WORKSPACE" "$RESULT_DIR" "latest" "$REFERENCE_HOST" "do-not-compare-error-message" "$DUMP_RESPONSE"
