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
   # The reference system runs geth > v1.17.11, which has changes that Erigon has only on main.
   # Re-enable a test if its change is backported to this branch.
   debug_traceBlockByNumber/test_24.json # struct log refund before the step (#27534)
   debug_traceCall/test_41.json # default gas cap of 200M (#27707)
   debug_traceCall/test_42.json # default gas cap of 200M (#27707)
   debug_traceCall/test_43.json # default gas cap of 200M (#27707)
   eth_blobBaseFee/test_01.json # blob base fee of the next block (#27930)
   debug_traceBlockByNumber/test_30.json # huge JSON response => slow diff
   debug_traceCallMany
   erigon_
   eth_callBundle
   eth_fillTransaction/test_13.json # Geth returns -32000 for differing data/input, Erigon -32602 (invalid params)
   # Erigon applies the EIP-7825 gas cap in eth_simulateV1 with validation since #27811, backport of #27444 (ethereum/execution-apis#1066).
   # Geth does the same since ethereum/go-ethereum#36337, merged after v1.17.11 and not released yet.
   # Re-enable once the reference system runs a version with this fix (new geth release).
   eth_simulateV1/test_37.json
   eth_simulateV1/test_81.json
   eth_simulateV1/test_114.json
   ots_
   parity_
   trace_
)

# Transform the array into a comma-separated string
DISABLED_TESTS=$(IFS=,; echo "${DISABLED_TEST_LIST[*]}")

# Call the main test runner script with the required and optional parameters
"$(dirname "$0")/run_rpc_tests.sh" mainnet "$RPC_VERSION" "$DISABLED_TESTS" "$WORKSPACE" "$RESULT_DIR" "latest" "$REFERENCE_HOST" "do-not-compare-error-message" "$DUMP_RESPONSE"
