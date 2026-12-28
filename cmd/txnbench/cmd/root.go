package cmd

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/erigontech/erigon/common"
)

const (
	defaultRPC = "http://127.0.0.0:8545"
	envRPC     = "BENCH_RPC_URL"
)

var rootCmd = &cobra.Command{
	Use:   "bench",
	Short: "Chain-agnostic bench for eth_getTransactionByHash",
	Long:  "Generates benchdata, runs latency benchmarks for eth_getTransactionByHash, and compares results.",
}

func Execute() {
	ctx, cancel := common.RootContext()
	err := rootCmd.ExecuteContext(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func init() {
}
