package commands

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli"
	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/execution/engineapi"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/node/debug"
	"github.com/spf13/cobra"
)

func init() {
	withDataDir(triggerFCU)

	triggerFCU.Flags().StringVar(&blockHash, "blockhash", "", "head block hash")
	must(triggerFCU.MarkFlagRequired("blockhash"))

	triggerFCU.Flags().StringVar(&engineEndpoint, "engineendpoint", "", "engine API endpoint")
	must(triggerFCU.MarkFlagRequired("engineendpoint"))

	rootCmd.AddCommand(triggerFCU)
}

var blockHash string

var engineEndpoint string

var triggerFCU = &cobra.Command{
	Use:   "trigger_fcu",
	Short: "Trigger forkChoiceUpdate manually for testing purposes",
	Long: `This command simulates a forkChoiceUpdate call from an external CL to a specific block hash.

This is specially useful on devnets where there are network constraints (e.g. few slow peers), so you can test Erigon in isolation without having to rely on an external CL up to a certain known block.
`,
	Args:         cobra.ArbitraryArgs,
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")
		ctx := cmd.Context()
		dirs := datadir.New(datadirCli)
		jwt := filepath.Join(dirs.DataDir, "jwt.hex")

		jwtConfig := &httpcfg.HttpCfg{JWTSecretPath: jwt}
		jwtSecret, err := cli.ObtainJWTSecret(jwtConfig, logger)
		if err != nil {
			return fmt.Errorf("failed while reading jwt secret: %w", err)
		}

		engineApiClient, err := engineapi.DialJsonRpcClient(engineEndpoint, jwtSecret, logger)
		if err != nil {
			return fmt.Errorf("failed while connecting to engine API endpoint: %w", err)
		}
		hash := common.HexToHash(blockHash)
		fcu := &engine_types.ForkChoiceState{
			HeadHash:           hash,
			SafeBlockHash:      hash,
			FinalizedBlockHash: hash,
		}
		resp, err := engineApiClient.ForkchoiceUpdatedV3(ctx, fcu, nil)
		if err != nil {
			return fmt.Errorf("failed while sending forkChoiceUpdate: %w", err)
		}
		if err := fcuResult(resp); err != nil {
			return err
		}
		logger.Info("forkChoiceUpdate accepted", "head", hash)
		return nil
	},
}

// fcuResult turns a forkchoice response into an outcome. A head the node
// answered SYNCING or INVALID for executed nothing, so reporting it as success
// hides the only thing the caller asked.
func fcuResult(resp *engine_types.ForkChoiceUpdatedResponse) error {
	if resp == nil || resp.PayloadStatus == nil {
		return errors.New("forkChoiceUpdate returned no payload status")
	}
	if resp.PayloadStatus.Status == engine_types.ValidStatus {
		return nil
	}
	if valErr := resp.PayloadStatus.ValidationError; valErr != nil && valErr.Error() != nil {
		return fmt.Errorf("forkChoiceUpdate was not accepted: %s: %w", resp.PayloadStatus.Status, valErr.Error())
	}
	return fmt.Errorf("forkChoiceUpdate was not accepted: %s", resp.PayloadStatus.Status)
}
