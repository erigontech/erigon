// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package commands

import (
	"encoding/hex"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/debug"
)

var (
	chainGenesisPubkeyChain string
	chainGenesisPubkeyDir   string
)

func init() {
	chainGenesisPubkeyCmd.Flags().StringVar(&chainGenesisPubkeyChain, "chain", "", "chain name, e.g. hoodi")
	chainGenesisPubkeyCmd.Flags().StringVar(&chainGenesisPubkeyDir, "dir", ".keys", "directory holding the per-chain genesis keys")
	must(chainGenesisPubkeyCmd.MarkFlagRequired("chain"))
	rootCmd.AddCommand(chainGenesisPubkeyCmd)
}

var chainGenesisPubkeyCmd = &cobra.Command{
	Use:   "chain_genesis_pubkey",
	Short: "Print the post-quantum public key (hex) of a chain's genesis key, minting it on first use",
	Long: `A chain whose genesis we did not author cannot name its own archive
authority, so Erigon embeds a per-chain genesis key that stands in for
what the genesis would have said. This mints that key on first use and
prints the public key of the frozen identity it seeds, in the chain's
default signature suite.

  integration chain_genesis_pubkey --chain hoodi --dir .keys

The private key stays at <dir>/chain-genesis-<chain>.hex with mode 0600
and is gitignored. Custody for release is not settled — see
docs/plans/20261130-authority-registry.md.

Pubkey-only output goes to stdout; logs to stderr.`,
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")
		key, created, err := snapshotauth.LoadOrCreateChainGenesisKey(chainGenesisPubkeyDir, chainGenesisPubkeyChain)
		if err != nil {
			return fmt.Errorf("chain genesis key: %w", err)
		}
		if created {
			logger.Info("[chain_genesis_pubkey] minted a fresh key",
				"chain", chainGenesisPubkeyChain,
				"path", snapshotauth.ChainGenesisKeyPath(chainGenesisPubkeyDir, chainGenesisPubkeyChain))
		}
		_, signer, err := snapshotauth.FrozenRoot(crypto.FromECDSA(key))
		if err != nil {
			return fmt.Errorf("chain genesis key: %w", err)
		}
		fmt.Println(hex.EncodeToString(signer.PublicKey()))

		return nil
	},
}
