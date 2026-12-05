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
	"os"

	"github.com/spf13/cobra"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/debug"
)

var (
	trustRootPubkeyKeyFile  string
	trustRootPubkeyGenerate bool
)

func init() {
	trustRootPubkeyCmd.Flags().StringVar(&trustRootPubkeyKeyFile, "key", "", "path to a hex-encoded secp256k1 private key file")
	trustRootPubkeyCmd.Flags().BoolVar(&trustRootPubkeyGenerate, "generate-if-missing", false, "if --key does not exist, generate a fresh secp256k1 key and save it to that path (0600)")
	must(trustRootPubkeyCmd.MarkFlagRequired("key"))
	rootCmd.AddCommand(trustRootPubkeyCmd)
}

var trustRootPubkeyCmd = &cobra.Command{
	Use:   "trust_root_pubkey",
	Short: "Print the post-quantum public key (hex) of the frozen trust root a key file seeds",
	Long: `Reads a hex-encoded 32-byte secret (same format as crypto.LoadECDSA —
one hex line, no 0x prefix), derives the frozen root identity it seeds in
the default signature suite, and prints that root's public key as hex.
That form is directly accepted by --snapshot.trust-roots, so scripts can
pipe:

  ROOT_PUB=$(integration trust_root_pubkey --key "$KEY_FILE" --generate-if-missing)
  erigon ... --snapshot.trust-roots="$ROOT_PUB"

Pubkey-only output goes to stdout; logs to stderr.

With --generate-if-missing, an absent --key file triggers a fresh
key generation at that path (0600) instead of failing.`,
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")
		if trustRootPubkeyGenerate {
			if _, err := os.Stat(trustRootPubkeyKeyFile); os.IsNotExist(err) {
				k, err := crypto.GenerateKey()
				if err != nil {
					return fmt.Errorf("generate key: %w", err)
				}
				if err := crypto.SaveECDSA(trustRootPubkeyKeyFile, k); err != nil {
					return fmt.Errorf("save key path=%v: %w", trustRootPubkeyKeyFile, err)
				}
				if err := os.Chmod(trustRootPubkeyKeyFile, 0o600); err != nil {
					return fmt.Errorf("chmod key path=%v: %w", trustRootPubkeyKeyFile, err)
				}
				logger.Info("[trust_root_pubkey] generated fresh key", "path", trustRootPubkeyKeyFile)
			} else if err != nil {
				return fmt.Errorf("stat key path=%v: %w", trustRootPubkeyKeyFile, err)
			}
		}
		key, err := crypto.LoadECDSA(trustRootPubkeyKeyFile)
		if err != nil {
			return fmt.Errorf("load key path=%v: %w", trustRootPubkeyKeyFile, err)
		}
		_, signer, err := snapshotauth.FrozenRoot(crypto.FromECDSA(key))
		if err != nil {
			return fmt.Errorf("derive root path=%v: %w", trustRootPubkeyKeyFile, err)
		}
		fmt.Println(hex.EncodeToString(signer.PublicKey()))

		return nil
	},
}
