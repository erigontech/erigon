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
	"encoding/base64"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/debug"
)

var (
	mintTransitionSeedFile    string
	mintTransitionLogFile     string
	mintTransitionTargetChain string
	mintTransitionValidity    time.Duration
	mintTransitionOutFile     string
)

func init() {
	mintForkTransitionCmd.Flags().StringVar(&mintTransitionSeedFile, "root-seed", "", "path to the root's authority seed, as written by mint_snapshot_root")
	mintForkTransitionCmd.Flags().StringVar(&mintTransitionLogFile, "root-log", "", "path to the root identity's log")
	mintForkTransitionCmd.Flags().StringVar(&mintTransitionTargetChain, "chain", "", "target fork chain name (must exactly match the debug_setFork target)")
	mintForkTransitionCmd.Flags().DurationVar(&mintTransitionValidity, "validity", snapshotauth.ForkTransitionValidity, "how long the UCAN remains valid")
	mintForkTransitionCmd.Flags().StringVar(&mintTransitionOutFile, "out", "", "write the base64 UCAN to this file (default: stdout)")
	must(mintForkTransitionCmd.MarkFlagRequired("root-seed"))
	must(mintForkTransitionCmd.MarkFlagRequired("root-log"))
	must(mintForkTransitionCmd.MarkFlagRequired("chain"))
	rootCmd.AddCommand(mintForkTransitionCmd)
}

var mintForkTransitionCmd = &cobra.Command{
	Use:   "mint_fork_transition",
	Short: "Mint a fork-transition UCAN authorising a debug_setFork call",
	Long: `Produces a base64-encoded proof bundle conferring
/fork/transition/<chain>, issued by the root whose log is given and
travelling with that log. Feed the result to 'integration set_fork
--authority-ucan-file' (or --authority-ucan) to authorise a
debug_setFork transition.

The target node accepts it iff the bundle reaches one of its
--snapshot.trust-roots. Because the root's log travels with the grant,
the root can stay cold and the node needs only its anchor.`,
	Run: func(cmd *cobra.Command, args []string) {
		logger := debug.SetupCobra(cmd, "integration")

		// Never LoadOrCreate: a mistyped path would mint a fresh seed that
		// speaks for nothing and report only that it cannot sign.
		if _, err := os.Stat(mintTransitionSeedFile); err != nil {
			logger.Error("no root seed at this path; mint_snapshot_root writes one",
				"path", mintTransitionSeedFile, "err", err)
			os.Exit(1)
		}
		seed, err := snapshotauth.AuthoritySeedStore{Path: mintTransitionSeedFile}.LoadOrCreate()
		if err != nil {
			logger.Error("load root seed", "path", mintTransitionSeedFile, "err", err)
			os.Exit(1)
		}
		rawLog, err := os.ReadFile(mintTransitionLogFile)
		if err != nil {
			logger.Error("read root log", "path", mintTransitionLogFile, "err", err)
			os.Exit(1)
		}
		rootLog, err := scid.ParseLog(rawLog)
		if err != nil {
			logger.Error("parse root log", "path", mintTransitionLogFile, "err", err)
			os.Exit(1)
		}
		state, err := scid.VerifyLog(rootLog)
		if err != nil {
			logger.Error("verify root log", "path", mintTransitionLogFile, "err", err)
			os.Exit(1)
		}

		now := time.Now()
		signer, err := snapshotauth.AuthoritySignerFor(cmd.Context(),
			scid.SeedKeyring{Seed: seed}, state, len(rootLog), now)
		if err != nil || signer == nil {
			logger.Error("this seed does not derive the key the root's log names as its authority",
				"seed", mintTransitionSeedFile, "root", state.SCID, "err", err)
			os.Exit(1)
		}
		enc, err := snapshotauth.MintForkTransition(cmd.Context(), rootLog, signer,
			mintTransitionTargetChain, now.Add(mintTransitionValidity))
		if err != nil {
			logger.Error("mint fork transition", "chain", mintTransitionTargetChain, "err", err)
			os.Exit(1)
		}
		b64 := base64.StdEncoding.EncodeToString(enc)

		if mintTransitionOutFile == "" {
			fmt.Println(b64)
			return
		}
		if err := os.WriteFile(mintTransitionOutFile, []byte(b64+"\n"), 0o600); err != nil {
			logger.Error("write UCAN file", "path", mintTransitionOutFile, "err", err)
			os.Exit(1)
		}
		logger.Info("[mint_fork_transition] wrote bundle",
			"chain", mintTransitionTargetChain,
			"valid_until", now.Add(mintTransitionValidity).Format(time.RFC3339),
			"path", mintTransitionOutFile,
		)
	},
}
