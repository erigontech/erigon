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
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/debug"
)

var (
	grantAuthoritySeedFile string
	grantAuthorityLogFile  string
	grantAuthorityAudience string
	grantAuthorityCommand  string
	grantAuthorityValidity time.Duration
	grantAuthorityOutFile  string
)

func init() {
	grantSnapshotAuthorityCmd.Flags().StringVar(&grantAuthoritySeedFile, "root-seed", "", "path to the root's authority seed, as written by mint_snapshot_root")
	grantSnapshotAuthorityCmd.Flags().StringVar(&grantAuthorityLogFile, "root-log", "", "path to the root identity's log")
	grantSnapshotAuthorityCmd.Flags().StringVar(&grantAuthorityAudience, "audience", "", "the did:scid of the node being granted authority (it logs this at startup)")
	grantSnapshotAuthorityCmd.Flags().StringVar(&grantAuthorityCommand, "command", snapshotauth.CommandSnapshot, "the authority conferred; narrower commands are covered by wider ones")
	grantSnapshotAuthorityCmd.Flags().DurationVar(&grantAuthorityValidity, "validity", snapshotauth.DefaultAuthorityValidity, "how long the grant remains valid")
	grantSnapshotAuthorityCmd.Flags().StringVar(&grantAuthorityOutFile, "out", "", "write the bundle here, for the node's --snapshot.delegation")
	must(grantSnapshotAuthorityCmd.MarkFlagRequired("root-seed"))
	must(grantSnapshotAuthorityCmd.MarkFlagRequired("root-log"))
	must(grantSnapshotAuthorityCmd.MarkFlagRequired("audience"))
	must(grantSnapshotAuthorityCmd.MarkFlagRequired("out"))
	rootCmd.AddCommand(grantSnapshotAuthorityCmd)
}

var grantSnapshotAuthorityCmd = &cobra.Command{
	Use:   "grant_snapshot_authority",
	Short: "Grant a node authority to publish snapshots under a trust root",
	Long: `Writes a proof bundle: a grant from the root to the named node,
and the root's own log beside it so a consumer can check the grant
without the root ever being online.

Give the bundle to the node as --snapshot.delegation, and give the
printed anchor to consumers as --snapshot.trust-roots. The anchor
carries the root's identity and how far its log had run, which is what
stops a peer serving a truncated copy of it.`,
	Run: func(cmd *cobra.Command, args []string) {
		logger := debug.SetupCobra(cmd, "integration")

		// Never LoadOrCreate here: a mistyped path would mint a fresh seed
		// that speaks for nothing and report only that it cannot sign.
		if _, err := os.Stat(grantAuthoritySeedFile); err != nil {
			logger.Error("no root seed at this path; mint_snapshot_root writes one",
				"path", grantAuthoritySeedFile, "err", err)
			os.Exit(1)
		}
		seed, err := snapshotauth.AuthoritySeedStore{Path: grantAuthoritySeedFile}.LoadOrCreate()
		if err != nil {
			logger.Error("load root seed", "path", grantAuthoritySeedFile, "err", err)
			os.Exit(1)
		}
		rawLog, err := os.ReadFile(grantAuthorityLogFile)
		if err != nil {
			logger.Error("read root log", "path", grantAuthorityLogFile, "err", err)
			os.Exit(1)
		}
		rootLog, err := scid.ParseLog(rawLog)
		if err != nil {
			logger.Error("parse root log", "path", grantAuthorityLogFile, "err", err)
			os.Exit(1)
		}

		state, err := scid.VerifyLog(rootLog)
		if err != nil {
			logger.Error("verify root log", "path", grantAuthorityLogFile, "err", err)
			os.Exit(1)
		}
		now := time.Now()
		signer, err := snapshotauth.AuthoritySignerFor(cmd.Context(),
			scid.SeedKeyring{Seed: seed}, state, len(rootLog), now)
		if err != nil || signer == nil {
			logger.Error("this seed does not derive the key the root's log names as its authority",
				"seed", grantAuthoritySeedFile, "root", state.SCID, "err", err)
			os.Exit(1)
		}

		bundle, err := snapshotauth.IssueBundle(cmd.Context(), rootLog, signer,
			grantAuthorityAudience, grantAuthorityCommand, now.Add(grantAuthorityValidity))
		if err != nil {
			logger.Error("issue bundle", "audience", grantAuthorityAudience, "err", err)
			os.Exit(1)
		}
		if err := os.WriteFile(grantAuthorityOutFile, bundle, 0o600); err != nil {
			logger.Error("write bundle", "path", grantAuthorityOutFile, "err", err)
			os.Exit(1)
		}

		anchor, err := snapshotauth.AnchorSpelling(rootLog)
		if err != nil {
			logger.Error("derive anchor", "err", err)
			os.Exit(1)
		}
		logger.Info("[grant_snapshot_authority] wrote bundle", "path", grantAuthorityOutFile,
			"audience", grantAuthorityAudience, "command", grantAuthorityCommand)
		logger.Info("[grant_snapshot_authority] consumers pin", "trust_roots", anchor)
	},
}
