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
	"fmt"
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
	grantAuthorityGrants   []string
	grantAuthorityOutFile  string
)

func init() {
	grantSnapshotAuthorityCmd.Flags().StringVar(&grantAuthoritySeedFile, "root-seed", "", "path to the root's authority seed, as written by mint_snapshot_root")
	grantSnapshotAuthorityCmd.Flags().StringVar(&grantAuthorityLogFile, "root-log", "", "path to the root identity's log")
	grantSnapshotAuthorityCmd.Flags().StringVar(&grantAuthorityAudience, "audience", "", "the did:scid of the node being granted authority (it logs this at startup)")
	grantSnapshotAuthorityCmd.Flags().StringArrayVar(&grantAuthorityGrants, "grant", []string{snapshotauth.CommandSnapshot},
		"a command conferred, as command or command=validity; repeat for several grants in one bundle")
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
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")

		// Never LoadOrCreate here: a mistyped path would mint a fresh seed
		// that speaks for nothing and report only that it cannot sign.
		if _, err := os.Stat(grantAuthoritySeedFile); err != nil {
			return fmt.Errorf("no root seed at this path; mint_snapshot_root writes one path=%v: %w", grantAuthoritySeedFile, err)
		}
		seed, err := snapshotauth.AuthoritySeedStore{Path: grantAuthoritySeedFile}.LoadOrCreate()
		if err != nil {
			return fmt.Errorf("load root seed path=%v: %w", grantAuthoritySeedFile, err)
		}
		rawLog, err := os.ReadFile(grantAuthorityLogFile)
		if err != nil {
			return fmt.Errorf("read root log path=%v: %w", grantAuthorityLogFile, err)
		}
		rootLog, err := scid.ParseLog(rawLog)
		if err != nil {
			return fmt.Errorf("parse root log path=%v: %w", grantAuthorityLogFile, err)
		}

		state, err := scid.VerifyLog(rootLog)
		if err != nil {
			return fmt.Errorf("verify root log path=%v: %w", grantAuthorityLogFile, err)
		}
		now := time.Now()
		signer, err := snapshotauth.AuthoritySignerFor(cmd.Context(),
			scid.SeedKeyring{Seed: seed}, state, len(rootLog), now)
		if err != nil || signer == nil {
			return fmt.Errorf("this seed does not derive the key the root's log names as its authority seed=%v root=%v: %w", grantAuthoritySeedFile, state.SCID, err)
		}

		grants, err := snapshotauth.ParseGrantSpecs(grantAuthorityGrants)
		if err != nil {
			return fmt.Errorf("parse grants: %w", err)
		}
		bundle, err := snapshotauth.IssueBundle(cmd.Context(), rootLog, signer, grantAuthorityAudience, grants, now)
		if err != nil {
			return fmt.Errorf("issue bundle audience=%v: %w", grantAuthorityAudience, err)
		}
		if err := os.WriteFile(grantAuthorityOutFile, bundle, 0o600); err != nil {
			return fmt.Errorf("write bundle path=%v: %w", grantAuthorityOutFile, err)
		}

		anchor, err := snapshotauth.AnchorSpelling(rootLog)
		if err != nil {
			return fmt.Errorf("derive anchor: %w", err)
		}
		logger.Info("[grant_snapshot_authority] wrote bundle", "path", grantAuthorityOutFile,
			"audience", grantAuthorityAudience, "grants", grantAuthorityGrants)
		logger.Info("[grant_snapshot_authority] consumers pin", "trust_roots", anchor)

		return nil
	},
}
