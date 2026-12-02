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
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/debug"
)

var identityAnchorDatadir string

func init() {
	identityAnchorCmd.Flags().StringVar(&identityAnchorDatadir, "datadir", "", "datadir of the node whose anchor to print")
	must(identityAnchorCmd.MarkFlagRequired("datadir"))
	rootCmd.AddCommand(identityAnchorCmd)
}

var identityAnchorCmd = &cobra.Command{
	Use:   "identity_anchor",
	Short: "Print the trust-root anchor for a node's own identity",
	Long: `Prints what a consumer pins to trust this node directly: its
identity and how far its log had run. The node's log travels in its own
proof bundle, so a consumer needs nothing but this string.

Use it to pin a publisher you run yourself. A node that was granted
authority by somebody else should be trusted through that root instead,
so that replacing the node does not mean reconfiguring its consumers.`,
	Run: func(cmd *cobra.Command, args []string) {
		logger := debug.SetupCobra(cmd, "integration")

		path := filepath.Join(identityAnchorDatadir, snapshotauth.DefaultNodeIdentityFileName)
		raw, err := os.ReadFile(path)
		if err != nil {
			logger.Error("read node identity", "path", path, "err", err)
			os.Exit(1)
		}
		entries, err := scid.ParseLog(raw)
		if err != nil {
			logger.Error("parse node identity", "path", path, "err", err)
			os.Exit(1)
		}
		anchor, err := snapshotauth.AnchorSpelling(entries)
		if err != nil {
			logger.Error("derive anchor", "path", path, "err", err)
			os.Exit(1)
		}
		fmt.Println(anchor)
	},
}
