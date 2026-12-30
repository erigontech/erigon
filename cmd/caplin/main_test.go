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

package main

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/cmd/caplin/caplincli"
	"github.com/erigontech/erigon/cmd/caplin/caplinflags"
	"github.com/erigontech/erigon/cmd/sentinel/sentinelcli"
	"github.com/erigontech/erigon/cmd/sentinel/sentinelflags"
	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/node/logging"
)

func TestRunCaplinRefusesStoredArchive(t *testing.T) {
	dirs := datadir.Open(t.TempDir())
	cfg := clparams.CaplinConfig{
		Retention: clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}},
	}
	_, err := caplin1.ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, nil, false, log.New())
	require.NoError(t, err)
	require.True(t, cfg.RetentionStored)
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	err = db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, 0)
	})
	db.Close()
	require.NoError(t, err)

	requireStandaloneArchiveRefusal(t, dirs)
}

func TestRunCaplinLeavesPendingArchiveOnRefusal(t *testing.T) {
	dirs := datadir.Open(t.TempDir())
	archive := clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	err = db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := beacon_indicies.WriteHighestFinalized(tx, 0); err != nil {
			return err
		}
		return beacon_indicies.WriteCaplinRetentionPending(tx, archive)
	})
	db.Close()
	require.NoError(t, err)
	requireStandaloneArchiveRefusal(t, dirs)

	db, err = caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	defer db.Close()
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	stored, err := beacon_indicies.ReadCaplinRetention(tx)
	require.NoError(t, err)
	require.Nil(t, stored)
	pending, err := beacon_indicies.ReadCaplinRetentionPending(tx)
	require.NoError(t, err)
	require.Equal(t, &archive, pending)
}

func requireStandaloneArchiveRefusal(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	t.Setenv("GOMEMLIMIT", "off")
	defer log.Root().SetHandler(log.Root().GetHandler())
	data, chain := utils.DataDirFlag, utils.ChainFlag
	verbosity, disable := logging.LogVerbosityFlag, logging.LogDirDisableFlag
	cmd := &cli.Command{
		Flags:  []cli.Flag{&data, &chain, &verbosity, &disable},
		Action: runCaplinNode,
	}
	err := cmd.Run(t.Context(), []string{"caplin", "--datadir=" + dirs.DataDir, "--chain=unknown", "--log.dir.disable"})
	require.ErrorContains(t, err, "standalone Caplin keeps only the minimal Caplin retention, but the datadir stores --caplin.prune.mode=archive")
	require.ErrorContains(t, err, "--caplin-blobs")
}

func TestCaplinEngineStartup(t *testing.T) {
	for _, test := range []struct {
		name   string
		secret string
		want   string
	}{
		{"missing path", "", "missing jwt secret path"},
		{"short secret", "0123", "invalid JWT secret"},
		{"truncated secret", strings.Repeat("a", 63), "invalid JWT secret"},
		{"invalid host", strings.Repeat("ab", 32), "start Engine API"},
		{"invalid hex", strings.Repeat("zz", 32), "invalid JWT secret"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			args := []string{"caplin", "--datadir=" + dir, "--engine.api", "--engine.api.host=http://["}
			if test.secret != "" {
				path := filepath.Join(dir, "jwt.hex")
				require.NoError(t, os.WriteFile(path, []byte(test.secret), 0o600))
				args = append(args, "--engine.api.jwtsecret="+path)
			}
			data, verbosity := utils.DataDirFlag, logging.LogVerbosityFlag
			engine, host, jwt := caplinflags.RunEngineAPI, caplinflags.EngineApiHostFlag, caplinflags.JwtSecret
			cmd := &cli.Command{
				Flags:  []cli.Flag{&data, &verbosity, &engine, &host, &jwt},
				Action: runCaplinNode,
			}
			require.ErrorContains(t, cmd.Run(t.Context(), args), test.want)
		})
	}
}

func TestCaplinEngineJWTSecret(t *testing.T) {
	want := []byte("0123456789abcdefghijklmnopqrstuv")
	encoded := hex.EncodeToString(want)
	for name, secret := range map[string]string{"plain": encoded, "prefixed": "0x" + encoded + "\n"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "jwt.hex")
			require.NoError(t, os.WriteFile(path, []byte(secret), 0o600))
			data, verbosity := utils.DataDirFlag, logging.LogVerbosityFlag
			engine, jwt := caplinflags.RunEngineAPI, caplinflags.JwtSecret
			cmd := &cli.Command{
				Flags: []cli.Flag{&data, &verbosity, &engine, &jwt},
				Action: func(_ context.Context, cmd *cli.Command) error {
					cfg, err := caplincli.SetupCaplinCli(cmd)
					require.NoError(t, err)
					require.True(t, cfg.RunEngineAPI)
					require.Equal(t, want, cfg.JwtSecret)
					return nil
				},
			}
			require.NoError(t, cmd.Run(t.Context(), []string{"caplin", "--datadir=" + dir, "--engine.api", "--engine.api.jwtsecret=" + path}))
		})
	}
}

func TestCaplinWithoutEngine(t *testing.T) {
	data, verbosity := utils.DataDirFlag, logging.LogVerbosityFlag
	engine := caplinflags.RunEngineAPI
	cmd := &cli.Command{
		Flags: []cli.Flag{&data, &verbosity, &engine},
		Action: func(_ context.Context, cmd *cli.Command) error {
			cfg, err := caplincli.SetupCaplinCli(cmd)
			require.NoError(t, err)
			require.False(t, cfg.RunEngineAPI)
			require.Nil(t, cfg.JwtSecret)
			return nil
		},
	}
	require.NoError(t, cmd.Run(t.Context(), []string{"caplin", "--datadir=" + t.TempDir()}))
}

func TestCaplinSentinelBindFlags(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		host string
		port uint64
	}{
		{name: "defaults", host: "localhost", port: 7777},
		{name: "custom", args: []string{"--sentinel.addr=127.0.0.2", "--sentinel.port=8888"}, host: "127.0.0.2", port: 8888},
		{name: "ephemeral", args: []string{"--sentinel.addr=127.0.0.1", "--sentinel.port=0"}, host: "127.0.0.1", port: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			addr := sentinelflags.SentinelServerAddr
			port := sentinelflags.SentinelServerPort
			cmd := &cli.Command{
				Flags: []cli.Flag{&addr, &port},
				Action: func(_ context.Context, cmd *cli.Command) error {
					cliConfig := &caplincli.CaplinCliCfg{
						SentinelCliCfg: &sentinelcli.SentinelCliCfg{},
					}
					config := newCaplinConfig(cmd, cliConfig)
					require.Equal(t, test.host, config.SentinelAddr)
					require.Equal(t, test.port, config.SentinelPort)
					return nil
				},
			}
			require.NoError(t, cmd.Run(t.Context(), append([]string{"caplin"}, test.args...)))
		})
	}
}

func TestCaplinNATFlag(t *testing.T) {
	cmd := &cli.Command{
		Flags: caplinflags.CliFlags,
		Action: func(_ context.Context, cmd *cli.Command) error {
			config := newCaplinConfig(cmd, &caplincli.CaplinCliCfg{SentinelCliCfg: &sentinelcli.SentinelCliCfg{}})
			require.Equal(t, "extip:203.0.113.114", config.CaplinNAT)
			return nil
		},
	}
	require.NoError(t, cmd.Run(t.Context(), []string{"caplin", "--caplin.nat=extip:203.0.113.114"}))
}
