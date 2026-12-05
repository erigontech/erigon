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

package downloadercfg

import (
	"testing"

	g "github.com/anacrolix/generics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A DHT announce tells anyone who asks which info-hashes this node holds. For
// a private chain that is a disclosure, so it stays off unless asked for.
func TestDHT_OffByDefault(t *testing.T) {
	cfg := defaultTorrentClientConfig()
	assert.True(t, cfg.NoDHT, "DHT must not be on without the operator saying so")
}

func TestDHT_EnabledByTheOption(t *testing.T) {
	cfg := defaultTorrentClientConfig()
	require.NoError(t, applyCfgOpts(cfg, NewCfgOpts{EnableDHT: g.Some(true)}))
	assert.False(t, cfg.NoDHT)
}

func TestDHT_StaysOffWhenTheOptionSaysSo(t *testing.T) {
	cfg := defaultTorrentClientConfig()
	require.NoError(t, applyCfgOpts(cfg, NewCfgOpts{EnableDHT: g.Some(false)}))
	assert.True(t, cfg.NoDHT)
}

// Turning authorization on takes the client's own sockets away, so an
// unauthorized peer is left with nothing to connect to.
func TestSwarmAuth_TakesAwayTheDefaultSockets(t *testing.T) {
	cfg := defaultTorrentClientConfig()
	require.NoError(t, applyCfgOpts(cfg, NewCfgOpts{SwarmAuth: g.Some(true)}))
	assert.True(t, cfg.DisableTCP)
	assert.True(t, cfg.DisableUTP)
}

func TestSwarmAuth_LeavesThemAloneByDefault(t *testing.T) {
	cfg := defaultTorrentClientConfig()
	require.NoError(t, applyCfgOpts(cfg, NewCfgOpts{}))
	assert.False(t, cfg.DisableTCP)
	assert.False(t, cfg.DisableUTP)
}

// A DHT announce publishes which info-hashes this node holds, which is the
// disclosure authorization exists to prevent. Refused rather than quietly
// resolved either way.
func TestSwarmAuth_RefusesToRunAlongsideTheDHT(t *testing.T) {
	cfg := defaultTorrentClientConfig()
	err := applyCfgOpts(cfg, NewCfgOpts{SwarmAuth: g.Some(true), EnableDHT: g.Some(true)})
	require.ErrorContains(t, err, "cannot use the DHT")
}

// A closed swarm's public socket judges each connection by the torrent its
// handshake names, which an encrypted handshake hides.
func TestSwarmAuth_KeepsHandshakesReadable(t *testing.T) {
	cfg := defaultTorrentClientConfig()
	require.NoError(t, applyCfgOpts(cfg, NewCfgOpts{SwarmAuth: g.Some(true)}))
	assert.Equal(t, PlaintextHandshakes, cfg.HeaderObfuscationPolicy)
	assert.False(t, cfg.HeaderObfuscationPolicy.Preferred)
	assert.True(t, cfg.HeaderObfuscationPolicy.RequirePreferred)
}
