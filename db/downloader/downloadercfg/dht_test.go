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
)

// A DHT announce tells anyone who asks which info-hashes this node holds. For
// a private chain that is a disclosure, so it stays off unless asked for.
func TestDHT_OffByDefault(t *testing.T) {
	cfg := defaultTorrentClientConfig()
	assert.True(t, cfg.NoDHT, "DHT must not be on without the operator saying so")
}

func TestDHT_EnabledByTheOption(t *testing.T) {
	cfg := defaultTorrentClientConfig()
	applyCfgOpts(cfg, NewCfgOpts{EnableDHT: g.Some(true)})
	assert.False(t, cfg.NoDHT)
}

func TestDHT_StaysOffWhenTheOptionSaysSo(t *testing.T) {
	cfg := defaultTorrentClientConfig()
	applyCfgOpts(cfg, NewCfgOpts{EnableDHT: g.Some(false)})
	assert.True(t, cfg.NoDHT)
}
