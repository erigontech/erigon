// Copyright 2024 The Erigon Authors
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

package initial_state

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/klauspost/compress/zstd"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

const (
	hoodiGenesisValidatorsRoot = "0x212f13fc4df078b6cb7db228f1c8307566dcecf900867401a92023d7ba99cb5f"
	hoodiGenesisURL            = "https://github.com/eth-clients/hoodi/raw/main/metadata/genesis.ssz"
)

func downloadGenesisState(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("failed to download genesis state: %s", resp.Status)
	}
	return io.ReadAll(resp.Body)
}

//go:embed mainnet.state.ssz.zst
var mainnetStateCompressed []byte

//go:embed sepolia.state.ssz.zst
var sepoliaStateCompressed []byte

//go:embed gnosis.state.ssz.zst
var gnosisStateCompressed []byte

//go:embed chiado.state.ssz.zst
var chiadoStateCompressed []byte

//go:embed bloatnet.state.ssz.zst
var bloatnetStateCompressed []byte

func embeddedGenesisState(network clparams.NetworkType) ([]byte, clparams.StateVersion, bool) {
	switch network {
	case chainspec.MainnetChainID:
		return mainnetStateCompressed, clparams.Phase0Version, true
	case chainspec.SepoliaChainID:
		return sepoliaStateCompressed, clparams.Phase0Version, true
	case chainspec.GnosisChainID:
		return gnosisStateCompressed, clparams.Phase0Version, true
	case chainspec.ChiadoChainID:
		return chiadoStateCompressed, clparams.Phase0Version, true
	case chainspec.BloatnetNetworkID:
		return bloatnetStateCompressed, clparams.ElectraVersion, true
	default:
		return nil, 0, false
	}
}

func GetGenesisValidatorsRoot(network clparams.NetworkType) (common.Hash, error) {
	if network == chainspec.HoodiChainID {
		return common.HexToHash(hoodiGenesisValidatorsRoot), nil
	}
	compressed, _, ok := embeddedGenesisState(network)
	if !ok {
		return common.Hash{}, fmt.Errorf("genesis validators root is not embedded for network %d", network)
	}

	decoder, err := zstd.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return common.Hash{}, err
	}
	defer decoder.Close()
	prefix := make([]byte, raw.SlotOffsetSSZ)
	if _, err := io.ReadFull(decoder, prefix); err != nil {
		return common.Hash{}, err
	}
	return raw.GenesisValidatorsRootFromSSZ(prefix)
}

// Return genesis state
func GetGenesisState(ctx context.Context, network clparams.NetworkType) (*state.CachingBeaconState, error) {
	_, config := clparams.GetConfigsByNetwork(network)
	returnState := state.New(config)

	compressed, version, embedded := embeddedGenesisState(network)
	if network == chainspec.HoodiChainID {
		// Download genesis state by wget the url
		encodedState, err := downloadGenesisState(ctx, hoodiGenesisURL)
		if err != nil {
			return nil, err
		}
		if err := raw.ValidateGenesisValidatorsRootSSZ(common.HexToHash(hoodiGenesisValidatorsRoot), encodedState); err != nil {
			if mismatch, ok := errors.AsType[*raw.GenesisValidatorsRootMismatchError](err); ok {
				mismatch.Endpoint = hoodiGenesisURL
			}
			return nil, err
		}
		if err := returnState.DecodeSSZ(encodedState, int(clparams.DenebVersion)); err != nil {
			return nil, err
		}
		return returnState, nil
	}
	if !embedded {
		return nil, nil
	}
	decoder, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}
	defer decoder.Close()
	encodedState, err := decoder.DecodeAll(compressed, nil)
	if err != nil {
		return nil, err
	}
	if err := returnState.DecodeSSZ(encodedState, int(version)); err != nil {
		return nil, err
	}
	return returnState, nil
}

func IsGenesisStateSupported(network clparams.NetworkType) bool {
	if network == chainspec.HoodiChainID {
		return true
	}
	_, _, embedded := embeddedGenesisState(network)
	return embedded
}
