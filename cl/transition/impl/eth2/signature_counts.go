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

package eth2

import (
	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

func GetAttestationSignatureCount(body cltypes.GenericBeaconBody) uint64 {
	return state.GetAttestationSignatureCount(body)
}

func GetAttesterSlashingSignatureCount(body cltypes.GenericBeaconBody) uint64 {
	return state.GetAttesterSlashingSignatureCount(body)
}

func GetOrbitAttestationSignatureCount(s abstract.BeaconState, body cltypes.GenericBeaconBody) (uint64, error) {
	return state.GetOrbitAttestationSignatureCount(s, body)
}

func HasValidSignatureCounts(cfg *clparams.BeaconChainConfig, body cltypes.GenericBeaconBody) bool {
	return state.HasValidSignatureCounts(cfg, body)
}
