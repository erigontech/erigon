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

package aura

import (
	"errors"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestRollingFinality(t *testing.T) {
	t.Run("RejectsUnknownSigners", func(t *testing.T) {
		f := NewRollingFinality([]common.Address{{1}, {2}, {3}})
		_, err := f.push(common.Hash{}, 0, []common.Address{{0}, {4}})
		assert.Error(t, err)
		_, err = f.push(common.Hash{}, 0, []common.Address{{0}, {1}, {4}})
		assert.Error(t, err)
	})
	t.Run("FinalizeMultiple", func(t *testing.T) {
		signers := []common.Address{{0}, {1}, {2}, {3}, {4}, {5}}
		f := NewRollingFinality(signers)
		// 3 / 6 signers is < 51% so no finality.
		for i := range 6 {
			l, err := f.push(common.Hash{byte(i)}, uint64(i%3), []common.Address{signers[i%3]})
			require.NoError(t, err)
			assert.Empty(t, l)
		}
		// after pushing a block signed by a fourth validator, the first four
		// blocks of the unverified chain become verified.
		l, err := f.push(common.Hash{byte(6)}, 6, []common.Address{signers[4]})
		require.NoError(t, err)
		for i := range uint64(4) {
			assert.Equal(t, common.Hash{byte(i)}, l[i].hash)
		}
		assert.Len(t, l, 4)
	})
	t.Run("FromAncestry", func(t *testing.T) {
		signers := []common.Address{{0}, {1}, {2}, {3}, {4}, {5}}
		f := NewRollingFinality(signers)
		i := 12
		get := func(hash common.Hash) ([]common.Address, common.Hash, common.Hash, uint64, bool) {
			i--
			if i == -1 {
				return nil, common.Hash{}, common.Hash{}, 0, false
			}
			return []common.Address{signers[i%6]}, common.Hash{byte(i)}, common.Hash{byte(i - 1)}, uint64(i), true
		}
		err := f.buildAncestrySubChain(get, common.Hash{11}, common.Hash{99})
		require.NoError(t, err)
		assert.Equal(t, 3, f.headers.l.Len())
		assert.Equal(t, common.Hash{11}, *f.lastPushed)
	})
	t.Run("FromAncestryMultipleSigners", func(t *testing.T) {
		signers := []common.Address{{0}, {1}, {2}, {3}, {4}, {5}}
		f := NewRollingFinality(signers)
		i := 12
		get := func(hash common.Hash) ([]common.Address, common.Hash, common.Hash, uint64, bool) {
			i--
			if i == -1 {
				return nil, common.Hash{}, common.Hash{}, 0, false
			}
			return []common.Address{signers[i%6], signers[(i+1)%6], signers[(i+2)%6]}, common.Hash{byte(i)}, common.Hash{byte(i - 1)}, uint64(i), true
		}
		err := f.buildAncestrySubChain(get, common.Hash{11}, common.Hash{99})
		require.NoError(t, err)

		// only the last hash has < 51% of authorities' signatures
		assert.Equal(t, 1, f.headers.l.Len())
		assert.Equal(t, common.Hash{11}, f.headers.Front().hash)
		assert.Equal(t, common.Hash{11}, *f.lastPushed)
	})
}

// headerByHash serves one header by its hash, the only chain read of zoomToAfter.
type headerByHash struct {
	rules.ChainReader
	header *types.Header
}

func (c headerByHash) GetHeaderByHash(hash common.Hash) *types.Header {
	if hash == c.header.Hash() {
		return c.header
	}
	return nil
}

// TestZoomToAfterCallError checks that a failing validator set call, an unreadable stored transition or a missing epoch
// returns without an epoch and leaves the next zoom forced, so that it reads the epoch again instead of keeping the
// previous finality checker.
func TestZoomToAfterCallError(t *testing.T) {
	a, contract := common.Address{1}, common.Address{0xaa}
	validators := newValidatorSetFromJson(&chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{
		0: {List: []common.Address{{2}}},
		2: {SafeContract: &contract},
	}}, nil)
	header := &types.Header{Number: *uint256.NewInt(2)}
	setProof, err := rlp.EncodeToBytes(&FirstValidatorSetProof{ContractAddress: contract, Header: header})
	require.NoError(t, err)
	proof, err := rlp.EncodeToBytes(&EpochTransitionProof{SignalNumber: 2, SetProof: setProof})
	require.NoError(t, err)
	epochs := newEpochReader(mdbxtest.NewTestDB(t, dbcfg.ChainDB))
	require.NoError(t, epochs.PutEpoch(header.Hash(), 2, proof))
	list, err := NewValidatorSafeContract(contract, nil).abi.Methods["getValidators"].Outputs.Pack([]common.Address{a})
	require.NoError(t, err)

	e, chain := NewEpochManager(), headerByHash{header: header}
	reverted := errors.New("execution reverted")
	failing := func(accounts.Address, []byte) ([]byte, error) { return nil, reverted }
	_, _, _, err = e.zoomToAfter(chain, epochs, validators, header.Hash(), failing)
	require.ErrorIs(t, err, reverted)
	require.True(t, e.force)
	// Finalizing the next block fails with it too.
	c := &AuRa{e: epochs, EpochManager: e, cfg: AuthorityRoundParams{Validators: validators, BlockReward: []BlockReward{{amount: new(uint256.Int)}}}}
	child := &types.Header{Number: *uint256.NewInt(3), ParentHash: header.Hash()}
	_, err = c.Finalize(nil, child, state.New(state.NewNoopReader()), nil, nil, nil, chain, failing, false, log.New())
	require.ErrorIs(t, err, reverted)

	finality, number, ok, err := e.zoomToAfter(chain, epochs, validators, header.Hash(), func(accounts.Address, []byte) ([]byte, error) { return list, nil })
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, e.force)
	require.Equal(t, uint64(2), number)
	require.Equal(t, []common.Address{a}, finality.signers.validators)

	// A stored transition that does not decode fails the same way.
	next := &types.Header{Number: *uint256.NewInt(3), ParentHash: header.Hash()}
	require.NoError(t, epochs.PutEpoch(next.Hash(), 3, []byte{1}))
	e.noteNewEpoch()
	_, _, _, err = e.zoomToAfter(headerByHash{header: next}, epochs, validators, next.Hash(), nil)
	require.ErrorContains(t, err, "epoch transition at block 3: rlp: ")
	require.True(t, e.force)

	// So does a zoom to a block whose epoch is not found.
	_, _, ok, err = e.zoomToAfter(chain, epochs, validators, common.Hash{1}, nil)
	require.NoError(t, err)
	require.False(t, ok)
	require.True(t, e.force)
}
