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

package consensus_tests

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/ssz"
)

type unmarshalerMarshalerHashable interface {
	ssz.EncodableSSZ
	ssz.HashableSSZ
	clonable.Clonable
}

type Root struct {
	Root string `yaml:"root"`
}

const (
	rootsFile      = "roots.yaml"
	serializedFile = "serialized.ssz_snappy"
	metaFile       = "meta.yaml"
)

// sszStaticCaseValid reports whether the case expects a successful decode.
// Cases without a meta.yaml are valid.
func sszStaticCaseValid(t *testing.T, fsroot fs.FS) bool {
	metaBytes, err := fs.ReadFile(fsroot, metaFile)
	if errors.Is(err, fs.ErrNotExist) {
		return true
	}
	require.NoError(t, err)
	meta := struct {
		Valid bool `yaml:"valid"`
	}{Valid: true}
	require.NoError(t, yaml.Unmarshal(metaBytes, &meta))
	return meta.Valid
}

func requireInvalidSSZ(t *testing.T, fsroot fs.FS, decode func(encoded []byte) error) {
	snappyEncoded, err := fs.ReadFile(fsroot, serializedFile)
	require.NoError(t, err)
	encoded, err := utils.DecompressSnappy(snappyEncoded, false)
	require.NoError(t, err)
	require.Error(t, decode(encoded), "decoding an invalid case must fail")
}

func getSSZStaticConsensusTest[T unmarshalerMarshalerHashable](ref T) spectest.Handler {
	return spectest.HandlerFunc(func(t *testing.T, fsroot fs.FS, c spectest.TestCase) (err error) {
		object := ref.Clone().(unmarshalerMarshalerHashable)
		if versionObj, ok := object.(interface{ SetVersion(clparams.StateVersion) }); ok {
			// Note: a bit tricky to change version here :(
			versionObj.SetVersion(c.Version())
		}
		if !sszStaticCaseValid(t, fsroot) {
			requireInvalidSSZ(t, fsroot, func(encoded []byte) error {
				return object.DecodeSSZ(encoded, int(c.Version()))
			})
			return nil
		}
		rootBytes, err := fs.ReadFile(fsroot, rootsFile)
		require.NoError(t, err)
		root := Root{}
		err = yaml.Unmarshal(rootBytes, &root)
		require.NoError(t, err)
		expectedRoot := common.HexToHash(root.Root)
		_, isBeaconState := object.(*state.CachingBeaconState)

		snappyEncoded, err := fs.ReadFile(fsroot, serializedFile)
		require.NoError(t, err)
		encoded, err := utils.DecompressSnappy(snappyEncoded, false)
		require.NoError(t, err)

		if err := object.DecodeSSZ(encoded, int(c.Version())); err != nil && !isBeaconState {
			return err
		}

		haveRoot, err := object.HashSSZ()
		require.NoError(t, err)
		require.EqualValues(t, expectedRoot, haveRoot)
		// Cannot test it without a config. ?????
		if isBeaconState {
			return nil
		}
		haveEncoded, err := object.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, haveEncoded, encoded)
		// Now let it do the encoding in snapshot format
		if blk, ok := object.(*cltypes.SignedBeaconBlock); ok {
			var b bytes.Buffer
			_, err := snapshot_format.WriteBlockForSnapshot(&b, blk, nil)
			require.NoError(t, err)
			var br snapshot_format.MockBlockReader
			if blk.Version() >= clparams.BellatrixVersion {
				br = snapshot_format.MockBlockReader{Block: blk.Block.Body.ExecutionPayload}
			}

			blk2, err := snapshot_format.ReadBlockFromSnapshot(&b, &br, &clparams.MainnetBeaconConfig)
			require.NoError(t, err)

			haveRoot, err := blk2.HashSSZ()
			require.NoError(t, err)
			require.EqualValues(t, expectedRoot, haveRoot)
		}
		if _, ok := object.(*solid.Checkpoint); ok {
			return nil
		}
		if _, ok := object.(*solid.AttestationData); ok {
			return nil
		}
		if _, ok := object.(solid.Validator); ok {
			return nil
		}

		obj2 := object.Clone()
		if versionObj, ok := obj2.(interface{ SetVersion(clparams.StateVersion) }); ok {
			// Note: a bit tricky to change version here :(
			versionObj.SetVersion(c.Version())
		}
		// test json
		jsonBlock, err := json.Marshal(object)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(jsonBlock, obj2))

		haveRoot, err = obj2.(unmarshalerMarshalerHashable).HashSSZ()
		require.NoError(t, err)
		require.Equal(t, expectedRoot, common.Hash(haveRoot))

		return nil
	})
}

func sszStaticTestByEmptyObject[T unmarshalerMarshalerHashable](
	obj T, opts ...func(*sszStaticTestOption),
) spectest.Handler {
	return sszStaticTestNewObjectByFunc(func(v clparams.StateVersion) T {
		return obj.Clone().(T)
	}, opts...)
}

func sszStaticTestNewObjectByFunc[T unmarshalerMarshalerHashable](
	newObjFunc func(v clparams.StateVersion) T, opts ...func(*sszStaticTestOption),
) spectest.Handler {
	return spectest.HandlerFunc(func(t *testing.T, fsroot fs.FS, c spectest.TestCase) (err error) {
		testOptions := sszStaticTestOption{}
		for _, opt := range opts {
			opt(&testOptions)
		}

		if c.Version() < testOptions.runAfterVersion {
			// skip
			return nil
		}

		// new container
		object := newObjFunc(c.Version())
		decode := object.DecodeSSZ
		if withConfig, ok := any(object).(interface {
			DecodeSSZWithConfig([]byte, int, *clparams.BeaconChainConfig) error
		}); ok {
			decode = func(buf []byte, version int) error {
				return withConfig.DecodeSSZWithConfig(buf, version, &clparams.MainnetBeaconConfig)
			}
		}

		if !sszStaticCaseValid(t, fsroot) {
			requireInvalidSSZ(t, fsroot, func(encoded []byte) error {
				return decode(encoded, int(c.Version()))
			})
			return nil
		}

		// expected root
		rootBytes, err := fs.ReadFile(fsroot, rootsFile)
		require.NoError(t, err)
		root := Root{}
		require.NoError(t, yaml.Unmarshal(rootBytes, &root))
		expectedRoot := common.HexToHash(root.Root)

		// read ssz bytes and decode
		snappyEncoded, err := fs.ReadFile(fsroot, serializedFile)
		require.NoError(t, err)
		encoded, err := utils.DecompressSnappy(snappyEncoded, false)
		require.NoError(t, err)
		if err := decode(encoded, int(c.Version())); err != nil {
			return err
		}

		// 1. check hash root
		hashRoot, err := object.HashSSZ()
		require.NoError(t, err)
		require.EqualValues(t, expectedRoot, hashRoot, "hash root not equal")

		// 2. check ssz bytes
		sszBytes, err := object.EncodeSSZ(nil)
		require.NoError(t, err)
		require.True(t, bytes.Equal(encoded, sszBytes), "ssz bytes not equal")

		if testOptions.testJson {
			jsonObject := newObjFunc(c.Version())
			// make sure object data stay the same after marshal and unmarshal
			jsonBytes, err := json.Marshal(object)
			require.NoError(t, err, "json.Marshal failed")
			require.NoError(t, json.Unmarshal(jsonBytes, jsonObject), "json.Unmarshal failed")
			// check hash root again
			hashRoot, err := jsonObject.HashSSZ()
			require.NoError(t, err, "failed in HashSSZ")
			require.Equal(t, expectedRoot, common.Hash(hashRoot), "json not equal")
		}
		return nil
	})
}

type sszStaticTestOption struct {
	testJson        bool
	runAfterVersion clparams.StateVersion
}

func withTestJson() func(*sszStaticTestOption) {
	return func(opt *sszStaticTestOption) {
		opt.testJson = true
	}
}

func runAfterVersion(version clparams.StateVersion) func(*sszStaticTestOption) {
	return func(opt *sszStaticTestOption) {
		opt.runAfterVersion = version
	}
}
