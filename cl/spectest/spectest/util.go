package spectest

import (
	"fmt"
	"io/fs"
	"os"

	"gopkg.in/yaml.v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common/ssz"
)

func ReadMeta(root fs.FS, name string, obj any) error {
	bts, err := fs.ReadFile(root, name)
	if err != nil {
		return fmt.Errorf("couldnt read meta: %w", err)
	}
	err = yaml.Unmarshal(bts, obj)
	if err != nil {
		return fmt.Errorf("couldnt parse meta: %w", err)
	}
	return nil
}

func ReadYml(root fs.FS, name string, obj any) error {
	bts, err := fs.ReadFile(root, name)
	if err != nil {
		return fmt.Errorf("couldnt read meta: %w", err)
	}
	err = yaml.Unmarshal(bts, obj)
	if err != nil {
		return fmt.Errorf("couldnt parse meta: %w", err)
	}
	return nil
}

func ReadSsz(root fs.FS, version clparams.StateVersion, name string, obj ssz.Unmarshaler) error {
	bts, err := fs.ReadFile(root, name)
	if err != nil {
		return fmt.Errorf("couldnt read meta: %w", err)
	}
	return utils.DecodeSSZSnappy(obj, bts, int(version))
}

func ReadSszOld(root fs.FS, obj ssz.Unmarshaler, version clparams.StateVersion, name string) error {
	return ReadSsz(root, version, name, obj)
}

func ReadBeaconState(root fs.FS, version clparams.StateVersion, name string) (*state.CachingBeaconState, error) {
	config := clparams.MainnetBeaconConfig
	return readBeaconState(root, version, name, &config)
}

func (t *TestCase) ReadBeaconState(root fs.FS, name string) (*state.CachingBeaconState, error) {
	config := clparams.MainnetBeaconConfig
	if t.ConfigName == "minimal" {
		clparams.ApplyMinimalPreset(&config)
		config.MinPerEpochChurnLimit = 2
		config.ChurnLimitQuotient = 32
		config.MaxPerEpochActivationChurnLimit = 4
		config.MinPerEpochChurnLimitElectra = 64_000_000_000
		config.MaxPerEpochActivationExitChurnLimit = 128_000_000_000
		config.ChurnLimitQuotientGloas = 16
		config.ConsolidationChurnLimitQuotient = 32
		config.MaxPerEpochActivationChurnLimitGloas = 128_000_000_000
	}
	return readBeaconState(root, t.Version(), name, &config)
}

func readBeaconState(root fs.FS, version clparams.StateVersion, name string, config *clparams.BeaconChainConfig) (*state.CachingBeaconState, error) {
	sszSnappy, err := fs.ReadFile(root, name)
	if err != nil {
		return nil, err
	}
	// Ensure all fork epochs up to and including the test version are activated at epoch 0
	// so that GetCurrentStateVersion returns the correct version for spec tests.
	if version >= clparams.AltairVersion {
		config.AltairForkEpoch = 0
	}
	if version >= clparams.BellatrixVersion {
		config.BellatrixForkEpoch = 0
	}
	if version >= clparams.CapellaVersion {
		config.CapellaForkEpoch = 0
	}
	if version >= clparams.DenebVersion {
		config.DenebForkEpoch = 0
	}
	if version >= clparams.ElectraVersion {
		config.ElectraForkEpoch = 0
	}
	if version >= clparams.FuluVersion {
		config.FuluForkEpoch = 0
	}
	if version >= clparams.GloasVersion {
		config.GloasForkEpoch = 0
	}
	if version.IsHezeLineage() {
		config.HezeForkEpoch = 0
	}
	if version >= clparams.IzarVersion {
		config.IzarForkEpoch = 0
	}
	if configBytes, err := fs.ReadFile(root, "config.yaml"); err == nil {
		if err := yaml.Unmarshal(configBytes, config); err != nil {
			return nil, fmt.Errorf("couldn't parse config: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("couldn't read config: %w", err)
	}
	testState := state.New(config)
	if err := utils.DecodeSSZSnappy(testState, sszSnappy, int(version)); err != nil {
		return nil, err
	}
	return testState, nil
}

func ReadBlock(root fs.FS, version clparams.StateVersion, index int) (*cltypes.SignedBeaconBlock, error) {
	var blockBytes []byte
	var err error
	blockBytes, err = fs.ReadFile(root, fmt.Sprintf("blocks_%d.ssz_snappy", index))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	blk := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, version)
	if err := utils.DecodeSSZSnappy(blk, blockBytes, int(version)); err != nil {
		return nil, err
	}

	return blk, nil
}

func ReadAnchorBlock(root fs.FS, version clparams.StateVersion, name string) (*cltypes.BeaconBlock, error) {
	var blockBytes []byte
	var err error
	blockBytes, err = fs.ReadFile(root, name)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	blk := cltypes.NewBeaconBlock(&clparams.MainnetBeaconConfig, version)
	if err := utils.DecodeSSZSnappy(blk, blockBytes, int(version)); err != nil {
		return nil, err
	}

	return blk, nil
}

func ReadBlockSlot(root fs.FS, index int) (uint64, error) {
	var blockBytes []byte
	var err error
	blockBytes, err = fs.ReadFile(root, fmt.Sprintf("blocks_%d.ssz_snappy", index))
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	blockBytes, err = utils.DecompressSnappy(blockBytes, false)
	if err != nil {
		return 0, err
	}
	messageOffset := ssz.DecodeOffset(blockBytes)
	return ssz.UnmarshalUint64SSZ(blockBytes[messageOffset : messageOffset+8]), nil
}

func ReadBlocks(root fs.FS, version clparams.StateVersion) ([]*cltypes.SignedBeaconBlock, error) {
	i := 0
	blocks := []*cltypes.SignedBeaconBlock{}
	var err error
	for {
		var blockBytes []byte
		blockBytes, err = fs.ReadFile(root, fmt.Sprintf("blocks_%d.ssz_snappy", i))
		if err != nil {
			break
		}
		blk := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, version)
		if err := utils.DecodeSSZSnappy(blk, blockBytes, int(version)); err != nil {
			return nil, err
		}
		blocks = append(blocks, blk)
		i++
	}
	if os.IsNotExist(err) {
		err = nil
	}
	return blocks, err
}
