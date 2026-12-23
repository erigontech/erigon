package services

import (
	"context"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/libp2p/go-libp2p/core/peer"
)

type attesterSlashingService struct {
	forkchoiceStore *forkchoice.ForkChoiceStore
	beaconCfg       *clparams.BeaconChainConfig
}

func NewAttesterSlashingService(
	forkchoiceStore *forkchoice.ForkChoiceStore,
	beaconCfg *clparams.BeaconChainConfig,
) AttesterSlashingService {
	return &attesterSlashingService{
		forkchoiceStore: forkchoiceStore,
		beaconCfg:       beaconCfg,
	}
}

func (s *attesterSlashingService) Names() []string {
	return []string{gossip.TopicNameAttesterSlashing}
}

func (s *attesterSlashingService) IsMyGossipMessage(name string) bool {
	return name == gossip.TopicNameAttesterSlashing
}

func (s *attesterSlashingService) DecodeGossipMessage(_ peer.ID, data []byte, version clparams.StateVersion) (*cltypes.AttesterSlashing, error) {
	obj := &cltypes.AttesterSlashing{}
	if err := decodeGossipSSZ(obj, data, version); err != nil {
		return nil, err
	}
	return obj, nil
}

func (s *attesterSlashingService) ProcessMessage(ctx context.Context, subnet *uint64, msg *cltypes.AttesterSlashing) error {
	if s.beaconCfg.GetCurrentStateVersion(s.forkchoiceStore.SlotWithClockDisparity() / s.beaconCfg.SlotsPerEpoch).AttesterSlashingsDisabled() {
		return fmt.Errorf("%w: attester slashings are disabled", ErrIgnore)
	}
	err := s.forkchoiceStore.OnAttesterSlashing(msg, false, false)
	if errors.Is(err, forkchoice.ErrAttesterSlashingEmptyIntersection) {
		return ErrIgnore
	}
	return err
}
