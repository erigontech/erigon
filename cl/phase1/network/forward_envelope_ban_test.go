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

package network

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type envelopeBanSentinel struct {
	sentinelproto.SentinelClient
	mu         sync.Mutex
	responses  [][]byte
	calls      int
	dataBans   []string
	blockBans  []string
	banStarted chan struct{}
	banGate    chan struct{}
	startOnce  sync.Once
}

func (s *envelopeBanSentinel) SendRequest(context.Context, *sentinelproto.RequestData, ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	response := s.responses[min(s.calls, len(s.responses)-1)]
	s.calls++
	return &sentinelproto.ResponseData{Data: response, Peer: &sentinelproto.Peer{Pid: "envelope-peer"}}, nil
}

func (*envelopeBanSentinel) PeersInfo(context.Context, *sentinelproto.PeersInfoRequest, ...grpc.CallOption) (*sentinelproto.PeersInfoResponse, error) {
	return &sentinelproto.PeersInfoResponse{}, nil
}

func (*envelopeBanSentinel) RewardPeer(context.Context, *sentinelproto.Peer, ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *envelopeBanSentinel) BanPeer(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blockBans = append(s.blockBans, peer.Pid)
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *envelopeBanSentinel) BanPeerForInvalidData(ctx context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.banStarted != nil {
		s.startOnce.Do(func() { close(s.banStarted) })
	}
	if s.banGate != nil {
		<-s.banGate
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dataBans = append(s.dataBans, peer.Pid)
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *envelopeBanSentinel) bans() (data, block []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.dataBans...), append([]string(nil), s.blockBans...)
}

type envelopeBanFixture struct {
	cfg      *clparams.BeaconChainConfig
	client   *rpc.BeaconRpcP2P
	sentinel *envelopeBanSentinel
	first    *cltypes.SignedBeaconBlock
	second   *cltypes.SignedBeaconBlock
	envelope *cltypes.SignedExecutionPayloadEnvelope
	root     common.Hash

	processed bool
}

// newEnvelopeBanFixture serves the valid envelope, preceded by a bid-mismatching duplicate when mixed.
func newEnvelopeBanFixture(t *testing.T, mixed bool) *envelopeBanFixture {
	t.Helper()
	previousRetryInterval := requestEnvelopeRetryInterval
	requestEnvelopeRetryInterval = time.Millisecond
	t.Cleanup(func() { requestEnvelopeRetryInterval = previousRetryInterval })

	cfg := gloasFromGenesisConfig()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, cfg)
	digest, err := clock.ComputeForkDigest(0)
	require.NoError(t, err)
	first, good, root := makeFullGloasTipAndEnvelope(t, cfg, 10)
	second := makeGloasBlock(11, hash(2), good.Message.Payload.BlockHash)
	linkBeaconBlocks(t, first, second)

	var goodWire bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&goodWire, good, digest[:]...))
	responses := [][]byte{goodWire.Bytes()}
	if mixed {
		goodBytes, err := good.EncodeSSZ(nil)
		require.NoError(t, err)
		bad := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
		require.NoError(t, bad.DecodeSSZ(goodBytes, int(clparams.GloasVersion)))
		bad.Message.Payload.BlockHash = hash(0xff)
		var badWire bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&badWire, bad, digest[:]...))
		responses = [][]byte{badWire.Bytes(), goodWire.Bytes()}
	}
	sentinel := &envelopeBanSentinel{responses: responses}
	return &envelopeBanFixture{
		cfg:      cfg,
		client:   rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock),
		sentinel: sentinel,
		first:    first,
		second:   second,
		envelope: good,
		root:     root,
	}
}

func (f *envelopeBanFixture) newBatchDownloader(t *testing.T, blockPeer string, processErr error) *ForwardBeaconDownloader {
	t.Helper()
	downloader := NewForwardBeaconDownloader(t.Context(), f.client, f.cfg)
	downloader.SetHighestProcessedSlot(9)
	downloader.SetCurrentSlotSampler(func() uint64 { return 12 })
	downloader.requestBlocksByRange = func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
		return []*cltypes.SignedBeaconBlock{f.first, f.second}, blockPeer, nil
	}
	downloader.SetProcessFunction(func(highest uint64, blocks []*cltypes.SignedBeaconBlock, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
		if len(blocks) == 0 {
			return highest, nil
		}
		f.processed = true
		require.Contains(t, envelopes, f.root)
		return highest, processErr
	})
	return downloader
}

func (f *envelopeBanFixture) badSignatureProcessError() error {
	return fmt.Errorf("%w: %w", ErrUnattributableProcess, &InvalidEnvelopeError{Root: f.root, Err: fmt.Errorf("%w: wrong key", eth2.ErrInvalidEnvelopeSignature)})
}

func mockBeaconAPIEnvelope(t *testing.T, envelopeBytes []byte) {
	t.Helper()
	previousClient := beaconAPIClient
	beaconAPIClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		header := http.Header{"Eth-Consensus-Version": []string{"gloas"}}
		return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(bytes.NewReader(envelopeBytes)), Request: r}, nil
	})}
	t.Cleanup(func() { beaconAPIClient = previousClient })
}

func TestForwardBeaconDownloaderBansPeerServingBadEnvelopeSignature(t *testing.T) {
	fastForwardRequests(t)
	for _, tc := range []struct {
		name         string
		mixed        bool
		http         bool
		processErr   func(*envelopeBanFixture) error
		wantDataBans []string
	}{
		{name: "bad signature", processErr: (*envelopeBanFixture).badSignatureProcessError, wantDataBans: []string{"envelope-peer"}},
		{name: "http envelope", http: true, processErr: (*envelopeBanFixture).badSignatureProcessError},
		{name: "replay failure", processErr: func(*envelopeBanFixture) error {
			return fmt.Errorf("%w: %w", ErrUnattributableProcess, forkchoice.ErrExecutionPayloadEnvelopeStateReplayFailed)
		}},
		{name: "state unavailable", processErr: func(*envelopeBanFixture) error {
			return fmt.Errorf("%w: %w", ErrUnattributableProcess, forkchoice.ErrExecutionPayloadEnvelopeStateUnavailable)
		}},
		{name: "rejected duplicate then bad signature", mixed: true, processErr: (*envelopeBanFixture).badSignatureProcessError, wantDataBans: []string{"envelope-peer"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEnvelopeBanFixture(t, tc.mixed)
			blockPeer := "block-peer"
			if tc.http {
				blockPeer = "http-fallback"
				envelopeBytes, err := f.envelope.EncodeSSZ(nil)
				require.NoError(t, err)
				mockBeaconAPIEnvelope(t, envelopeBytes)
			}
			downloader := f.newBatchDownloader(t, blockPeer, tc.processErr(f))
			if tc.http {
				downloader.SetHTTPFallbackURL("http://beacon.invalid")
			}

			downloader.RequestMore(t.Context())

			require.True(t, f.processed)
			dataBans, blockBans := f.sentinel.bans()
			require.Equal(t, tc.wantDataBans, dataBans)
			require.Empty(t, blockBans)
		})
	}
}

func TestImportHeldGloasTipHandlesImportResult(t *testing.T) {
	signatureErr := fmt.Errorf("%w: wrong key", eth2.ErrInvalidEnvelopeSignature)
	for _, tc := range []struct {
		name         string
		mixed        bool
		http         bool
		imported     bool
		importErr    error
		wantDataBans []string
	}{
		{name: "imported", imported: true},
		{name: "bad signature", importErr: signatureErr, wantDataBans: []string{"envelope-peer"}},
		{name: "replay failure", importErr: forkchoice.ErrExecutionPayloadEnvelopeStateReplayFailed},
		{name: "not imported without error"},
		{name: "http envelope", http: true, importErr: signatureErr},
		{name: "rejected duplicate then bad signature", mixed: true, importErr: signatureErr, wantDataBans: []string{"envelope-peer"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEnvelopeBanFixture(t, tc.mixed)
			tipPeer := "tip-peer"
			if tc.http {
				tipPeer = "http-fallback"
				envelopeBytes, err := f.envelope.EncodeSSZ(nil)
				require.NoError(t, err)
				mockBeaconAPIEnvelope(t, envelopeBytes)
			}
			downloader := newHeldTipDownloader(t, f.cfg, f.client, f.first, tipPeer)
			if tc.http {
				downloader.SetHTTPFallbackURL("http://beacon.invalid")
			}
			downloader.SetCurrentSlotSampler(func() uint64 { return 11 })
			downloader.SetProcessFunction(func(uint64, []*cltypes.SignedBeaconBlock, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
				return 10, nil
			})

			got := downloader.ImportHeldGloasTip(t.Context(), time.Second, func(_ *cltypes.SignedBeaconBlock, _ common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope, _ time.Time) (bool, error) {
				require.NotNil(t, envelope)
				return tc.imported, tc.importErr
			})

			require.Equal(t, tc.imported, got)
			dataBans, blockBans := f.sentinel.bans()
			require.Equal(t, tc.wantDataBans, dataBans)
			require.Empty(t, blockBans)
			if tc.imported {
				require.Equal(t, uint64(10), downloader.GetHighestProcessedSlot())
				require.Nil(t, downloader.gloasLookahead)
				require.Zero(t, downloader.gloasNextUnscanned)
			} else {
				require.Equal(t, uint64(9), downloader.GetHighestProcessedSlot())
				require.Same(t, f.first, downloader.gloasLookahead)
				require.Equal(t, uint64(12), downloader.gloasTipRetrySlot)
			}
		})
	}
}

func TestForwardBeaconDownloaderBansEnvelopePeerWhenDeadlineExpiresDuringImport(t *testing.T) {
	const requestBudget = 10 * time.Second
	for _, tc := range []struct {
		name         string
		badSignature bool
		wantDataBans []string
	}{
		{name: "bad signature", badSignature: true, wantDataBans: []string{"envelope-peer"}},
		{name: "timeout only"},
	} {
		t.Run("batch/"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newEnvelopeBanFixture(t, false)
				downloader := f.newBatchDownloader(t, "block-peer", nil)
				ctx, cancel := context.WithTimeout(t.Context(), requestBudget)
				defer cancel()
				processed := false
				downloader.SetProcessFunction(func(highest uint64, _ []*cltypes.SignedBeaconBlock, envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
					require.Contains(t, envelopes, f.root)
					processed = true
					<-ctx.Done()
					if tc.badSignature {
						return highest, f.badSignatureProcessError()
					}
					return highest, ctx.Err()
				})

				downloader.RequestMore(ctx)

				require.True(t, processed)
				dataBans, blockBans := f.sentinel.bans()
				require.Equal(t, tc.wantDataBans, dataBans)
				require.Empty(t, blockBans)
			})
		})
		t.Run("held tip/"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newEnvelopeBanFixture(t, false)
				downloader := newHeldTipDownloader(t, f.cfg, f.client, f.first, "tip-peer")
				downloader.SetCurrentSlotSampler(func() uint64 { return 11 })
				downloader.SetProcessFunction(func(uint64, []*cltypes.SignedBeaconBlock, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
					return 10, nil
				})
				ctx, cancel := context.WithTimeout(t.Context(), requestBudget)
				defer cancel()
				processed := false

				require.False(t, downloader.ImportHeldGloasTip(ctx, time.Second, func(_ *cltypes.SignedBeaconBlock, _ common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope, _ time.Time) (bool, error) {
					require.NotNil(t, envelope)
					processed = true
					<-ctx.Done()
					if tc.badSignature {
						return false, fmt.Errorf("%w: wrong key", eth2.ErrInvalidEnvelopeSignature)
					}
					return false, ctx.Err()
				}))

				require.True(t, processed)
				dataBans, blockBans := f.sentinel.bans()
				require.Equal(t, tc.wantDataBans, dataBans)
				require.Empty(t, blockBans)
			})
		})
	}
}

func TestForwardBeaconDownloaderBansEnvelopePeerOutsideLock(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, f *envelopeBanFixture, done chan<- struct{}) (highest func() uint64, check func())
	}{
		{name: "batch", run: func(t *testing.T, f *envelopeBanFixture, done chan<- struct{}) (func() uint64, func()) {
			downloader := f.newBatchDownloader(t, "block-peer", f.badSignatureProcessError())
			go func() {
				defer close(done)
				downloader.RequestMore(t.Context())
			}()
			return downloader.GetHighestProcessedSlot, func() {}
		}},
		{name: "held tip", run: func(t *testing.T, f *envelopeBanFixture, done chan<- struct{}) (func() uint64, func()) {
			downloader := newHeldTipDownloader(t, f.cfg, f.client, f.first, "tip-peer")
			downloader.SetCurrentSlotSampler(func() uint64 { return 11 })
			downloader.SetProcessFunction(func(uint64, []*cltypes.SignedBeaconBlock, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope) (uint64, error) {
				return 10, nil
			})
			go func() {
				defer close(done)
				downloader.ImportHeldGloasTip(t.Context(), time.Second, func(*cltypes.SignedBeaconBlock, common.Hash, *cltypes.SignedExecutionPayloadEnvelope, time.Time) (bool, error) {
					return false, fmt.Errorf("%w: wrong key", eth2.ErrInvalidEnvelopeSignature)
				})
			}()
			return downloader.GetHighestProcessedSlot, func() {
				downloader.mu.Lock()
				defer downloader.mu.Unlock()
				require.Same(t, f.first, downloader.gloasLookahead)
				require.Equal(t, uint64(12), downloader.gloasTipRetrySlot)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEnvelopeBanFixture(t, false)
			f.sentinel.banStarted = make(chan struct{})
			f.sentinel.banGate = make(chan struct{})
			done := make(chan struct{})
			highest, check := tc.run(t, f, done)

			select {
			case <-f.sentinel.banStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("the envelope peer was not banned")
			}
			read := make(chan uint64, 1)
			go func() { read <- highest() }()
			select {
			case <-read:
			case <-time.After(time.Second):
				t.Fatal("the ban holds the downloader lock")
			}
			close(f.sentinel.banGate)
			<-done

			dataBans, _ := f.sentinel.bans()
			require.Equal(t, []string{"envelope-peer"}, dataBans)
			check()
		})
	}
}
