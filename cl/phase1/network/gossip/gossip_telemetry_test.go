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

package gossip

import (
	"context"
	"errors"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

type outcomeExporter struct {
	mu       sync.Mutex
	outcomes []string
}

func (o *outcomeExporter) Export(_ context.Context, records []sdklog.Record) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i := range records {
		if records[i].EventName() != "eth.cl.object_processed" {
			continue
		}
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			if kv.Key == "eth.cl.outcome" {
				o.outcomes = append(o.outcomes, kv.Value.AsString())
			}
			return true
		})
	}
	return nil
}

func (*outcomeExporter) Shutdown(context.Context) error   { return nil }
func (*outcomeExporter) ForceFlush(context.Context) error { return nil }

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidatorRecordsTelemetry() {
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		s.T().Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		s.T().Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	s.T().Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	exporter := &outcomeExporter{}
	em, err := telemetry.New(context.Background(), telemetry.Config{Events: telemetry.FamilyCL, Exporter: exporter})
	s.Require().NoError(err)
	defer func() { _ = em.Shutdown(context.Background()) }()
	s.gm.SetTelemetry(telemetry.NewCL(em, telemetry.Chain{SlotDuration: 12 * time.Second}))

	process := func(_ context.Context, _ *uint64, msg any) error {
		switch msg {
		case "invalid":
			return errors.New("invalid block")
		case "panic":
			panic("bug")
		}
		return nil
	}
	decode := func(_ peer.ID, data []byte, _ clparams.StateVersion) (any, error) {
		if string(data) == "bad ssz" {
			return nil, errors.New("bad ssz")
		}
		return string(data), nil
	}
	validator := s.gm.newPubsubValidator(&mockService{decodeFunc: decode, processFunc: process})
	topics := []string{"/eth2/abcd1234/beacon_block/ssz_snappy", "/eth2/abcd1234/execution_payload/ssz_snappy"}
	for i, payload := range []string{"good", "invalid", "panic", "bad ssz"} {
		msg := createMockMessage(topics[i%2], utils.CompressSnappy([]byte(payload)))
		msg.ID = payload
		validator(context.Background(), peer.ID("peer"), msg)
	}
	// Not a block or an envelope.
	s.Equal(pubsub.ValidationAccept, validator(context.Background(), peer.ID("peer"),
		createMockMessage("/eth2/abcd1234/voluntary_exit/ssz_snappy", utils.CompressSnappy([]byte("good")))))

	s.Require().NoError(em.Flush(context.Background()))
	s.Equal([]string{"accepted", "rejected", "rejected", "decode_error"}, exporter.outcomes)
}

type attemptExporter struct {
	mu sync.Mutex
	// The attempt of each processed record and the related attempt of each stage record, by event name.
	attempts map[string][]string
}

func (a *attemptExporter) Export(_ context.Context, records []sdklog.Record) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := range records {
		event := records[i].EventName()
		records[i].WalkAttributes(func(kv attribute.KeyValue) bool {
			if kv.Key == "eth.cl.attempt" || kv.Key == "eth.cl.related_attempt" {
				a.attempts[event] = append(a.attempts[event], kv.Value.String())
			}
			return true
		})
	}
	return nil
}

func (*attemptExporter) Shutdown(context.Context) error   { return nil }
func (*attemptExporter) ForceFlush(context.Context) error { return nil }

func (s *newPubsubValidatorTestSuite) TestNewPubsubValidatorGivesTheAttemptToTheService() {
	for _, name := range []string{"PROTOCOL", "ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
		s.T().Setenv("OTEL_EXPORTER_OTLP_LOGS_"+name, "")
		s.T().Setenv("OTEL_EXPORTER_OTLP_"+name, "")
	}
	s.T().Setenv("OTEL_RESOURCE_ATTRIBUTES", "eth.node.id=node-1")
	exporter := &attemptExporter{attempts: map[string][]string{}}
	em, err := telemetry.New(context.Background(), telemetry.Config{Events: telemetry.FamilyCL, Exporter: exporter})
	s.Require().NoError(err)
	defer func() { _ = em.Shutdown(context.Background()) }()
	cl := telemetry.NewCL(em, telemetry.Chain{SlotDuration: 12 * time.Second})
	s.gm.SetTelemetry(cl)

	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	process := func(ctx context.Context, _ *uint64, _ any) error {
		cl.BlockImported(ctx, block.Block, common.Hash{1}, "success", "none")
		return nil
	}
	decode := func(_ peer.ID, data []byte, _ clparams.StateVersion) (any, error) { return string(data), nil }
	validator := s.gm.newPubsubValidator(&mockService{decodeFunc: decode, processFunc: process})
	msg := createMockMessage("/eth2/abcd1234/beacon_block/ssz_snappy", utils.CompressSnappy([]byte("good")))
	msg.ID = "id"
	s.Equal(pubsub.ValidationAccept, validator(context.Background(), peer.ID("peer"), msg))

	s.Require().NoError(em.Flush(context.Background()))
	s.Len(exporter.attempts["eth.cl.object_processed"], 1)
	s.Equal(exporter.attempts["eth.cl.object_processed"], exporter.attempts["eth.cl.object_stage"])
}
