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

package telemetry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/common"
)

func TestCLBlockImportOfAGossipAttempt(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)

	a := cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, "\xab")
	ctx := a.Linked(context.Background())
	block := testBlock().Block
	cl.BlockImported(ctx, block, common.Hash{9}, "success", "none")
	a.End(Accepted)

	records := exporter.take(t, e)
	require.Len(t, records, 3)
	receipt := normalize(t, e, records[0].data["receipt"]).(string)
	attempt := normalize(t, e, records[2].data["attempt"]).(string)
	stage := records[1]
	require.Equal(t, "eth.cl.object_stage", stage.event)
	require.Empty(t, stage.errorType)
	stageID := normalize(t, e, stage.data["stage_id"]).(string)
	require.NotContains(t, []string{receipt, attempt}, stageID)
	requireData(t, e, `{
		"stage_id": "`+stageID+`",
		"object_kind": "beacon_block",
		"object": {"kind": "beacon_block", "slot": 83, "proposer_index": 4, "beacon_block_root": "0x0900000000000000000000000000000000000000000000000000000000000000"},
		"message": {"topic": "`+blockTopic+`", "gossip_id": "0xab"},
		"related_receipt": "`+receipt+`",
		"related_attempt": "`+attempt+`",
		"stage": "import",
		"observed": "<point>",
		"outcome": "success",
		"reason": "none"
	}`, stage)
}

func TestCLBlockImportBeforeGloasIsNotRecorded(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion).Block
	cl.BlockImported(context.Background(), block, common.Hash{9}, "success", "none")
	require.Empty(t, exporter.take(t, e))
}

func TestCLEnvelopeStageOwners(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)
	envelope := testEnvelope().Message

	cl.EnvelopeStage(context.Background(), StageDataAvailability, envelope, "error", "other")
	records := exporter.take(t, e)
	require.Len(t, records, 1)
	require.Equal(t, "other", records[0].errorType)
	notExposed := map[string]any{"missing": "not_exposed"}
	for _, field := range []string{"message", "related_receipt", "related_attempt"} {
		require.Equal(t, notExposed, records[0].data[field], field)
	}
	require.Equal(t, "data_availability", records[0].data["stage"])
	require.Equal(t, map[string]any{
		"kind":                 KindEnvelope,
		"slot":                 int64(83),
		"beacon_block_root":    "0x0200000000000000000000000000000000000000000000000000000000000000",
		"builder_index":        "18446744073709551615",
		"execution_block_hash": "0x0300000000000000000000000000000000000000000000000000000000000000",
		"signed_envelope_root": notExposed,
	}, records[0].data["object"])

	cl.EnvelopeStage(Local(context.Background()), StageImport, envelope, "success", "none")
	records = exporter.take(t, e)
	require.Len(t, records, 1)
	notApplicable := map[string]any{"missing": "not_applicable"}
	require.Equal(t, notApplicable, records[0].data["related_receipt"])
	require.Equal(t, notApplicable, records[0].data["related_attempt"])
	require.Equal(t, notExposed, records[0].data["message"])

	// The import of an envelope that waited for its block runs in the block's work.
	a := cl.Receive(gossip.TopicNameBeaconBlock, blockTopic, "\x01")
	cl.EnvelopeStage(a.Linked(context.Background()), StageImport, envelope, "success", "none")
	a.End(Accepted)
	records = exporter.take(t, e)
	require.Len(t, records, 3)
	require.Equal(t, "eth.cl.object_stage", records[1].event)
	require.Equal(t, notExposed, records[1].data["related_attempt"])
	require.Equal(t, notExposed, records[1].data["message"])

	// A background import keeps the owner of the gossip attempt that handed it off.
	a = cl.Receive(gossip.TopicNameExecutionPayload, envelopeTopic, "\x02")
	background := CarryOwner(context.Background(), a.Linked(context.Background()))
	a.End(Accepted)
	cl.EnvelopeStage(background, StageImport, envelope, "success", "none")
	records = exporter.take(t, e)
	require.Len(t, records, 3)
	attempt := normalize(t, e, records[1].data["attempt"])
	require.Equal(t, attempt, normalize(t, e, records[2].data["related_attempt"]))
	require.Equal(t, map[string]any{"topic": envelopeTopic, "gossip_id": "0x02"}, records[2].data["message"])
}

func TestCLExecutionResults(t *testing.T) {
	cl, e, exporter := newTestCL(t, 12*time.Second)
	exporter.take(t, e)
	envelope := testEnvelope().Message

	for _, tc := range []struct {
		name     string
		answer   string
		fallback string
		err      error
		outcome  string
		reason   string
	}{
		{name: "valid", answer: "VALID", fallback: "VALID", outcome: "valid", reason: "none"},
		{name: "accepted", answer: "ACCEPTED", fallback: "SYNCING", outcome: "accepted", reason: "none"},
		{name: "syncing", answer: "SYNCING", fallback: "SYNCING", outcome: "syncing", reason: "none"},
		{name: "invalid", answer: "INVALID", fallback: "INVALID", err: errors.New("bad block"), outcome: "invalid", reason: "invalid_object"},
		{name: "invalid block hash", answer: "INVALID_BLOCK_HASH", fallback: "INVALID", err: errors.New("bad hash"), outcome: "invalid", reason: "invalid_block_hash"},
		{name: "unknown status", answer: "MAYBE", err: errors.New("unknown"), outcome: "error", reason: "other"},
		{name: "no answer, the direct client", fallback: "SYNCING", outcome: "syncing", reason: "none"},
		{name: "invalid from the direct client", fallback: "INVALID", err: errors.New("bad transaction"), outcome: "invalid", reason: "invalid_object"},
		{name: "transport error", err: errors.New("connection refused"), outcome: "error", reason: "rpc_error"},
		{name: "timeout", err: context.DeadlineExceeded, outcome: "error", reason: "timeout"},
		{name: "cancelled", err: context.Canceled, outcome: "cancelled", reason: "cancelled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := cl.WithEngineCall(context.Background())
			EngineCalled(ctx)
			if tc.answer != "" {
				EngineAnswered(ctx, tc.answer)
			}
			cl.Executed(ctx, envelope, tc.fallback, tc.err)
			records := exporter.take(t, e)
			require.Len(t, records, 1)
			require.Equal(t, "execution", records[0].data["stage"])
			require.Equal(t, tc.outcome, records[0].data["outcome"])
			require.Equal(t, tc.reason, records[0].data["reason"])
			if tc.outcome == "invalid" || tc.outcome == "error" {
				require.Equal(t, tc.reason, records[0].errorType)
			} else {
				require.Empty(t, records[0].errorType)
			}
		})
	}

	// An admission wait that ends before the call, or a cached verdict, is no result.
	ctx := cl.WithEngineCall(context.Background())
	cl.Executed(ctx, envelope, "VALID", nil)
	cl.Executed(ctx, envelope, "", context.Canceled)
	require.Empty(t, exporter.take(t, e))
}

func TestCLStagesOfANilCL(t *testing.T) {
	var cl *CL
	ctx := cl.WithEngineCall(context.Background())
	EngineCalled(ctx)
	EngineAnswered(ctx, "VALID")
	cl.Executed(ctx, testEnvelope().Message, "VALID", nil)
	cl.EnvelopeStage(ctx, StageImport, testEnvelope().Message, "success", "none")
	cl.BlockImported(ctx, testBlock().Block, common.Hash{}, "success", "none")
	var a *Attempt
	require.Equal(t, ctx, a.Linked(ctx))
}
