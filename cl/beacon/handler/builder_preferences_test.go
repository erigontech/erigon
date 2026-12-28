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

package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/builder/mock_services"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

type boundedChunkReader struct {
	data  []byte
	limit int
	off   int
}

func (r *boundedChunkReader) Read(p []byte) (int, error) {
	if r.off >= r.limit {
		return 0, errors.New("read beyond builder preference limit")
	}
	if r.off >= len(r.data) {
		return 0, io.EOF
	}
	p[0] = r.data[r.off]
	r.off++
	return 1, nil
}

func testBuilderPreferencesEntries() cltypes.BuilderPreferencesEntries {
	entries := make(cltypes.BuilderPreferencesEntries, 2)
	for i := range entries {
		entries[i] = &cltypes.BuilderPreferencesEntry{
			ProposerPubkey: common.Bytes48{byte(i + 1)},
			URL:            "https://builder.example",
			Auth: &cltypes.SignedBuilderRequestAuth{Message: &cltypes.BuilderRequestAuth{
				Data: []byte("https://builder.example"), Slot: 10,
			}},
			MaxExecutionPayment: uint64(i + 1),
		}
	}
	return entries
}

func TestPostValidatorBuilderPreferencesReportsPartialFailuresAfterSubmittingAll(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := mock_services.NewMockBuilderClient(ctrl)
	entries := testBuilderPreferencesEntries()
	client.EXPECT().SubmitBuilderPreferences(gomock.Any(), entries[0].URL, entries[0].ProposerPubkey, gomock.Any()).Return(errors.New("first failed"))
	client.EXPECT().SubmitBuilderPreferences(gomock.Any(), entries[1].URL, entries[1].ProposerPubkey, gomock.Any()).Return(nil)
	handler := &ApiHandler{builderClient: client}
	body, err := entries.MarshalJSON()
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/builder_preferences", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1ValidatorBuilderPreferences(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	require.Contains(t, recorder.Body.String(), `"index":0`)
}

func TestPostValidatorBuilderPreferencesAcceptsSSZ(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := mock_services.NewMockBuilderClient(ctrl)
	entries := testBuilderPreferencesEntries()[:1]
	client.EXPECT().SubmitBuilderPreferences(gomock.Any(), entries[0].URL, entries[0].ProposerPubkey, gomock.Any()).Return(nil)
	handler := &ApiHandler{builderClient: client}
	body, err := entries.EncodeSSZ(nil)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/builder_preferences", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1ValidatorBuilderPreferences(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostValidatorBuilderPreferencesAcceptsMaximumJSONList(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := mock_services.NewMockBuilderClient(ctrl)
	url := "https://builder.example/" + strings.Repeat("a", 2000)
	entry := &cltypes.BuilderPreferencesEntry{
		ProposerPubkey: common.Bytes48{1},
		URL:            url,
		Auth: &cltypes.SignedBuilderRequestAuth{Message: &cltypes.BuilderRequestAuth{
			Data: make([]byte, cltypes.MaxBuilderAuthDataSize), Slot: 10,
		}},
	}
	encoded, err := entry.MarshalJSON()
	require.NoError(t, err)
	body := make([]io.Reader, 0, 2*cltypes.MaxBuilderPreferencesEntries+1)
	body = append(body, strings.NewReader("["))
	for i := range cltypes.MaxBuilderPreferencesEntries {
		if i != 0 {
			body = append(body, strings.NewReader(","))
		}
		body = append(body, bytes.NewReader(encoded))
	}
	body = append(body, strings.NewReader("]"))
	bodySize := (len(encoded)+1)*cltypes.MaxBuilderPreferencesEntries + 1
	require.Greater(t, bodySize, defaultRequestBodyLimit)
	client.EXPECT().SubmitBuilderPreferences(gomock.Any(), url, entry.ProposerPubkey, gomock.Any()).Return(nil).Times(cltypes.MaxBuilderPreferencesEntries)
	handler := &ApiHandler{
		builderClient: client,
		routerCfg:     &beacon_router_configuration.RouterConfiguration{Validator: true},
	}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/builder_preferences", io.MultiReader(body...))
	request.ContentLength = int64(bodySize)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestPostValidatorBuilderPreferencesRejectsExcessEntriesBeforeReadingTheirBodies(t *testing.T) {
	prefix := "[" + strings.Repeat("{},", cltypes.MaxBuilderPreferencesEntries) + "{"
	reader := &boundedChunkReader{data: []byte(prefix + "}]"), limit: len(prefix)}
	handler := &ApiHandler{builderClient: mock_services.NewMockBuilderClient(gomock.NewController(t))}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/builder_preferences", reader)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1ValidatorBuilderPreferences(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	require.Contains(t, recorder.Body.String(), "entry count 4097 exceeds 4096")
}

func TestPostValidatorBuilderPreferencesReportsMalformedJSONEntryAndContinues(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := mock_services.NewMockBuilderClient(ctrl)
	valid := testBuilderPreferencesEntries()[1]
	validJSON, err := valid.MarshalJSON()
	require.NoError(t, err)
	client.EXPECT().SubmitBuilderPreferences(gomock.Any(), valid.URL, valid.ProposerPubkey, gomock.Any()).Return(nil)
	handler := &ApiHandler{builderClient: client}
	body := append([]byte(`[{"url":7},`), validJSON...)
	body = append(body, ']')
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/builder_preferences", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1ValidatorBuilderPreferences(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	require.Contains(t, recorder.Body.String(), `"index":0`)
}

func TestPostValidatorBuilderPreferencesRejectsStructurallyInvalidJSON(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler := &ApiHandler{builderClient: mock_services.NewMockBuilderClient(ctrl)}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/builder_preferences", strings.NewReader(`[{"url":7}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1ValidatorBuilderPreferences(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	require.NotContains(t, recorder.Body.String(), `"failures"`)
}

func TestPostValidatorBuilderPreferencesBoundsSlowEntriesAndContinues(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := mock_services.NewMockBuilderClient(ctrl)
	entries := make(cltypes.BuilderPreferencesEntries, 40)
	for i := range entries {
		entries[i] = testBuilderPreferencesEntries()[0].Clone().(*cltypes.BuilderPreferencesEntry)
		entries[i].ProposerPubkey[0] = byte(i + 1)
	}
	// Slow entries block until the pool has that many in flight, so a serial handler
	// hits its request timeout instead of reporting "slow failure".
	concurrent := int32(min(builderPreferencesWorkers, len(entries)-1))
	var inFlight atomic.Int32
	allInFlight := make(chan struct{})
	client.EXPECT().SubmitBuilderPreferences(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ string, proposer common.Bytes48, _ *cltypes.BuilderPreferencesRequest) error {
			if proposer == entries[len(entries)-1].ProposerPubkey {
				return nil
			}
			if inFlight.Add(1) == concurrent {
				close(allInFlight)
			}
			select {
			case <-allInFlight:
				return errors.New("slow failure")
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	).Times(len(entries))
	handler := &ApiHandler{builderClient: client}
	body, err := entries.MarshalJSON()
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/builder_preferences", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1ValidatorBuilderPreferences(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	var response poolingError
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Len(t, response.Failures, len(entries)-1)
	for i, failure := range response.Failures {
		require.Equal(t, i, failure.Index)
		require.Equal(t, "slow failure", failure.Message)
	}
}

func TestPostBuilderRegisterValidatorRejectsNullElement(t *testing.T) {
	handler := &ApiHandler{builderClient: mock_services.NewMockBuilderClient(gomock.NewController(t)), logger: log.Root()}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/register_validator", strings.NewReader("[null]"))

	var err error
	require.NotPanics(t, func() { _, err = handler.PostEthV1BuilderRegisterValidator(httptest.NewRecorder(), request) })

	var endpointErr *beaconhttp.EndpointError
	require.ErrorAs(t, err, &endpointErr)
	require.Equal(t, http.StatusBadRequest, endpointErr.Code)
	require.ErrorContains(t, err, "element at index 0 is null")
}

func TestPostValidatorBuilderPreferencesRejectsNullEntry(t *testing.T) {
	handler := &ApiHandler{builderClient: mock_services.NewMockBuilderClient(gomock.NewController(t))}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/builder_preferences", strings.NewReader("[null]"))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Eth-Consensus-Version", "gloas")
	recorder := httptest.NewRecorder()

	handler.PostEthV1ValidatorBuilderPreferences(recorder, request)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	require.Contains(t, recorder.Body.String(), "element at index 0 is null")
	require.NotContains(t, recorder.Body.String(), `"failures"`)
}
