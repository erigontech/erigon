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

package builder

import (
	"bufio"
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

type mockRoundTripper func(req *http.Request) (*http.Response, error)

func (m mockRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return m(req)
}

var (
	mockUrl, _       = url.Parse("https://anywhere.io")
	mockBeaconConfig = &clparams.BeaconChainConfig{
		SlotsPerEpoch:            32,
		MaxWithdrawalsPerPayload: clparams.MainnetBeaconConfig.MaxWithdrawalsPerPayload,
		SyncCommitteeSize:        clparams.MainnetBeaconConfig.SyncCommitteeSize,
		ElectraForkEpoch:         math.MaxUint64,
		FuluForkEpoch:            math.MaxUint64,
		GloasForkEpoch:           math.MaxUint64,
	}

	//go:embed test_data/mock_blinded_block.json
	mockBlindedBlockBytes []byte
	//go:embed test_data/mock_blinded_block_resp.json
	mockBlindedResponseBytes []byte
	//go:embed test_data/mock_header.json
	mockHeaderBytes []byte
)

func TestGetStatus(t *testing.T) {
	ctx := context.Background()
	expectPath := mockUrl.JoinPath("/eth/v1/builder/status").String()
	expectMethod := http.MethodGet
	t.Run("No content", func(t *testing.T) {
		mockHttpClient := &http.Client{
			Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
				require.Nil(t, req.Body)
				require.Equal(t, expectPath, req.URL.String())
				require.Equal(t, expectMethod, req.Method)
				return &http.Response{
					StatusCode: http.StatusNoContent,
					Body:       io.NopCloser(nil),
					Request:    req.Clone(context.Background()),
				}, nil
			}),
		}
		builderClient := &builderClient{
			httpClient:   mockHttpClient,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}
		builderClient.httpClient = mockHttpClient
		err := builderClient.GetStatus(ctx)
		require.NoError(t, err)
	})

	t.Run("200 OK", func(t *testing.T) {
		mockHttpClient := &http.Client{
			Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
				require.Nil(t, req.Body)
				require.Equal(t, expectPath, req.URL.String())
				require.Equal(t, expectMethod, req.Method)
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBuffer([]byte(""))),
					Request:    req.Clone(context.Background()),
				}, nil
			}),
		}
		builderClient := &builderClient{
			httpClient:   mockHttpClient,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}
		err := builderClient.GetStatus(ctx)
		require.NoError(t, err)
	})

	t.Run("400 error", func(t *testing.T) {
		mockHttpClient := &http.Client{
			Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
				require.Nil(t, req.Body)
				require.Equal(t, expectPath, req.URL.String())
				require.Equal(t, expectMethod, req.Method)
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(bytes.NewBuffer([]byte(""))),
					Request:    req.Clone(context.Background()),
				}, nil
			}),
		}
		builderClient := &builderClient{
			httpClient:   mockHttpClient,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}
		err := builderClient.GetStatus(ctx)
		require.Error(t, err)
	})
}

func TestRegisterValidator(t *testing.T) {
	ctx := context.Background()
	expectPath := mockUrl.JoinPath("/eth/v1/builder/validators").String()
	expectMethod := http.MethodPost

	t.Run("empty validators get error", func(t *testing.T) {
		builderClient := &builderClient{
			httpClient:   nil,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}
		err := builderClient.RegisterValidator(ctx, []*cltypes.ValidatorRegistration{})
		require.Error(t, err)
	})

	t.Run("valid validators", func(t *testing.T) {
		mockValidators := []*cltypes.ValidatorRegistration{
			{
				Message: cltypes.ValidatorRegistrationMessage{
					FeeRecipient: common.HexToAddress("0xAbcF8e0d4e9587369b2301D0790347320302cc09"),
					GasLimit:     "456",
					Timestamp:    "456",
					PubKey:       newBytes48FromString("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"),
				},
				Signature: newBytes96FromString("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"),
			},
			{
				Message: cltypes.ValidatorRegistrationMessage{
					FeeRecipient: common.HexToAddress("0x123"),
					GasLimit:     "123",
					Timestamp:    "123",
					PubKey:       newBytes48FromString("0x9876543210abcdef9876543210abcdef9876543210abcdef9876543210abcdef"),
				},
				Signature: newBytes96FromString("0x9876543210abcdef9876543210abcdef9876543210abcdef9876543210abcdef"),
			},
		}

		mockHttpClient := &http.Client{
			Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
				require.NotNil(t, req.Body)
				require.Equal(t, expectPath, req.URL.String())
				require.Equal(t, expectMethod, req.Method)
				// read request body
				bodyBytes, err := io.ReadAll(req.Body)
				require.NoError(t, err)
				mockValidatorsBytes, err := json.Marshal(mockValidators)
				require.NoError(t, err)
				require.Equal(t, mockValidatorsBytes, bodyBytes)
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBuffer([]byte(""))),
					Request:    req.Clone(context.Background()),
				}, nil
			}),
		}
		builderClient := &builderClient{
			httpClient:   mockHttpClient,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}
		err := builderClient.RegisterValidator(ctx, mockValidators)
		require.NoError(t, err)
	})
}

func TestGetHeader(t *testing.T) {
	ctx := context.Background()
	expectMethod := http.MethodGet
	mockSlot := int64(123)
	mockParentHash := common.HexToHash("0x1234567")
	mockPubKey := newBytes48FromString("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
	path := fmt.Sprintf("/eth/v1/builder/header/%d/%s/%s", mockSlot, mockParentHash.Hex(), mockPubKey.Hex())
	expectPath := mockUrl.JoinPath(path).String()
	t.Run("success", func(t *testing.T) {
		mockHttpClient := &http.Client{
			Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
				require.Nil(t, req.Body)
				require.Equal(t, expectPath, req.URL.String(), req.URL.String())
				require.Equal(t, expectMethod, req.Method)
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBuffer(mockHeaderBytes)),
					Request:    req.Clone(context.Background()),
				}, nil
			}),
		}
		builderClient := &builderClient{
			httpClient:   mockHttpClient,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}
		header, err := builderClient.GetHeader(ctx, mockSlot, mockParentHash, mockPubKey)
		header.Data.Message.ExecutionRequests = nil
		require.NoError(t, err)
		require.NotNil(t, header)
		// marshal and unmarshal to compare
		headerBytes, err := json.Marshal(header)
		require.NoError(t, err)
		require.JSONEq(t, string(mockHeaderBytes), string(headerBytes))
	})

	t.Run("400 error", func(t *testing.T) {
		mockHttpClient := &http.Client{
			Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
				require.Nil(t, req.Body)
				require.Equal(t, expectPath, req.URL.String(), req.URL.String())
				require.Equal(t, expectMethod, req.Method)
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(bytes.NewBuffer([]byte("bad request"))),
					Request:    req.Clone(context.Background()),
				}, nil
			}),
		}
		builderClient := &builderClient{
			httpClient:   mockHttpClient,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}
		header, err := builderClient.GetHeader(ctx, mockSlot, mockParentHash, mockPubKey)
		require.Error(t, err)
		require.Nil(t, header)
	})
}

func TestSubmitBlindedBlocks(t *testing.T) {
	ctx := context.Background()
	expectMethod := http.MethodPost
	expectPath := mockUrl.JoinPath("/eth/v1/builder/blinded_blocks").String()
	mockBlindedBlock := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	err := json.Unmarshal(mockBlindedBlockBytes, mockBlindedBlock)
	require.NoError(t, err)

	t.Run("post blinded block success", func(t *testing.T) {
		mockHttpClient := &http.Client{
			Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
				require.NotNil(t, req.Body)
				require.Equal(t, expectPath, req.URL.String(), req.URL.String())
				require.Equal(t, expectMethod, req.Method)
				// read request body
				bodyBytes, err := io.ReadAll(req.Body)
				require.NoError(t, err)
				require.JSONEq(t, string(mockBlindedBlockBytes), string(bodyBytes))
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewBuffer(mockBlindedResponseBytes)),
					Request:    req.Clone(context.Background()),
				}, nil
			}),
		}
		builderClient := &builderClient{
			httpClient:   mockHttpClient,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}
		block, bundle, _, err := builderClient.SubmitBlindedBlocks(ctx, mockBlindedBlock)
		require.NoError(t, err)
		result := struct {
			Version string `json:"version"`
			Data    struct {
				ExecutionPayload *cltypes.Eth1Block        `json:"execution_payload"`
				BlobsBundle      *engine_types.BlobsBundle `json:"blobs_bundle"`
			} `json:"data"`
		}{
			Version: "deneb",
			Data: struct {
				ExecutionPayload *cltypes.Eth1Block        `json:"execution_payload"`
				BlobsBundle      *engine_types.BlobsBundle `json:"blobs_bundle"`
			}{
				ExecutionPayload: block,
				BlobsBundle:      bundle,
			},
		}
		resultBytes, err := json.Marshal(result)
		require.NoError(t, err)
		require.JSONEq(t, string(mockBlindedResponseBytes), string(resultBytes))
	})

	t.Run("400 error", func(t *testing.T) {
		mockHttpClient := &http.Client{
			Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
				require.NotNil(t, req.Body)
				require.Equal(t, expectPath, req.URL.String(), req.URL.String())
				require.Equal(t, expectMethod, req.Method)
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(bytes.NewBuffer([]byte("bad request"))),
					Request:    req.Clone(context.Background()),
				}, nil
			}),
		}
		builderClient := &builderClient{
			httpClient:   mockHttpClient,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}
		block, bundle, _, err := builderClient.SubmitBlindedBlocks(ctx, mockBlindedBlock)
		require.Error(t, err)
		require.Nil(t, block)
		require.Nil(t, bundle)
	})
}

func TestSubmitBlindedBlocksPreDeneb(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.BellatrixVersion, clparams.CapellaVersion} {
		t.Run(version.String(), func(t *testing.T) {
			src := cltypes.NewEth1Block(version, mockBeaconConfig)
			src.BlockNumber = 42
			src.Extra = solid.NewExtraData()
			src.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{{1}})
			if version == clparams.CapellaVersion {
				src.Withdrawals = cltypes.NewExecutionPayloadWithdrawals(version, mockBeaconConfig)
				src.Withdrawals.Append(&cltypes.Withdrawal{Amount: 7})
			}
			want, err := src.HashSSZ()
			require.NoError(t, err)
			data, err := json.Marshal(src)
			require.NoError(t, err)
			reply, err := json.Marshal(BlindedBlockResponse{Version: version.String(), Data: data})
			require.NoError(t, err)

			for _, submitted := range []clparams.StateVersion{clparams.BellatrixVersion, clparams.CapellaVersion} {
				block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, submitted)
				client := relayClientForTest(http.StatusOK, io.NopCloser(bytes.NewReader(reply)))
				payload, bundle, requests, err := client.SubmitBlindedBlocks(t.Context(), block)
				require.NoError(t, err)
				require.NotNil(t, payload)
				require.Equal(t, version, payload.Version())
				got, err := payload.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, want, got)
				require.Nil(t, bundle)
				require.Nil(t, requests)
			}
		})
	}
}

func TestSubmitBlindedBlocksIgnoresBellatrixWithdrawals(t *testing.T) {
	block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.BellatrixVersion)
	for _, withdrawals := range []string{`null`, `[{"amount":"7"}]`} {
		t.Run(withdrawals, func(t *testing.T) {
			reply := `{"version":"bellatrix","data":{"base_fee_per_gas":"1","withdrawals":` + withdrawals + `}}`
			client := relayClientForTest(http.StatusOK, io.NopCloser(strings.NewReader(reply)))
			payload, _, _, err := client.SubmitBlindedBlocks(t.Context(), block)
			require.NoError(t, err)
			require.NotNil(t, payload.Withdrawals)
			require.Zero(t, payload.Withdrawals.Len())
		})
	}
}

func TestSubmitBlindedBlocksExecutionRequests(t *testing.T) {
	block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.ElectraVersion)
	submit := func(requests string) (*cltypes.ExecutionRequests, error) {
		reply := `{"version":"electra","data":{"execution_payload":{"base_fee_per_gas":"1"},"execution_requests":` + requests + `}}`
		client := relayClientForTest(http.StatusOK, io.NopCloser(strings.NewReader(reply)))
		_, _, got, err := client.SubmitBlindedBlocks(t.Context(), block)
		return got, err
	}

	requests, err := submit(`{"deposits":null,"withdrawals":null,"consolidations":null}`)
	require.NoError(t, err)
	require.Zero(t, requests.Deposits.Len())
	require.Zero(t, requests.Withdrawals.Len())
	require.Zero(t, requests.Consolidations.Len())

	_, err = submit(`{"deposits":[],"withdrawals":[]}`)
	require.ErrorContains(t, err, "electra execution requests: consolidations is missing")
}

func TestGetHeaderExecutionRequests(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	getHeader := func(requests string) (*ExecutionHeader, error) {
		reply := `{"version":"fulu","data":{"message":{"header":{"base_fee_per_gas":"1"},"execution_requests":` + requests + `}}}`
		client := relayClientForTest(http.StatusOK, io.NopCloser(strings.NewReader(reply)))
		client.beaconConfig = cfg
		return client.GetHeader(t.Context(), int64(cfg.FuluForkEpoch*cfg.SlotsPerEpoch), common.Hash{}, common.Bytes48{})
	}

	header, err := getHeader(`{"deposits":null,"withdrawals":null,"consolidations":null}`)
	require.NoError(t, err)
	requests := header.Data.Message.ExecutionRequests
	require.Zero(t, requests.Deposits.Len())
	require.Zero(t, requests.Withdrawals.Len())
	require.Zero(t, requests.Consolidations.Len())

	_, err = getHeader(`{"deposits":[],"withdrawals":[]}`)
	require.ErrorContains(t, err, "fulu execution requests: consolidations is missing")
}

func TestSubmitBlindedBlocksRejectsUnsupportedVersion(t *testing.T) {
	block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.BellatrixVersion)
	for _, version := range []string{"unknown", "altair", "gloas"} {
		reply := `{"version":"` + version + `","data":{}}`
		client := relayClientForTest(http.StatusOK, io.NopCloser(strings.NewReader(reply)))
		_, _, _, err := client.SubmitBlindedBlocks(t.Context(), block)
		require.ErrorContains(t, err, version)
	}
}

func TestRequestExecutionPayloadBid(t *testing.T) {
	auth := validBuilderRequestAuth()
	proposer := common.Bytes48{1}
	parentHash := common.Hash{2}
	parentRoot := common.Hash{3}
	client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		require.Equal(t, "/eth/v1/builder/execution_payload_bid/12/"+parentHash.Hex()+"/"+parentRoot.Hex()+"/"+proposer.Hex(), r.URL.Path)
		require.Equal(t, "gloas", r.Header.Get("Eth-Consensus-Version"))
		require.Equal(t, "750", r.Header.Get("X-Timeout-Ms"))
		date, err := strconv.ParseInt(r.Header.Get("Date-Milliseconds"), 10, 64)
		require.NoError(t, err)
		require.NotZero(t, date)
		var got cltypes.SignedBuilderRequestAuth
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		require.Equal(t, auth, &got)
		return builderTestResponse(r, http.StatusOK, `{"version":"gloas","data":{"message":{"blob_kzg_commitments":[]},"signature":"0x`+strings.Repeat("00", 96)+`"}}`, http.Header{"Eth-Consensus-Version": {"gloas"}}), nil
	}))
	bid, err := client.RequestExecutionPayloadBid(context.Background(), "https://builder.example", 12, parentHash, parentRoot, proposer, auth, 750*time.Millisecond)
	require.NoError(t, err)
	require.NotNil(t, bid)
}

func TestRequestExecutionPayloadBidNoContent(t *testing.T) {
	client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		return builderTestResponse(r, http.StatusNoContent, "", nil), nil
	}))

	bid, err := client.RequestExecutionPayloadBid(context.Background(), "https://builder.example", 1, common.Hash{}, common.Hash{}, common.Bytes48{}, validBuilderRequestAuth(), time.Second)
	require.NoError(t, err)
	require.Nil(t, bid)
}

func TestRequestExecutionPayloadBidEnforcesTimeout(t *testing.T) {
	client := publicBuilderTestClient(mockRoundTripper(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}))
	started := time.Now()
	bid, err := client.RequestExecutionPayloadBid(context.Background(), "https://builder.example", 1, common.Hash{}, common.Hash{}, common.Bytes48{}, validBuilderRequestAuth(), 10*time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, bid)
	require.Less(t, time.Since(started), time.Second)
}

func TestBuilderTransportRejectsUnsafeTargets(t *testing.T) {
	for _, rawURL := range []string{"http://127.0.0.1:18550", "http://[::1]:18550", "http://localhost:18550"} {
		client := &builderClient{httpClient: &http.Client{Transport: mockRoundTripper(func(*http.Request) (*http.Response, error) {
			t.Fatal("unsafe target reached transport")
			return nil, nil
		})}}
		_, err := client.RequestExecutionPayloadBid(context.Background(), rawURL, 1, common.Hash{}, common.Hash{}, common.Bytes48{}, validBuilderRequestAuth(), time.Second)
		require.Error(t, err, rawURL)
	}

	client := &builderClient{
		httpClient: &http.Client{Transport: mockRoundTripper(func(*http.Request) (*http.Response, error) {
			t.Fatal("private resolved address reached transport")
			return nil, nil
		})},
		lookupIP: func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("10.0.0.1")}}, nil
		},
	}
	_, err := client.RequestExecutionPayloadBid(context.Background(), "https://builder.example", 1, common.Hash{}, common.Hash{}, common.Bytes48{}, validBuilderRequestAuth(), time.Second)
	require.Error(t, err)

	client.lookupIP = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}, {IP: net.ParseIP("10.0.0.1")}}, nil
	}
	_, err = client.RequestExecutionPayloadBid(context.Background(), "https://builder.example", 1, common.Hash{}, common.Hash{}, common.Bytes48{}, validBuilderRequestAuth(), time.Second)
	require.Error(t, err)
}

func TestRequestExecutionPayloadBidBoundsResponseAndRefusesRedirect(t *testing.T) {
	t.Run("bounded response", func(t *testing.T) {
		client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
			return builderTestResponse(r, http.StatusOK, string(make([]byte, maxBuilderResponseBodySize+1)), nil), nil
		}))
		bid, err := client.RequestExecutionPayloadBid(context.Background(), "https://builder.example", 1, common.Hash{}, common.Hash{}, common.Bytes48{}, validBuilderRequestAuth(), time.Second)
		require.Error(t, err)
		require.Nil(t, bid)
	})

	t.Run("redirect", func(t *testing.T) {
		var redirected atomic.Bool
		client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "redirected.example" {
				redirected.Store(true)
			}
			return builderTestResponse(r, http.StatusTemporaryRedirect, "", http.Header{"Location": {"https://redirected.example"}}), nil
		}))
		bid, err := client.RequestExecutionPayloadBid(context.Background(), "https://builder.example", 1, common.Hash{}, common.Hash{}, common.Bytes48{}, validBuilderRequestAuth(), time.Second)
		require.Error(t, err)
		require.Nil(t, bid)
		require.False(t, redirected.Load())
	})
}

func TestSubmitBuilderPreferences(t *testing.T) {
	auth := validBuilderRequestAuth()
	proposer := common.Bytes48{4}
	request := &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{MaxExecutionPayment: 9}, Auth: auth}
	client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		require.Equal(t, "/eth/v1/builder/builder_preferences/"+proposer.Hex(), r.URL.Path)
		require.Equal(t, "gloas", r.Header.Get("Eth-Consensus-Version"))
		var got cltypes.BuilderPreferencesRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		require.Equal(t, request, &got)
		return builderTestResponse(r, http.StatusAccepted, "", nil), nil
	}))
	require.NoError(t, client.SubmitBuilderPreferences(context.Background(), "https://builder.example", proposer, request))
}

func TestBuilderRequestsUseForkOfProposalSlot(t *testing.T) {
	const hezeSlot = 64
	cfg := &clparams.BeaconChainConfig{SlotsPerEpoch: 32, GloasForkEpoch: 0, HezeForkEpoch: 2, PQForkEpoch: math.MaxUint64}
	for _, test := range []struct {
		slot         uint64
		version      string
		wrongVersion string
	}{
		{hezeSlot - 1, "gloas", "heze"},
		{hezeSlot, "heze", "gloas"},
	} {
		auth := validBuilderRequestAuth()
		auth.Message.Slot = test.slot
		request := func(headerVersion, bodyVersion string) error {
			client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
				require.Equal(t, test.version, r.Header.Get("Eth-Consensus-Version"))
				return builderTestResponse(r, http.StatusOK, `{"version":"`+bodyVersion+`","data":{"message":{"blob_kzg_commitments":[]}}}`, http.Header{"Eth-Consensus-Version": {headerVersion}}), nil
			}))
			client.beaconConfig = cfg
			_, err := client.RequestExecutionPayloadBid(t.Context(), "https://builder.example", test.slot, common.Hash{}, common.Hash{}, common.Bytes48{}, auth, time.Second)
			return err
		}
		require.NoError(t, request(test.version, test.version))
		require.Error(t, request(test.wrongVersion, test.version))
		require.Error(t, request(test.version, test.wrongVersion))

		client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
			require.Equal(t, test.version, r.Header.Get("Eth-Consensus-Version"))
			return builderTestResponse(r, http.StatusAccepted, "", nil), nil
		}))
		client.beaconConfig = cfg
		require.NoError(t, client.SubmitBuilderPreferences(t.Context(), "https://builder.example", common.Bytes48{}, &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{}, Auth: auth}))
	}
}

func TestSubmitBuilderPreferencesRejectsMissingAuth(t *testing.T) {
	for _, auth := range []*cltypes.SignedBuilderRequestAuth{nil, {}} {
		request := &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{}, Auth: auth}
		require.Error(t, publicBuilderTestClient(nil).SubmitBuilderPreferences(t.Context(), "https://builder.example", common.Bytes48{}, request))
	}
}

func TestSubmitBuilderPreferencesHasBoundedTimeoutAndError(t *testing.T) {
	request := &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{}, Auth: validBuilderRequestAuth()}
	t.Run("timeout", func(t *testing.T) {
		client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}))
		started := time.Now()
		err := client.SubmitBuilderPreferences(context.Background(), "https://builder.example", common.Bytes48{}, request)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, time.Since(started), 2*time.Second)
	})

	t.Run("error body", func(t *testing.T) {
		client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
			return builderTestResponse(r, http.StatusBadRequest, strings.Repeat("x", 1<<20), nil), nil
		}))
		err := client.SubmitBuilderPreferences(context.Background(), "https://builder.example", common.Bytes48{}, request)
		require.Error(t, err)
		require.Less(t, len(err.Error()), 1024)
		require.NotContains(t, err.Error(), "xxxx")
	})
}

func TestDynamicBuilderCallsShareBoundedAdmission(t *testing.T) {
	var active atomic.Int64
	var maximum atomic.Int64
	release := make(chan struct{})
	client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		current := active.Add(1)
		defer active.Add(-1)
		for previous := maximum.Load(); current > previous; previous = maximum.Load() {
			if maximum.CompareAndSwap(previous, current) {
				break
			}
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		return builderTestResponse(r, http.StatusAccepted, "", nil), nil
	}))
	request := &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{}, Auth: validBuilderRequestAuth()}

	var wg sync.WaitGroup
	for range defaultBuilderCallLimit + 8 {
		wg.Go(func() {
			_ = client.SubmitBuilderPreferences(t.Context(), "https://builder.example", common.Bytes48{}, request)
		})
	}
	require.Eventually(t, func() bool { return maximum.Load() == defaultPreferenceCallLimit }, time.Second, time.Millisecond)
	close(release)
	wg.Wait()
	require.EqualValues(t, defaultPreferenceCallLimit, maximum.Load())
}

func TestBuilderPreferencesAdmissionReservesCriticalCapacity(t *testing.T) {
	preferenceStarted := make(chan struct{}, 1)
	releasePreference := make(chan struct{})
	client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Path, "/builder_preferences/") {
			preferenceStarted <- struct{}{}
			select {
			case <-releasePreference:
				return builderTestResponse(r, http.StatusAccepted, "", nil), nil
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return builderTestResponse(r, http.StatusNoContent, "", nil), nil
	}))
	client.admission = semaphore.NewWeighted(2)
	client.preferencesAdmission = semaphore.NewWeighted(1)
	request := &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{}, Auth: validBuilderRequestAuth()}
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- client.SubmitBuilderPreferences(t.Context(), "https://builder.example", common.Bytes48{}, request)
	}()
	<-preferenceStarted
	secondContext, cancelSecond := context.WithCancel(t.Context())
	defer cancelSecond()
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- client.SubmitBuilderPreferences(secondContext, "https://builder.example", common.Bytes48{1}, request)
	}()

	criticalContext, cancelCritical := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancelCritical()
	bid, err := client.RequestExecutionPayloadBid(criticalContext, "https://builder.example", 12, common.Hash{}, common.Hash{}, common.Bytes48{}, validBuilderRequestAuth(), 100*time.Millisecond)
	require.NoError(t, err)
	require.Nil(t, bid)

	cancelSecond()
	require.ErrorIs(t, <-secondDone, context.Canceled)
	close(releasePreference)
	require.NoError(t, <-firstDone)
}

func TestDynamicBuilderAdmissionCancellationDoesNotLeakPermit(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		started <- struct{}{}
		select {
		case <-release:
			return builderTestResponse(r, http.StatusAccepted, "", nil), nil
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	}))
	client.admission = semaphore.NewWeighted(1)
	request := &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{}, Auth: validBuilderRequestAuth()}
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- client.SubmitBuilderPreferences(t.Context(), "https://builder.example", common.Bytes48{}, request)
	}()
	<-started
	waitingContext, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, client.SubmitBuilderPreferences(waitingContext, "https://builder.example", common.Bytes48{}, request), context.DeadlineExceeded)
	close(release)
	require.NoError(t, <-firstDone)
	require.NoError(t, client.SubmitBuilderPreferences(t.Context(), "https://builder.example", common.Bytes48{}, request))
}

func TestDynamicBuilderClientDoesNotRequireLegacyRelay(t *testing.T) {
	client := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{})
	require.NotNil(t, client)
	require.Nil(t, client.url)
	require.False(t, client.RelayConfigured())
}

func TestBuilderClientReportsConfiguredRelay(t *testing.T) {
	client := newBlockBuilderClient("https://relay.example", mockBeaconConfig, BuilderTargetPolicy{}, false)
	require.True(t, client.RelayConfigured())
}

func TestDynamicBuilderDialUsesValidatedAddress(t *testing.T) {
	var dialed string
	client := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{})
	client.lookupIP = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
	}
	client.transport = newPinnedBuilderTransport(func(_ context.Context, _, address string) (net.Conn, error) {
		dialed = address
		clientConn, serverConn := net.Pipe()
		go func() {
			defer serverConn.Close()
			request, err := http.ReadRequest(bufio.NewReader(serverConn))
			if err == nil {
				request.Body.Close()
				_, _ = serverConn.Write([]byte("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))
			}
		}()
		return clientConn, nil
	})
	request := &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{}, Auth: validBuilderRequestAuth()}
	require.NoError(t, client.SubmitBuilderPreferences(t.Context(), "http://builder.example:18550", common.Bytes48{}, request))
	require.Equal(t, "93.184.216.34:18550", dialed)
}

func TestDynamicBuilderDialFallsBackAcrossValidatedAddresses(t *testing.T) {
	addresses := []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}, {IP: net.ParseIP("93.184.216.35")}}
	var lookups int
	var dialed []string
	client := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{})
	client.lookupIP = func(context.Context, string) ([]net.IPAddr, error) {
		lookups++
		return addresses, nil
	}
	client.transport = newPinnedBuilderTransport(func(_ context.Context, _, address string) (net.Conn, error) {
		dialed = append(dialed, address)
		if address == "93.184.216.34:18550" {
			return nil, errors.New("first address unavailable")
		}
		clientConn, serverConn := net.Pipe()
		go func() {
			defer serverConn.Close()
			request, err := http.ReadRequest(bufio.NewReader(serverConn))
			if err == nil {
				request.Body.Close()
				_, _ = serverConn.Write([]byte("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))
			}
		}()
		return clientConn, nil
	})
	request := &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{}, Auth: validBuilderRequestAuth()}

	require.NoError(t, client.SubmitBuilderPreferences(t.Context(), "http://builder.example:18550", common.Bytes48{}, request))
	require.Equal(t, 1, lookups)
	require.Equal(t, []string{"93.184.216.34:18550", "93.184.216.35:18550"}, dialed)
}

func TestDynamicBuilderDialAllFailAndCancellation(t *testing.T) {
	addresses := []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}, {IP: net.ParseIP("93.184.216.35")}}
	request := &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{}, Auth: validBuilderRequestAuth()}

	t.Run("all fail", func(t *testing.T) {
		var dialed []string
		client := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{})
		client.lookupIP = func(context.Context, string) ([]net.IPAddr, error) { return addresses, nil }
		client.transport = newPinnedBuilderTransport(func(_ context.Context, _, address string) (net.Conn, error) {
			dialed = append(dialed, address)
			return nil, errors.New("unavailable")
		})

		require.Error(t, client.SubmitBuilderPreferences(t.Context(), "http://builder.example:18550", common.Bytes48{}, request))
		require.Equal(t, []string{"93.184.216.34:18550", "93.184.216.35:18550"}, dialed)
	})

	t.Run("canceled dial stops fallback", func(t *testing.T) {
		var dialed []string
		var dialedMu sync.Mutex
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{})
		client.lookupIP = func(context.Context, string) ([]net.IPAddr, error) { return addresses, nil }
		client.transport = newPinnedBuilderTransport(func(dialCtx context.Context, _, address string) (net.Conn, error) {
			dialedMu.Lock()
			dialed = append(dialed, address)
			dialedMu.Unlock()
			cancel()
			<-dialCtx.Done()
			return nil, dialCtx.Err()
		})

		require.ErrorIs(t, client.SubmitBuilderPreferences(ctx, "http://builder.example:18550", common.Bytes48{}, request), context.Canceled)
		dialedMu.Lock()
		defer dialedMu.Unlock()
		require.Equal(t, []string{"93.184.216.34:18550"}, dialed)
	})
}

func TestDynamicBuilderDialBlackholeDoesNotConsumeFallbackDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		addresses := []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}, {IP: net.ParseIP("93.184.216.35")}}
		client := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{})
		client.lookupIP = func(context.Context, string) ([]net.IPAddr, error) { return addresses, nil }
		client.transport = newPinnedBuilderTransport(func(ctx context.Context, _, address string) (net.Conn, error) {
			if address == "93.184.216.34:18550" {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			clientConn, serverConn := net.Pipe()
			go func() {
				defer serverConn.Close()
				request, err := http.ReadRequest(bufio.NewReader(serverConn))
				if err == nil {
					request.Body.Close()
					_, _ = serverConn.Write([]byte("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))
				}
			}()
			return clientConn, nil
		})
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
		require.NoError(t, client.SubmitSignedBeaconBlock(t.Context(), "http://builder.example:18550", block))
	})
}

func TestPrivateBuilderTargetsRequireExplicitPolicy(t *testing.T) {
	request := &cltypes.BuilderPreferencesRequest{Preferences: &cltypes.BuilderPreferences{}, Auth: validBuilderRequestAuth()}
	rejected := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{})
	rejected.lookupIP = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}, nil
	}
	require.Error(t, rejected.SubmitBuilderPreferences(t.Context(), "http://builder.local:18550", common.Bytes48{}, request))
	require.Error(t, rejected.SubmitSignedBeaconBlock(t.Context(), "http://builder.local:18550", cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)))

	allowed := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{AllowPrivate: true})
	allowed.lookupIP = rejected.lookupIP
	allowed.httpClient.Transport = mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		return builderTestResponse(r, http.StatusAccepted, "", nil), nil
	})
	allowed.transport = allowed.httpClient.Transport
	require.NoError(t, allowed.SubmitBuilderPreferences(t.Context(), "http://builder.local:18550", common.Bytes48{}, request))
	require.NoError(t, allowed.SubmitSignedBeaconBlock(t.Context(), "http://builder.local:18550", cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)))

	unpinned := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{AllowPrivate: true})
	unpinned.lookupIP = rejected.lookupIP
	unpinned.httpClient.Transport = allowed.httpClient.Transport
	unpinned.transport = nil
	require.ErrorContains(t, unpinned.SubmitBuilderPreferences(t.Context(), "http://builder.local:18550", common.Bytes48{}, request), "pinned transport")
}

func TestSubmitSignedBeaconBlock(t *testing.T) {
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		require.Equal(t, "/eth/v1/builder/beacon_blocks", r.URL.Path)
		require.Equal(t, "gloas", r.Header.Get("Eth-Consensus-Version"))
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		expected, err := json.Marshal(block)
		require.NoError(t, err)
		require.JSONEq(t, string(expected), string(body))
		return builderTestResponse(r, http.StatusAccepted, "", nil), nil
	}))
	require.NoError(t, client.SubmitSignedBeaconBlock(context.Background(), "https://builder.example", block))
}

func TestSubmitSignedBeaconBlockPublicRejectsPrivateTargetWithPrivateConfigured(t *testing.T) {
	for _, addresses := range [][]net.IPAddr{
		{{IP: net.ParseIP("127.0.0.1")}},
		{{IP: net.ParseIP("93.184.216.34")}, {IP: net.ParseIP("127.0.0.1")}},
	} {
		client := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{AllowPrivate: true})
		client.lookupIP = func(context.Context, string) ([]net.IPAddr, error) {
			return addresses, nil
		}
		err := client.SubmitSignedBeaconBlockPublic(t.Context(), "http://builder.example", cltypes.NewSignedBeaconBlock(mockBeaconConfig, clparams.GloasVersion))
		require.ErrorContains(t, err, "disallowed address")
	}
}

func TestIsPublicBuilderIPRejectsSpecialPurposeRanges(t *testing.T) {
	tests := []struct {
		address string
		public  bool
	}{
		{address: "10.0.0.1"},
		{address: "100.64.0.1"},
		{address: "127.0.0.1"},
		{address: "169.254.1.1"},
		{address: "192.0.2.1"},
		{address: "198.18.0.1"},
		{address: "198.51.100.1"},
		{address: "203.0.113.1"},
		{address: "240.0.0.1"},
		{address: "::1"},
		{address: "::2"},
		{address: "::127.0.0.1"},
		{address: "::169.254.169.254"},
		{address: "64:ff9b::1"},
		{address: "64:ff9b:1::1"},
		{address: "100::1"},
		{address: "100:0:0:1::1"},
		{address: "2001:db8::1"},
		{address: "1fff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"},
		{address: "2000::", public: true},
		{address: "3fff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", public: true},
		{address: "4000::"},
		{address: "4000::1"},
		{address: "6000::1"},
		{address: "fc00::1"},
		{address: "fec0::1"},
		{address: "fe80::1"},
		{address: "::ffff:100.64.0.1"},
		{address: "::ffff:127.0.0.1"},
		{address: "8.8.8.8", public: true},
		{address: "93.184.216.34", public: true},
		{address: "::ffff:8.8.8.8", public: true},
		{address: "2001:4860:4860::8888", public: true},
	}
	for _, test := range tests {
		t.Run(test.address, func(t *testing.T) {
			require.Equal(t, test.public, isPublicBuilderIP(net.ParseIP(test.address)))
		})
	}
}

func TestSubmitSignedBeaconBlockPublicRejectsIPv4CompatibleLiteralBeforeDial(t *testing.T) {
	client := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{AllowPrivate: true})
	dialed := false
	client.publicTransport = mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		dialed = true
		return builderTestResponse(r, http.StatusAccepted, "", nil), nil
	})

	err := client.SubmitSignedBeaconBlockPublic(t.Context(), "http://[::127.0.0.1]:18550", cltypes.NewSignedBeaconBlock(mockBeaconConfig, clparams.GloasVersion))
	require.ErrorContains(t, err, "disallowed address")
	require.False(t, dialed)
}

func TestSubmitSignedBeaconBlockPublicRejectsNewSpecialPurposeMixedAnswers(t *testing.T) {
	for _, special := range []string{"fec0::1", "64:ff9b::1", "100:0:0:1::1"} {
		t.Run(special, func(t *testing.T) {
			client := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{})
			client.lookupIP = func(context.Context, string) ([]net.IPAddr, error) {
				return []net.IPAddr{{IP: net.ParseIP("2001:4860:4860::8888")}, {IP: net.ParseIP(special)}}, nil
			}
			err := client.SubmitSignedBeaconBlockPublic(t.Context(), "http://builder.example", cltypes.NewSignedBeaconBlock(mockBeaconConfig, clparams.GloasVersion))
			require.ErrorContains(t, err, "disallowed address")
		})
	}
}

func TestSubmitSignedBeaconBlockPublicDoesNotReuseTrustedPrivateKeepalive(t *testing.T) {
	client := NewDynamicBuilderClient(mockBeaconConfig, BuilderTargetPolicy{AllowPrivate: true})
	resolved := net.ParseIP("127.0.0.1")
	client.lookupIP = func(context.Context, string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: resolved}}, nil
	}
	privateRequests := make(chan struct{}, 2)
	client.transport = newPinnedBuilderTransport(func(_ context.Context, _, _ string) (net.Conn, error) {
		clientConn, serverConn := net.Pipe()
		go func() {
			defer serverConn.Close()
			reader := bufio.NewReader(serverConn)
			for {
				request, err := http.ReadRequest(reader)
				if err != nil {
					return
				}
				request.Body.Close()
				privateRequests <- struct{}{}
				_, _ = serverConn.Write([]byte("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n"))
			}
		}()
		return clientConn, nil
	})
	publicDialed := make(chan string, 1)
	client.publicTransport = newPinnedBuilderTransport(func(_ context.Context, _, address string) (net.Conn, error) {
		publicDialed <- address
		clientConn, serverConn := net.Pipe()
		go func() {
			defer serverConn.Close()
			request, err := http.ReadRequest(bufio.NewReader(serverConn))
			if err == nil {
				request.Body.Close()
				_, _ = serverConn.Write([]byte("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))
			}
		}()
		return clientConn, nil
	})
	t.Cleanup(func() {
		client.transport.(*http.Transport).CloseIdleConnections()
		client.publicTransport.(*http.Transport).CloseIdleConnections()
	})
	block := cltypes.NewSignedBeaconBlock(mockBeaconConfig, clparams.GloasVersion)
	require.NoError(t, client.SubmitSignedBeaconBlock(t.Context(), "http://builder.example:18550", block))
	<-privateRequests
	resolved = net.ParseIP("93.184.216.34")
	require.NoError(t, client.SubmitSignedBeaconBlockPublic(t.Context(), "http://builder.example:18550", block))
	require.Equal(t, "93.184.216.34:18550", <-publicDialed)
	select {
	case <-privateRequests:
		t.Fatal("strict-public request reused trusted private keepalive")
	default:
	}
}

func TestGetHeaderHasProposalDelayTolerance(t *testing.T) {
	start := time.Now()
	client := &builderClient{
		httpClient: &http.Client{Transport: mockRoundTripper(func(r *http.Request) (*http.Response, error) {
			deadline, ok := r.Context().Deadline()
			require.True(t, ok)
			require.WithinRange(t, deadline, start.Add(builderHeaderTimeout), time.Now().Add(builderHeaderTimeout))
			return nil, errors.New("relay unavailable")
		})},
		url:          mockUrl,
		beaconConfig: mockBeaconConfig,
	}

	_, err := client.GetHeader(context.Background(), 123, common.Hash{}, common.Bytes48{})
	require.Error(t, err)
}

func TestSubmitSignedBeaconBlockHasHotPathDeadline(t *testing.T) {
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		deadline, ok := r.Context().Deadline()
		require.True(t, ok)
		require.LessOrEqual(t, time.Until(deadline), builderBeaconBlockTimeout)
		return nil, errors.New("builder unavailable")
	}))

	require.Error(t, client.SubmitSignedBeaconBlock(context.Background(), "https://builder.example", block))
}

func TestSubmitSignedBeaconBlockKeepsEarlierDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
		client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}))
		ctx, cancel := context.WithTimeout(t.Context(), builderBeaconBlockTimeout/2)
		defer cancel()

		start := time.Now()
		err := client.SubmitSignedBeaconBlock(ctx, "https://builder.example", block)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, builderBeaconBlockTimeout/2, time.Since(start))
	})
}

func validBuilderRequestAuth() *cltypes.SignedBuilderRequestAuth {
	return &cltypes.SignedBuilderRequestAuth{
		Message: &cltypes.BuilderRequestAuth{Data: []byte("builder-auth"), Slot: 12},
	}
}

func publicBuilderTestClient(transport http.RoundTripper) *builderClient {
	return &builderClient{
		httpClient: &http.Client{Transport: transport},
		transport:  transport,
		lookupIP: func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
		},
		beaconConfig: &clparams.BeaconChainConfig{SlotsPerEpoch: 32, HezeForkEpoch: math.MaxUint64},
	}
}

func builderTestResponse(request *http.Request, status int, body string, header http.Header) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: header, Request: request}
}

func TestSubmitBlindedBlocksFulu(t *testing.T) {
	ctx := context.Background()
	expectPath := mockUrl.JoinPath("/eth/v2/builder/blinded_blocks").String()
	block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion)

	t.Run("empty accepted response", func(t *testing.T) {
		mockHttpClient := &http.Client{
			Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
				require.Equal(t, expectPath, req.URL.String())
				require.Equal(t, http.MethodPost, req.Method)
				require.Equal(t, clparams.FuluVersion.String(), req.Header.Get("Eth-Consensus-Version"))
				return &http.Response{
					StatusCode: http.StatusAccepted,
					Body:       io.NopCloser(bytes.NewReader(nil)),
					Request:    req.Clone(context.Background()),
				}, nil
			}),
		}
		builderClient := &builderClient{
			httpClient:   mockHttpClient,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}

		payload, bundle, requests, err := builderClient.SubmitBlindedBlocks(ctx, block)
		require.NoError(t, err)
		require.Nil(t, payload)
		require.Nil(t, bundle)
		require.Nil(t, requests)
	})

	t.Run("server error", func(t *testing.T) {
		mockHttpClient := &http.Client{
			Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusInternalServerError,
					Body:       io.NopCloser(bytes.NewBufferString("builder error")),
					Request:    req.Clone(context.Background()),
				}, nil
			}),
		}
		builderClient := &builderClient{
			httpClient:   mockHttpClient,
			url:          mockUrl,
			beaconConfig: mockBeaconConfig,
		}

		payload, bundle, requests, err := builderClient.SubmitBlindedBlocks(ctx, block)
		require.Error(t, err)
		require.Nil(t, payload)
		require.Nil(t, bundle)
		require.Nil(t, requests)
	})
}

func newBytes48FromString(s string) common.Bytes48 {
	bytes := common.Hex2Bytes(s)
	var b common.Bytes48
	copy(b[:], bytes)
	return b
}

func newBytes96FromString(s string) common.Bytes96 {
	bytes := common.Hex2Bytes(s)
	var b common.Bytes96
	copy(b[:], bytes)
	return b
}

// spaceBody is a response body of n JSON whitespace bytes that counts how many bytes were read.
type spaceBody struct{ left, read int }

func (b *spaceBody) Read(p []byte) (int, error) {
	if b.left == 0 {
		return 0, io.EOF
	}
	n := min(len(p), b.left)
	for i := range n {
		p[i] = ' '
	}
	b.left -= n
	b.read += n
	return n, nil
}

func (b *spaceBody) Close() error { return nil }

func relayClientForTest(status int, body io.ReadCloser) *builderClient {
	return &builderClient{
		httpClient: &http.Client{Transport: mockRoundTripper(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: status, Body: body, Request: req}, nil
		})},
		url:          mockUrl,
		beaconConfig: mockBeaconConfig,
	}
}

func TestRelayResponsesAreReadWithALimit(t *testing.T) {
	t.Run("success body", func(t *testing.T) {
		body := &spaceBody{left: maxBuilderResponseBodySize + 1<<20}
		err := relayClientForTest(http.StatusOK, body).GetStatus(t.Context())
		require.ErrorContains(t, err, "exceeds")
		require.LessOrEqual(t, body.read, maxBuilderResponseBodySize+1)
	})
	t.Run("error body", func(t *testing.T) {
		body := &spaceBody{left: 1 << 20}
		err := relayClientForTest(http.StatusInternalServerError, body).GetStatus(t.Context())
		require.ErrorContains(t, err, "status code: 500")
		require.LessOrEqual(t, body.read, maxBuilderErrorBodySize)
	})
}

// A builder bid can carry thousands of execution requests, so a header response may exceed the limit of the small
// relay calls.
func TestGetHeaderAcceptsAResponseAboveTheSmallCallLimit(t *testing.T) {
	body := io.NopCloser(io.MultiReader(bytes.NewReader(mockHeaderBytes), &spaceBody{left: 2 * maxBuilderResponseBodySize}))
	header, err := relayClientForTest(http.StatusOK, body).GetHeader(t.Context(), 123, common.HexToHash("0x1234567"),
		newBytes48FromString("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"))
	require.NoError(t, err)
	require.NotNil(t, header)
}

func TestRelayDecodeErrorIsBounded(t *testing.T) {
	var logs bytes.Buffer
	previous := log.Root().GetHandler()
	log.Root().SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
	t.Cleanup(func() { log.Root().SetHandler(previous) })

	field := strings.Repeat("x", 1<<20)
	body := io.NopCloser(strings.NewReader(`{"version":"deneb","data":{"message":{"header":{"gas_limit":"` + field + `"}}}}`))
	_, err := relayClientForTest(http.StatusOK, body).GetHeader(t.Context(), 123, common.HexToHash("0x1234567"),
		newBytes48FromString("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"))
	require.Error(t, err)
	require.LessOrEqual(t, len(err.Error()), maxBuilderErrorBodySize)
	require.NotContains(t, logs.String(), strings.Repeat("x", maxBuilderErrorBodySize))
}

func TestSubmitBlindedBlocksPayloadDecodeErrorIsBounded(t *testing.T) {
	block := cltypes.NewSignedBlindedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	require.NoError(t, json.Unmarshal(mockBlindedBlockBytes, block))
	field := strings.Repeat("x", 1<<20)
	for _, version := range []string{"bellatrix", "capella", "deneb", "electra", "fulu"} {
		t.Run(version, func(t *testing.T) {
			data := `{"gas_limit":"` + field + `"}`
			if version != "bellatrix" && version != "capella" {
				data = `{"execution_payload":` + data + `}`
			}
			body := io.NopCloser(strings.NewReader(`{"version":"` + version + `","data":` + data + `}`))
			_, _, _, err := relayClientForTest(http.StatusOK, body).SubmitBlindedBlocks(t.Context(), block)
			require.Error(t, err)
			require.LessOrEqual(t, len(err.Error()), maxBuilderErrorBodySize)
		})
	}
}

func TestRequestExecutionPayloadBidDecodeErrorIsBounded(t *testing.T) {
	client := publicBuilderTestClient(mockRoundTripper(func(r *http.Request) (*http.Response, error) {
		return builderTestResponse(r, http.StatusOK, `{"version":"gloas","data":{"message":{"blob_kzg_commitments":[],"gas_limit":"`+strings.Repeat("x", 64<<10)+`"}}}`, http.Header{"Eth-Consensus-Version": {"gloas"}}), nil
	}))
	_, err := client.RequestExecutionPayloadBid(t.Context(), "https://builder.example", 12, common.Hash{2}, common.Hash{3}, common.Bytes48{1}, validBuilderRequestAuth(), 750*time.Millisecond)
	require.Error(t, err)
	require.LessOrEqual(t, len(err.Error()), maxBuilderErrorBodySize+len("decode execution payload bid: "))
}

func TestBoundedDecodeErrorDoesNotKeepTheFullMessage(t *testing.T) {
	err := errors.New(strings.Repeat("x", 1<<20))
	msg := boundedDecodeError(err).Error()
	require.Len(t, msg, maxBuilderErrorBodySize)
	require.NotSame(t, unsafe.StringData(err.Error()), unsafe.StringData(msg))
}
