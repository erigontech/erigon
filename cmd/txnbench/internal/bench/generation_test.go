package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/erigontech/erigon/cmd/txnbench/internal/rpcclient"
	"github.com/stretchr/testify/require"
)

func TestGenerateBenchDataStopsOnContextError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := generationTestClient(t, func() (io.ReadCloser, error) {
		cancel()
		return nil, ctx.Err()
	})

	data, err := GenerateBenchData(ctx, client)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "get block 1:")
	require.Equal(t, BenchData{}, data)
}

func TestGenerateBenchDataReportsCancelOverLookupError(t *testing.T) {
	for name, body := range map[string]string{
		"no txs in range": `{"jsonrpc":"2.0","id":1,"result":{"transactions":[]}}`,
		"rpc error":       `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"header not found"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var lookups int
			client := generationTestClient(t, func() (io.ReadCloser, error) {
				lookups++
				if lookups == searchUpLimit+1 {
					cancel()
				}
				return io.NopCloser(strings.NewReader(body)), nil
			})

			_, err := GenerateBenchData(ctx, client)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestGenerateBenchDataKeepsResultAfterFinalLookup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var lookups int
	client := generationTestClient(t, func() (io.ReadCloser, error) {
		lookups++
		if lookups == divisionFactor-1 {
			cancel()
		}
		return io.NopCloser(strings.NewReader(`{"jsonrpc":"2.0","id":1,"result":{"transactions":["0x1234"]}}`)), nil
	})

	data, err := GenerateBenchData(ctx, client)
	require.Error(t, ctx.Err())
	require.NoError(t, err)
	require.Len(t, data.Blocks, divisionFactor-1)
}

func generationTestClient(t *testing.T, transport generationTransport) *rpcclient.Client {
	t.Helper()
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = transport
	return rpcclient.New("http://rpc.invalid", 0)
}

type generationTransport func() (io.ReadCloser, error)

func (getBlock generationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	defer req.Body.Close()
	var rpc struct{ Method string }
	if err := json.NewDecoder(req.Body).Decode(&rpc); err != nil {
		return nil, err
	}
	var body io.ReadCloser
	switch rpc.Method {
	case "eth_blockNumber":
		body = io.NopCloser(strings.NewReader(`{"jsonrpc":"2.0","id":1,"result":"0x2aff"}`))
	case "eth_chainId":
		body = io.NopCloser(strings.NewReader(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`))
	case "eth_getBlockByNumber":
		var err error
		body, err = getBlock()
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unexpected RPC method %q", rpc.Method)
	}
	return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
}
