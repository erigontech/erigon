package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestToJSONText(t *testing.T) {
	tests := []struct {
		name     string
		input    any
		expected string
	}{
		{
			name:     "nil value",
			input:    nil,
			expected: "null",
		},
		{
			name:     "simple string",
			input:    "test",
			expected: "\"test\"",
		},
		{
			name:     "simple number",
			input:    42,
			expected: "42",
		},
		{
			name:     "map",
			input:    map[string]string{"key": "value"},
			expected: "{\n  \"key\": \"value\"\n}",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := toJSONText(tt.input)
			if result != tt.expected {
				t.Errorf("toJSONText(%v) = %q, want %q", tt.input, result, tt.expected)
			}
		})
	}
}

func TestMetricsGetNonFiniteSamples(t *testing.T) {
	duration := prometheus.NewSummary(prometheus.SummaryOpts{
		Name:       "test_mcp_duration",
		Objectives: map[float64]float64{0.99: 0.001},
	})
	prometheus.MustRegister(duration)
	t.Cleanup(func() { prometheus.Unregister(duration) })

	for name, value := range map[string]float64{
		"test_mcp_height":  25_000_000,
		"test_mcp_pos_inf": math.Inf(1),
		"test_mcp_neg_inf": math.Inf(-1),
	} {
		gauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: name})
		gauge.Set(value)
		prometheus.MustRegister(gauge)
		t.Cleanup(func() { prometheus.Unregister(gauge) })
	}

	e := NewErigonMCPServer(nil, "", true)
	text := callTool(t, e, "metrics_get", map[string]any{"pattern": "test_mcp_*"})
	_, body, ok := strings.Cut(text, "\n\n")
	require.True(t, ok, "missing metrics body in %q", text)
	require.JSONEq(t, `{
		"test_mcp_duration": {"type":"SUMMARY", "help":"", "metrics":[{"summary":{
			"sample_count":0, "sample_sum":0, "quantiles":[{"quantile":0.99, "value":null}]
		}}]},
		"test_mcp_height":  {"type":"GAUGE", "help":"", "metrics":[{"value":25000000}]},
		"test_mcp_pos_inf": {"type":"GAUGE", "help":"", "metrics":[{"value":null}]},
		"test_mcp_neg_inf": {"type":"GAUGE", "help":"", "metrics":[{"value":null}]}
	}`, body)
}

func TestToJSONIndentNull(t *testing.T) {
	require.Equal(t, "null", toJSONIndent(nil))
	require.Equal(t, "null", toJSONIndent(json.RawMessage("null")))
	require.Equal(t, "{}", toJSONIndent(json.RawMessage("{}")))
}

func resourceTemplateURIs(t *testing.T, srv *server.MCPServer) []string {
	t.Helper()
	resp := srv.HandleMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"resources/templates/list"}`))
	jsonResp, ok := resp.(mcp.JSONRPCResponse)
	require.True(t, ok, "unexpected response type %T", resp)
	result, ok := jsonResp.Result.(mcp.ListResourceTemplatesResult)
	require.True(t, ok, "unexpected result type %T", jsonResp.Result)
	uris := make([]string, 0, len(result.ResourceTemplates))
	for _, tmpl := range result.ResourceTemplates {
		uris = append(uris, tmpl.URITemplate.Raw())
	}
	return uris
}

// TestServerCatalog pins the composition of the server: JSON-RPC tools from
// the call table, local log/metrics tools, prompts, resources and templates.
func TestServerCatalog(t *testing.T) {
	e := NewErigonMCPServer(nil, "", false)

	tools := e.mcpServer.ListTools()
	require.Len(t, tools, len(rpcToolCalls())+6, "expected call-table tools plus 4 logs_* and 2 metrics_* tools")
	for _, name := range []string{"eth_blockNumber", "erigon_nodeInfo", "ots_traceTransaction", "logs_tail", "logs_grep", "metrics_list", "metrics_get"} {
		require.Contains(t, tools, name)
	}

	require.NotEmpty(t, e.mcpServer.ListPrompts())
	require.NotEmpty(t, e.mcpServer.ListResources())
	require.NotEmpty(t, resourceTemplateURIs(t, e.mcpServer))
}

// A tool whose namespace the node does not serve would only return "method not found".
func TestServerListsOnlyServedNamespaces(t *testing.T) {
	e := NewErigonMCPServer(nil, "", false)
	e.KeepNamespaces(map[string]string{"eth": "1.0", "rpc": "1.0"})

	tools := e.mcpServer.ListTools()
	require.Contains(t, tools, "eth_blockNumber")
	require.Contains(t, tools, "logs_tail")
	require.NotContains(t, tools, "erigon_nodeInfo")
	require.NotContains(t, tools, "ots_traceTransaction")
}

// Every tool is a read-only query; declaring it lets MCP clients skip
// per-call approval prompts for them.
func TestAllToolsDeclareReadOnlyHint(t *testing.T) {
	e := NewErigonMCPServer(nil, "", false)
	for name, st := range e.mcpServer.ListTools() {
		hint := st.Tool.Annotations.ReadOnlyHint
		require.NotNil(t, hint, "tool %s missing readOnlyHint annotation", name)
		require.True(t, *hint, "tool %s must declare readOnlyHint=true", name)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

func TestJSONMarshaling(t *testing.T) {
	// Test that our utility functions work with complex nested structures
	complexData := map[string]any{
		"block": map[string]any{
			"number":     12345,
			"hash":       "0xabcdef",
			"timestamp":  1234567890,
			"difficulty": "1000000",
			"transactions": []string{
				"0x1111111111111111111111111111111111111111111111111111111111111111",
				"0x2222222222222222222222222222222222222222222222222222222222222222",
			},
		},
	}

	result := toJSONText(complexData)

	// Verify it's valid JSON
	var parsed map[string]any
	err := json.Unmarshal([]byte(result), &parsed)
	if err != nil {
		t.Errorf("toJSONText produced invalid JSON: %v", err)
	}

	// Verify structure is preserved
	if block, ok := parsed["block"].(map[string]any); ok {
		if number, ok := block["number"].(float64); !ok || number != 12345 {
			t.Errorf("Block number not preserved correctly")
		}
	} else {
		t.Errorf("Block structure not preserved")
	}
}

// logs_tail keeps only the requested number of lines while scanning, so the
// ring it fills has to unwrap back into file order.
func TestReadLogTail(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "erigon.log")
	var content strings.Builder
	for i := range 10 {
		fmt.Fprintf(&content, "line %d\n", i)
	}
	require.NoError(t, os.WriteFile(file, []byte(content.String()), 0o600))

	lines, err := readLogTail(file, 3, "")
	require.NoError(t, err)
	require.Equal(t, []string{"line 7", "line 8", "line 9"}, lines)

	// Fewer matches than asked for: no wraparound to unwrap.
	lines, err = readLogTail(file, 3, "line 1")
	require.NoError(t, err)
	require.Equal(t, []string{"line 1"}, lines)

	// Exactly as many as asked for.
	lines, err = readLogTail(file, 10, "")
	require.NoError(t, err)
	require.Len(t, lines, 10)
	require.Equal(t, "line 0", lines[0])
}

// logs_stats counts levels off the token the log formats emit ("[EROR]", or
// "lvl":"eror" under --log.dir.json). Scanning the whole line instead puts
// every info line carrying an err= key in the error count, and finds no EROR
// line at all, since the level is spelled without the second "r".
func TestLogStatsCountsLevelTokens(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "erigon.log")
	require.NoError(t, os.WriteFile(file, []byte(
		"[EROR] [09-04|08:52:12.133] rpc failed reason=timeout\n"+
			"[INFO] [09-04|08:52:12.134] p2p peer dropped err=nil\n"+
			"[WARN] [09-04|08:52:12.135] no error here\n"+
			`{"lvl":"eror","msg":"json mode"}`+"\n",
	), 0o600))

	stats, err := getLogStats(file)
	require.NoError(t, err)
	require.Equal(t, 4, stats["total_lines"])
	require.Equal(t, 2, stats["error_lines"])
	require.Equal(t, 1, stats["warn_lines"])
	require.Equal(t, 1, stats["info_lines"])
}

// torrent.log comes from slog, which spells the key "level" and the value in
// upper case.
func TestLogStatsCountsSlogLevels(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "torrent.log")
	require.NoError(t, os.WriteFile(file, []byte(
		`{"time":"2026-09-04T08:52:12Z","level":"WARN","msg":"piece failed"}`+"\n"+
			`{"time":"2026-09-04T08:52:13Z","level":"ERROR","msg":"tracker gone"}`+"\n"+
			`{"time":"2026-09-04T08:52:14Z","level":"INFO","msg":"seeding"}`+"\n",
	), 0o600))

	stats, err := getLogStats(file)
	require.NoError(t, err)
	require.Equal(t, 3, stats["total_lines"])
	require.Equal(t, 1, stats["error_lines"])
	require.Equal(t, 1, stats["warn_lines"])
	require.Equal(t, 1, stats["info_lines"])
}
