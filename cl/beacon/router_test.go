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

package beacon

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
)

func TestBeaconHTTP(t *testing.T) {
	const dashboard = "https://dashboard.example"
	for _, tc := range []struct {
		name, host, origin, site, media string
		origins, methods                []string
		status                          int
		wantOrigin                      string
	}{
		{name: "native", status: 204},
		{name: "IPv6 SSZ", host: "[::1]:5555", media: "application/octet-stream", status: 204},
		{name: "bound name", host: "beacon:5555", media: "application/json", status: 204},
		{name: "same origin", origin: "http://localhost:5555", media: "application/json; charset=utf-8", status: 204},
		{name: "same origin missing media", origin: "http://localhost:5555", status: 415},
		{name: "different port", origin: "http://localhost:3000", media: "application/json", status: 403},
		{name: "opaque origin", origin: "null", origins: []string{"null"}, media: "application/json", status: 403},
		{name: "fetch metadata only", site: "cross-site", media: "application/json", status: 403},
		{name: "proxy", host: "PROXY.local:443", status: 204},
		{name: "IP", host: "192.0.2.1:5555", status: 204},
		{name: "malformed media type", media: "application/json; charset", status: 415},
		{name: "unknown host", host: "other.example:5555", media: "application/json", status: 403},
		{name: "trusted", site: "cross-site", origin: dashboard, origins: []string{dashboard}, methods: []string{"POST"}, media: "application/json", status: 204, wantOrigin: dashboard},
		{name: "trusted unsupported media", site: "cross-site", origin: dashboard, origins: []string{dashboard}, methods: []string{"POST"}, media: "text/plain", status: 415, wantOrigin: dashboard},
		{name: "read only", origin: dashboard, origins: []string{dashboard}, methods: []string{"GET"}, media: "application/json", status: 403},
		{name: "wildcard", origin: dashboard, origins: []string{"*"}, methods: []string{"POST"}, media: "application/json", status: 403},
		{name: "unsupported", media: "text/plain", status: 415},
		{name: "browser missing media type", site: "same-origin", status: 415},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := beacon_router_configuration.RouterConfiguration{Address: "beacon:5555", VirtualHosts: []string{"proxy.local"}, AllowedOrigins: tc.origins, AllowedMethods: tc.methods}
			called := false
			router := beaconRouter(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				called = true
				w.WriteHeader(http.StatusNoContent)
			}), cfg)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost:5555/", strings.NewReader("[]"))
			if tc.host != "" {
				r.Host = tc.host
			}
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			if tc.site != "" {
				r.Header.Set("Sec-Fetch-Site", tc.site)
			}
			if tc.media != "" {
				r.Header.Set("Content-Type", tc.media)
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			require.Equal(t, tc.status, w.Code)
			if tc.status == http.StatusUnsupportedMediaType {
				require.Equal(t, "application/json", w.Header().Get("Content-Type"))
				require.JSONEq(t, `{"code":415,"message":"unsupported content type"}`, w.Body.String())
			}
			require.Equal(t, tc.status == http.StatusNoContent, called)
			require.Equal(t, tc.wantOrigin, w.Header().Get("Access-Control-Allow-Origin"))
		})
	}
}

func TestBeaconHTTPPreflight(t *testing.T) {
	const origin = "https://dashboard.example"
	for _, tc := range []struct {
		name, method string
		origins      []string
		want         string
	}{
		{"default", "POST", nil, ""},
		{"explicit", "POST", []string{origin}, origin},
		{"default methods", "PUT", []string{origin}, ""},
		{"wildcard read", "GET", []string{"*"}, "*"},
		{"wildcard write", "POST", []string{"*"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := beacon_router_configuration.RouterConfiguration{AllowedOrigins: tc.origins}
			router := beaconRouter(http.NotFoundHandler(), cfg)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodOptions, "http://localhost:5555/", nil)
			r.Header.Set("Origin", origin)
			r.Header.Set("Access-Control-Request-Method", tc.method)
			r.Header.Set("Access-Control-Request-Headers", "Content-Type")
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			if tc.want == "" {
				require.Equal(t, http.StatusForbidden, w.Code)
			}
			require.Equal(t, tc.want, w.Header().Get("Access-Control-Allow-Origin"))
			if tc.want != "" {
				require.Equal(t, tc.method, w.Header().Get("Access-Control-Allow-Methods"))
				require.Equal(t, "Content-Type", w.Header().Get("Access-Control-Allow-Headers"))
			}
		})
	}
}

func TestBeaconHTTPHealth(t *testing.T) {
	router := beaconRouter(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}), beacon_router_configuration.RouterConfiguration{})
	for _, tc := range []struct {
		method, host  string
		minor, status int
	}{
		{"GET", "", 0, 204},
		{"HEAD", "", 0, 204},
		{"GET", "", 1, 403},
		{"GET", ":5555", 0, 403},
		{"GET", "other.example", 0, 403},
		{"GET", "localhost", 1, 204},
	} {
		r := httptest.NewRequestWithContext(t.Context(), tc.method, "/eth/v1/node/health", nil)
		r.Host, r.ProtoMinor = tc.host, tc.minor
		r.Header.Set("Origin", "https://dashboard.example")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		require.Equal(t, tc.status, w.Code, "%+v", tc)
		require.Empty(t, w.Header().Get("Access-Control-Allow-Origin"))
	}
}

func TestBeaconHTTPChunkedBody(t *testing.T) {
	router := beaconRouter(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}), beacon_router_configuration.RouterConfiguration{})
	for _, tc := range []struct {
		body   string
		status int
	}{{"", 204}, {"[]", 415}} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost/", io.NopCloser(strings.NewReader(tc.body)))
		r.TransferEncoding = []string{"chunked"}
		r.Header.Set("Content-Type", "text/plain")
		require.EqualValues(t, -1, r.ContentLength)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		require.Equal(t, tc.status, w.Code)
	}
}

func TestBeaconHTTPServiceName(t *testing.T) {
	const service = "cl-1-caplin-erigon"
	for _, tc := range []struct {
		hosts  []string
		status int
	}{
		{[]string{"proxy", " " + service}, 204},
		{nil, 403},
		{[]string{"*", "any", service + ":5555"}, 403},
	} {
		cfg := beacon_router_configuration.RouterConfiguration{Address: "0.0.0.0:5555", VirtualHosts: tc.hosts}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+service+":5555/eth/v1/config/spec", nil)
		w := httptest.NewRecorder()
		beaconRouter(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }), cfg).ServeHTTP(w, r)
		require.Equal(t, tc.status, w.Code)
		if tc.status == 403 {
			require.Contains(t, w.Body.String(), "--beacon.api.vhosts")
		}
	}
}
