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
				require.Equal(t, "application/json", w.Header().Get("Content-Type"))
				require.JSONEq(t, `{"code":403,"message":"origin not allowed, check --beacon.api.cors.allow-origins and --beacon.api.cors.allow-methods"}`, w.Body.String())
			} else {
				require.Equal(t, http.StatusOK, w.Code)
				require.Equal(t, tc.method, w.Header().Get("Access-Control-Allow-Methods"))
				require.Equal(t, "Content-Type", w.Header().Get("Access-Control-Allow-Headers"))
			}
			require.Equal(t, tc.want, w.Header().Get("Access-Control-Allow-Origin"))
		})
	}
}

func TestBeaconHTTPHostCheck(t *testing.T) {
	router := beaconRouter(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}), beacon_router_configuration.RouterConfiguration{VirtualHosts: []string{"bücher.example", "xn--bcher-kva.example"}})
	for _, tc := range []struct {
		method, host, origin string
		minor, status        int
	}{
		{"GET", "", "", 0, 204},
		{"HEAD", "", "", 0, 204},
		{"POST", "", "", 0, 403},
		{"GET", "", "", 1, 403},
		{"GET", ":5555", "", 0, 403},
		{"GET", "other.example", "", 0, 403},
		{"GET", "bücher.example", "", 1, 403},
		{"GET", "xn--bcher-kva.example", "", 1, 204},
		{"GET", "localhost", "https://dashboard.example", 1, 204},
	} {
		r := httptest.NewRequestWithContext(t.Context(), tc.method, "/", nil)
		r.Host, r.ProtoMinor = tc.host, tc.minor
		if tc.origin != "" {
			r.Header.Set("Origin", tc.origin)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		require.Equal(t, tc.status, w.Code, "%+v", tc)
		require.Empty(t, w.Header().Get("Access-Control-Allow-Origin"))
	}
}

func TestBeaconHTTPBody(t *testing.T) {
	for _, tc := range []struct {
		method, media, body string
		chunked             bool
		status              int
	}{
		{"POST", "text/plain", "", false, 204},
		{"POST", "text/plain", "", true, 204},
		{"POST", "text/plain", "[]", true, 415},
		{"POST", "application/json", "[]", true, 204},
		{"POST", "application/octet-stream", "\x00\x01", true, 204},
		{"GET", "text/plain", "body", false, 204},
	} {
		var body []byte
		var err error
		router := beaconRouter(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusNoContent)
		}), beacon_router_configuration.RouterConfiguration{})
		r := httptest.NewRequestWithContext(t.Context(), tc.method, "http://localhost/", strings.NewReader(tc.body))
		if tc.chunked {
			r.TransferEncoding = []string{"chunked"}
			r.ContentLength = -1
		}
		r.Header.Set("Content-Type", tc.media)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		require.Equal(t, tc.status, w.Code, "%+v", tc)
		require.NoError(t, err)
		if tc.status == http.StatusNoContent {
			require.Equal(t, tc.body, string(body))
		}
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
			require.Equal(t, "application/json", w.Header().Get("Content-Type"))
			require.JSONEq(t, `{"code":403,"message":"host not allowed, check --beacon.api.vhosts"}`, w.Body.String())
		}
	}
}
