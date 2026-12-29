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

package beacon

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/cors"
	"golang.org/x/net/http/httpguts"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/handler"
	"github.com/erigontech/erigon/common/log/v3"
)

type LayeredBeaconHandler struct {
	ArchiveApi *handler.ApiHandler
}

func beaconRouter(next http.Handler, routerCfg beacon_router_configuration.RouterConfiguration) http.Handler {
	mux := chi.NewRouter()

	// An empty origin list means allow all in go-chi/cors.
	if len(routerCfg.AllowedOrigins) > 0 {
		mux.Use(cors.Handler(cors.Options{
			AllowedOrigins:   routerCfg.AllowedOrigins,
			AllowedMethods:   routerCfg.AllowedMethods,
			AllowCredentials: routerCfg.AllowCredentials,
			MaxAge:           4,
		}))
	}

	mux.HandleFunc("/*", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && !supportedBody(r) && !emptyBody(r) {
			beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType, errors.New("unsupported content type")).WriteTo(w)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, chi.NewRouteContext()))
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Trace("[Beacon API] Request", "uri", r.URL.String(), "path", r.URL.Path, "time", time.Since(start))
	})
	mux.NotFound(func(w http.ResponseWriter, r *http.Request) {
		log.Warn("[Beacon API] Not found", "method", r.Method, "path", r.URL.Path)
		http.Error(w, "Not found", http.StatusNotFound)
	})

	bind, _, _ := net.SplitHostPort(routerCfg.Address)
	hosts := []string{"localhost", bind}
	for _, name := range routerCfg.VirtualHosts {
		name = strings.TrimSpace(name)
		if name == "" || strings.ContainsAny(name, "*:") || !httpguts.ValidHostHeader(name) {
			log.Warn("[Beacon API] Ignoring invalid --beacon.api.vhosts entry", "host", name)
			continue
		}
		hosts = append(hosts, name)
	}
	protection := http.NewCrossOriginProtection()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowedHost(r, hosts) {
			beaconhttp.NewEndpointError(http.StatusForbidden, errors.New("host not allowed, check --beacon.api.vhosts")).WriteTo(w)
			return
		}
		if !allowOrigin(protection, routerCfg, r) {
			beaconhttp.NewEndpointError(http.StatusForbidden, errors.New("origin not allowed, check --beacon.api.cors.allow-origins and --beacon.api.cors.allow-methods")).WriteTo(w)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func allowedHost(r *http.Request, hosts []string) bool {
	if r.Host == "" {
		// HTTP/1.0 health checks can omit Host.
		return r.ProtoMajor == 1 && r.ProtoMinor == 0 && (r.Method == http.MethodGet || r.Method == http.MethodHead)
	}
	host := (&url.URL{Host: r.Host}).Hostname()
	return host != "" && (containsFold(hosts, host) || net.ParseIP(host) != nil)
}

func containsFold(values []string, value string) bool {
	return slices.ContainsFunc(values, func(item string) bool { return strings.EqualFold(value, item) })
}

func allowOrigin(protection *http.CrossOriginProtection, cfg beacon_router_configuration.RouterConfiguration, r *http.Request) bool {
	method := r.Method
	if method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
		method = r.Header.Get("Access-Control-Request-Method")
		if method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions {
			return true
		}
	} else if protection.Check(r) == nil {
		return true
	}
	origin := r.Header.Get("Origin")
	if origin == "" || origin == "null" || !containsFold(cfg.AllowedOrigins, origin) {
		return false
	}
	if len(cfg.AllowedMethods) == 0 {
		return method == http.MethodPost
	}
	return containsFold(cfg.AllowedMethods, method)
}

// Only probe a body we would otherwise reject. A chunked request can be empty.
func emptyBody(r *http.Request) bool {
	if r.ContentLength >= 0 {
		return r.ContentLength == 0
	}
	var first [1]byte
	_, err := io.ReadFull(r.Body, first[:])
	return err == io.EOF
}

func supportedBody(r *http.Request) bool {
	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		// Native clients may omit Content-Type for JSON.
		return r.Header.Get("Origin") == "" && r.Header.Get("Sec-Fetch-Site") == ""
	}
	media, _, err := mime.ParseMediaType(contentType)
	return err == nil && (media == "application/json" || media == "application/octet-stream")
}

func ListenAndServe(ctx context.Context, beaconHandler *LayeredBeaconHandler, routerCfg beacon_router_configuration.RouterConfiguration) error {
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, routerCfg.Protocol, routerCfg.Address)
	if err != nil {
		return fmt.Errorf("failed to start listening on %s: %w", routerCfg.Address, err)
	}
	defer listener.Close()
	server := &http.Server{
		Handler:      beaconRouter(beaconHandler.ArchiveApi, routerCfg),
		ReadTimeout:  routerCfg.ReadTimeTimeout,
		IdleTimeout:  routerCfg.IdleTimeout,
		WriteTimeout: routerCfg.WriteTimeout,
	}

	// No BaseContext from ctx: cancelling ctx is what starts the shutdown, so
	// handing it to each request would cancel every in-flight one instead of
	// letting the grace period below drain them.
	serveDone := make(chan struct{})
	defer close(serveDone)
	go func() {
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = server.Shutdown(shutdownCtx)
		case <-serveDone:
		}
	}()

	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("failed to serve on %s: %w", routerCfg.Address, err)
	}
	log.Info("[Beacon API] Listening", "addr", routerCfg.Address)
	return nil
}
