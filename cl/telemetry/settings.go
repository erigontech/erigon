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
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	protocolGRPC = "grpc"
	protocolHTTP = "http/protobuf"
)

type exporterSettings struct {
	protocol string
	// Set when certificates are configured.
	tls     *tls.Config
	timeout time.Duration
}

// otlpEnv returns the logs variable, or the general one when the logs variable is not set.
func otlpEnv(name string) (key, value string) {
	for _, key := range []string{"OTEL_EXPORTER_OTLP_LOGS_" + name, "OTEL_EXPORTER_OTLP_" + name} {
		if v := os.Getenv(key); v != "" {
			return key, v
		}
	}
	return "", ""
}

// readExporterSettings checks every OTLP variable at start: the exporters only report a value they cannot use to
// the OpenTelemetry error handler and go on without it. Errors leave out the values, which can hold credentials.
func readExporterSettings() (*exporterSettings, error) {
	s := &exporterSettings{protocol: protocolGRPC, timeout: 10 * time.Second}
	if key, v := otlpEnv("PROTOCOL"); v != "" {
		if v != protocolGRPC && v != protocolHTTP {
			return nil, fmt.Errorf("%s has an unsupported OTLP logs protocol %q, use %s or %s", key, v, protocolGRPC, protocolHTTP)
		}
		s.protocol = v
	}
	plain := false
	if key, v := otlpEnv("INSECURE"); v != "" {
		switch strings.ToLower(v) {
		case "true":
			plain = true
		case "false":
		default:
			return nil, fmt.Errorf("%s must be true or false", key)
		}
	}
	if key, v := otlpEnv("ENDPOINT"); v != "" {
		u, err := url.Parse(v)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, fmt.Errorf("%s must be an http or https URL", key)
		}
		// As in the exporters, the endpoint scheme wins over the insecure setting.
		plain = u.Scheme == "http"
	}
	if key, v := otlpEnv("COMPRESSION"); v != "" && v != "gzip" && v != "none" {
		return nil, fmt.Errorf("%s has an unsupported compression %q, use gzip or none", key, v)
	}
	if key, v := otlpEnv("TIMEOUT"); v != "" {
		ms, err := strconv.Atoi(v)
		if err != nil || ms < 0 {
			return nil, fmt.Errorf("%s must be a number of milliseconds", key)
		}
		s.timeout = time.Duration(ms) * time.Millisecond
	}
	if key, v := otlpEnv("HEADERS"); v != "" {
		for header := range strings.SplitSeq(v, ",") {
			name, value, found := strings.Cut(header, "=")
			// The exporters log a rejected header with the whole variable, tokens included, so none may reach them.
			if _, err := url.PathUnescape(value); !found || !isHeaderName(strings.TrimSpace(name)) || err != nil {
				return nil, fmt.Errorf("%s must be a comma-separated list of name=value pairs with valid header names", key)
			}
		}
	}
	if plain {
		// Both exporters read the certificate variables themselves and fail, or dial TLS, with a plain endpoint.
		for _, name := range []string{"CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"} {
			if key, v := otlpEnv(name); v != "" {
				return nil, fmt.Errorf("%s cannot be used with a plain (http or insecure) OTLP endpoint", key)
			}
		}
		return s, nil
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	configured := false
	if key, path := otlpEnv("CERTIFICATE"); path != "" {
		pem, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("could not read the certificate file of %s: %w", key, err)
		}
		config.RootCAs = x509.NewCertPool()
		if !config.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("the file of %s holds no PEM certificate", key)
		}
		configured = true
	}
	// A client certificate and its key come as a pair, both from the logs variables or both from the general ones.
	for _, prefix := range []string{"OTEL_EXPORTER_OTLP_LOGS_", "OTEL_EXPORTER_OTLP_"} {
		certPath, keyPath := os.Getenv(prefix+"CLIENT_CERTIFICATE"), os.Getenv(prefix+"CLIENT_KEY")
		if certPath == "" && keyPath == "" {
			continue
		}
		if certPath == "" || keyPath == "" {
			return nil, fmt.Errorf("%sCLIENT_CERTIFICATE and %sCLIENT_KEY must be set together", prefix, prefix)
		}
		pair, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			return nil, fmt.Errorf("could not load the client certificate of %sCLIENT_CERTIFICATE: %w", prefix, err)
		}
		config.Certificates = []tls.Certificate{pair}
		configured = true
		break
	}
	if configured {
		s.tls = config
	}
	return s, nil
}

// isHeaderName checks the token grammar of an HTTP header name, which the exporters require.
func isHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for _, c := range name {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case strings.ContainsRune("!#$%&'*+-.^_`|~", c):
		default:
			return false
		}
	}
	return true
}
