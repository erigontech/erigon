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

package grpcutil

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/credentials"

	"github.com/erigontech/erigon/p2p/pipes"
)

type testCert struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

// issue makes a certificate without host name, like the ones from the rpcdaemon README. A nil issuer makes a self-signed root.
func issue(t *testing.T, issuer *testCert, isCA bool, usages ...x509.ExtKeyUsage) testCert {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		Subject:               pkix.Name{Organization: []string{"erigon"}},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  isCA,
		BasicConstraintsValid: isCA,
		ExtKeyUsage:           usages,
	}
	parent, signer := template, key
	if issuer != nil {
		parent, signer = issuer.cert, issuer.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, signer)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return testCert{cert, key}
}

func writeFile(t *testing.T, blockType string, ders ...[]byte) string {
	t.Helper()
	var data []byte
	for _, der := range ders {
		data = append(data, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})...)
	}
	path := filepath.Join(t.TempDir(), "file.pem")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

func TestTLSChecksPeerCertificate(t *testing.T) {
	trusted, other := issue(t, nil, true), issue(t, nil, true)
	intermediate := issue(t, &trusted, true)
	caFile := writeFile(t, "CERTIFICATE", trusted.cert.Raw)

	// creds sends chain[0] as its own certificate and chain[1:] as intermediates.
	creds := func(t *testing.T, chain ...testCert) credentials.TransportCredentials {
		t.Helper()
		var certs [][]byte
		for _, c := range chain {
			certs = append(certs, c.cert.Raw)
		}
		keyDER, err := x509.MarshalECPrivateKey(chain[0].key)
		require.NoError(t, err)
		c, err := TLS(caFile, writeFile(t, "CERTIFICATE", certs...), writeFile(t, "EC PRIVATE KEY", keyDER))
		require.NoError(t, err)
		return c
	}
	handshake := func(t *testing.T, server, client credentials.TransportCredentials) (clientErr, serverErr error) {
		t.Helper()
		serverConn, clientConn, err := pipes.TCPPipe()
		require.NoError(t, err)
		defer clientConn.Close()
		serverDone := make(chan error, 1)
		go func() {
			defer serverConn.Close()
			_, _, handshakeErr := server.ServerHandshake(serverConn)
			serverDone <- handshakeErr
		}()
		_, _, clientErr = client.ClientHandshake(t.Context(), "erigon:9090", clientConn)
		return clientErr, <-serverDone
	}
	client := creds(t, issue(t, &trusted, false))

	t.Run("same CA without host name", func(t *testing.T) {
		clientErr, serverErr := handshake(t, creds(t, issue(t, &trusted, false)), client)
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)
	})
	t.Run("server from other CA", func(t *testing.T) {
		clientErr, _ := handshake(t, creds(t, issue(t, &other, false)), client)
		var unknownAuthority x509.UnknownAuthorityError
		require.ErrorAs(t, clientErr, &unknownAuthority)
	})
	t.Run("server sends intermediate", func(t *testing.T) {
		clientErr, serverErr := handshake(t, creds(t, issue(t, &intermediate, false), intermediate), client)
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)
	})
	t.Run("server omits intermediate", func(t *testing.T) {
		clientErr, _ := handshake(t, creds(t, issue(t, &intermediate, false)), client)
		var unknownAuthority x509.UnknownAuthorityError
		require.ErrorAs(t, clientErr, &unknownAuthority)
	})
	t.Run("client-only certificate", func(t *testing.T) {
		clientOnly := creds(t, issue(t, &trusted, false, x509.ExtKeyUsageClientAuth))
		clientErr, serverErr := handshake(t, creds(t, issue(t, &trusted, false)), clientOnly)
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)

		clientErr, _ = handshake(t, clientOnly, client)
		var invalid x509.CertificateInvalidError
		require.ErrorAs(t, clientErr, &invalid)
		require.Equal(t, x509.IncompatibleUsage, invalid.Reason)
	})
}

func TestTLSRejectsCAFileWithoutCertificates(t *testing.T) {
	peer := issue(t, nil, true)
	keyDER, err := x509.MarshalECPrivateKey(peer.key)
	require.NoError(t, err)
	certFile, keyFile := writeFile(t, "CERTIFICATE", peer.cert.Raw), writeFile(t, "EC PRIVATE KEY", keyDER)

	for name, caFile := range map[string]string{"empty": writeFile(t, "CERTIFICATE"), "key instead of certificate": keyFile} {
		t.Run(name, func(t *testing.T) {
			_, err := TLS(caFile, certFile, keyFile)
			require.ErrorContains(t, err, "no certificates")
		})
	}
}
