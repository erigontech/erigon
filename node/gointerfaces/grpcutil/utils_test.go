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

package grpcutil

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/credentials"
)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	file string
}

func writePEM(t *testing.T, name, blockType string, der []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600))
	return path
}

func newTestCA(t *testing.T) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{Organization: []string{"CA"}},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return testCA{cert, key, writePEM(t, "ca.pem", "CERTIFICATE", der)}
}

// issueWithoutHostName without usages makes a certificate like the ones from the rpcdaemon README.
func (ca testCA) issueWithoutHostName(t *testing.T, usages ...x509.ExtKeyUsage) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{Organization: []string{"node"}},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  usages,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	return writePEM(t, "cert.pem", "CERTIFICATE", der), writePEM(t, "key.pem", "EC PRIVATE KEY", keyDER)
}

func TestTLSChecksPeerCertificate(t *testing.T) {
	trusted, other := newTestCA(t), newTestCA(t)
	creds := func(t *testing.T, issuer testCA, usages ...x509.ExtKeyUsage) credentials.TransportCredentials {
		t.Helper()
		certFile, keyFile := issuer.issueWithoutHostName(t, usages...)
		c, err := TLS(trusted.file, certFile, keyFile)
		require.NoError(t, err)
		return c
	}
	handshake := func(t *testing.T, server, client credentials.TransportCredentials) (clientErr, serverErr error) {
		t.Helper()
		listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer listener.Close()
		serverDone := make(chan error, 1)
		go func() {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				serverDone <- acceptErr
				return
			}
			defer conn.Close()
			_, _, handshakeErr := server.ServerHandshake(conn)
			serverDone <- handshakeErr
		}()
		conn, err := new(net.Dialer).DialContext(t.Context(), "tcp", listener.Addr().String())
		require.NoError(t, err)
		defer conn.Close()
		_, _, clientErr = client.ClientHandshake(t.Context(), "erigon:9090", conn)
		return clientErr, <-serverDone
	}

	t.Run("same CA without host name", func(t *testing.T) {
		clientErr, serverErr := handshake(t, creds(t, trusted), creds(t, trusted))
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)
	})
	t.Run("server from other CA", func(t *testing.T) {
		clientErr, _ := handshake(t, creds(t, other), creds(t, trusted))
		var unknownAuthority x509.UnknownAuthorityError
		require.ErrorAs(t, clientErr, &unknownAuthority)
	})
	t.Run("client-only certificate", func(t *testing.T) {
		clientOnly := creds(t, trusted, x509.ExtKeyUsageClientAuth)
		clientErr, serverErr := handshake(t, creds(t, trusted), clientOnly)
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)

		clientErr, _ = handshake(t, clientOnly, creds(t, trusted))
		var invalid x509.CertificateInvalidError
		require.ErrorAs(t, clientErr, &invalid)
		require.Equal(t, x509.IncompatibleUsage, invalid.Reason)
	})
}
