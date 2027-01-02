package downloader

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGetMetainfoFromWebseedStalledBody(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("d4:info"))
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	old := metainfoFetchTimeout
	metainfoFetchTimeout = 100 * time.Millisecond
	defer func() { metainfoFetchTimeout = old }()

	errCh := make(chan error, 1)
	go func() {
		_, err := GetMetainfoFromWebseed(context.Background(), srv.URL+"/", "x.seg", srv.Client(), io.Discard)
		errCh <- err
	}()
	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(10 * time.Second):
		t.Fatal("fetch did not time out on a stalled body")
	}
}

func TestGetMetainfoFromWebseedBodyTooLarge(t *testing.T) {
	for _, sendLength := range []bool{true, false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body := "d4:info" + "100:" + strings.Repeat("a", 100) + "e"
			if !sendLength {
				w.Header().Set("Transfer-Encoding", "chunked")
			}
			_, _ = w.Write([]byte(body))
		}))
		old := maxWebseedMetainfoSize
		maxWebseedMetainfoSize = 64
		_, err := GetMetainfoFromWebseed(context.Background(), srv.URL+"/", "x.seg", srv.Client(), io.Discard)
		maxWebseedMetainfoSize = old
		srv.Close()
		require.ErrorIs(t, err, errWebseedMetainfoTooLarge, "sendLength=%v", sendLength)
	}
}

func TestGetMetainfoFromWebseedTimeoutExcludesConnQueue(t *testing.T) {
	const validMetainfo = "d4:infod6:lengthi1e4:name1:x12:piece lengthi1e6:pieces0:ee"
	holding := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hold" {
			close(holding)
			<-release
			return
		}
		_, _ = w.Write([]byte(validMetainfo))
	}))
	defer srv.Close()
	client := &http.Client{Transport: &http.Transport{MaxConnsPerHost: 1}}
	defer client.CloseIdleConnections()

	old := metainfoFetchTimeout
	metainfoFetchTimeout = 200 * time.Millisecond
	defer func() { metainfoFetchTimeout = old }()

	holdDone := make(chan struct{})
	go func() {
		defer close(holdDone)
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/hold", nil)
		if err != nil {
			return
		}
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	<-holding
	time.AfterFunc(4*metainfoFetchTimeout, func() { close(release) })

	_, err := GetMetainfoFromWebseed(context.Background(), srv.URL+"/", "x.seg", client, io.Discard)
	require.NoError(t, err)
	<-holdDone
}

func TestGetMetainfoFromWebseedStalledTLSHandshake(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	go func() {
		var conns []net.Conn
		defer func() {
			for _, c := range conns {
				c.Close()
			}
		}()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conns = append(conns, conn)
		}
	}()

	old := tlsHandshakeTimeout
	tlsHandshakeTimeout = 100 * time.Millisecond
	defer func() { tlsHandshakeTimeout = old }()
	client := &http.Client{Transport: MakeWebseedRoundTripper()}

	errCh := make(chan error, 1)
	go func() {
		_, err := GetMetainfoFromWebseed(context.Background(), "https://"+ln.Addr().String()+"/", "x.seg", client, io.Discard)
		errCh <- err
	}()
	select {
	case err := <-errCh:
		require.ErrorContains(t, err, "TLS handshake timeout")
	case <-time.After(10 * time.Second):
		t.Fatal("fetch did not time out on a stalled TLS handshake")
	}
}
