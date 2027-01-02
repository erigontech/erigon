// Copyright 2016 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/race"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

func TestNewID(t *testing.T) {
	hexchars := "0123456789ABCDEFabcdef"
	for range 100 {
		id := string(NewID())
		if !strings.HasPrefix(id, "0x") {
			t.Fatalf("invalid ID prefix, want '0x...', got %s", id)
		}

		id = id[2:]
		if len(id) == 0 || len(id) > 32 {
			t.Fatalf("invalid ID length, want len(id) > 0 && len(id) <= 32), got %d", len(id))
		}

		for i := 0; i < len(id); i++ {
			if strings.IndexByte(hexchars, id[i]) == -1 {
				t.Fatalf("unexpected byte, want any valid hex char, got %c", id[i])
			}
		}
	}
}

func TestSubscriptions(t *testing.T) {
	logger := log.New()
	var (
		namespaces        = []string{"eth", "bzz"}
		service           = &notificationTestService{}
		subCount          = len(namespaces)
		notificationCount = 3

		server                 = NewServer(50, false /* traceRequests */, false /* debugSingleRequests */, true, logger, 100)
		clientConn, serverConn = net.Pipe()
		out                    = json.NewEncoder(clientConn)
		in                     = json.NewDecoder(clientConn)
		successes              = make(chan subConfirmation)
		notifications          = make(chan subscriptionResult)
		errors                 = make(chan error, subCount*notificationCount+1)
	)

	// setup and start server
	for _, namespace := range namespaces {
		if err := server.RegisterName(namespace, service); err != nil {
			t.Fatalf("unable to register test service %v", err)
		}
	}
	go server.ServeCodec(NewCodec(serverConn))
	defer server.Stop()

	// wait for message and write them to the given channels
	go waitForMessages(in, successes, notifications, errors)

	// create subscriptions one by one
	for i, namespace := range namespaces {
		request := map[string]any{
			"id":      i,
			"method":  fmt.Sprintf("%s_subscribe", namespace),
			"version": "2.0",
			"params":  []any{"someSubscription", notificationCount, i},
		}
		if err := out.Encode(&request); err != nil {
			t.Fatalf("Could not create subscription: %v", err)
		}
	}

	timeout := time.After(30 * time.Second)
	subids := make(map[string]string, subCount)
	count := make(map[string]int, subCount)
	allReceived := func() bool {
		done := len(count) == subCount
		for _, c := range count {
			if c < notificationCount {
				done = false
			}
		}
		return done
	}
	for !allReceived() {
		select {
		case confirmation := <-successes: // subscription created
			subids[namespaces[confirmation.reqid]] = string(confirmation.subid)
		case notification := <-notifications:
			count[notification.ID]++
		case err := <-errors:
			t.Fatal(err)
		case <-timeout:
			for _, namespace := range namespaces {
				subid, found := subids[namespace]
				if !found {
					t.Errorf("subscription for %q not created", namespace)
					continue
				}
				if count, found := count[subid]; !found || count < notificationCount {
					t.Errorf("didn't receive all notifications (%d<%d) in time for namespace %q", count, notificationCount, namespace)
				}
			}
			t.Fatal("timed out")
		}
	}
}

// Every subscribe call of a batch must take effect, though they all add to the notifiers the
// batch shares.
func TestBatchSubscriptionsAllNotify(t *testing.T) {
	logger := log.New()
	server := NewServer(50, false /* traceRequests */, false /* debugSingleRequests */, true, logger, 100)
	if err := server.RegisterName("nftest", new(notificationTestService)); err != nil {
		t.Fatal(err)
	}
	clientConn, serverConn := net.Pipe()
	go server.ServeCodec(NewCodec(serverConn))
	defer server.Stop()

	const subs = 16
	batch := make([]map[string]any, subs)
	for i := range batch {
		batch[i] = map[string]any{"jsonrpc": "2.0", "id": i, "method": "nftest_subscribe", "params": []any{"someSubscription", 1, i}}
	}
	if err := json.NewEncoder(clientConn).Encode(batch); err != nil {
		t.Fatal(err)
	}
	if err := clientConn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	in := json.NewDecoder(clientConn)
	for notified := 0; notified < subs; {
		var msg json.RawMessage
		if err := in.Decode(&msg); err != nil {
			t.Fatalf("%d of %d subscriptions notified: %v", notified, subs, err)
		}
		if msg[0] != '[' {
			notified++
		}
	}
}

// This test checks that unsubscribing works.
func TestServerUnsubscribe(t *testing.T) {
	logger := log.New()
	p1, p2 := net.Pipe()
	defer p2.Close()

	// Start the server.
	server := newTestServer(logger)
	service := &notificationTestService{unsubscribed: make(chan string, 1)}
	if err := server.RegisterName("nftest2", service); err != nil {
		t.Fatal(err)
	}
	go server.ServeCodec(NewCodec(p1))

	// Subscribe.
	if err := p2.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := p2.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"nftest2_subscribe","params":["someSubscription",0,10]}`)); err != nil {
		t.Fatal(err)
	}

	// Handle received messages.
	var (
		resps         = make(chan subConfirmation)
		notifications = make(chan subscriptionResult)
		errors        = make(chan error, 1)
	)
	go waitForMessages(json.NewDecoder(p2), resps, notifications, errors)

	// Receive the subscription ID.
	var sub subConfirmation
	select {
	case sub = <-resps:
	case err := <-errors:
		t.Fatal(err)
	}

	// Unsubscribe and check that it is handled on the server side.
	if _, err := p2.Write([]byte(`{"jsonrpc":"2.0","method":"nftest2_unsubscribe","params":["` + sub.subid + `"]}`)); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case id := <-service.unsubscribed:
			if id != string(sub.subid) {
				t.Errorf("wrong subscription ID unsubscribed")
			}
			return
		case err := <-errors:
			t.Fatal(err)
		case <-notifications:
			// drop notifications
		}
	}
}

type subConfirmation struct {
	reqid int
	subid ID
}

// waitForMessages reads RPC messages from 'in' and dispatches them into the given channels.
// It stops if there is an error.
func waitForMessages(in *json.Decoder, successes chan subConfirmation, notifications chan subscriptionResult, errors chan error) {
	for {
		resp, notification, err := readAndValidateMessage(in)
		switch {
		case err != nil:
			errors <- err
			return
		case resp != nil:
			successes <- *resp
		default:
			notifications <- *notification
		}
	}
}

func readAndValidateMessage(in *json.Decoder) (*subConfirmation, *subscriptionResult, error) {
	var msg jsonrpcMessage
	if err := in.Decode(&msg); err != nil {
		return nil, nil, fmt.Errorf("decode error: %w", err)
	}
	switch {
	case msg.isNotification():
		var res subscriptionResult
		if err := json.Unmarshal(msg.Params, &res); err != nil {
			return nil, nil, fmt.Errorf("invalid subscription result: %w", err)
		}
		return nil, &res, nil
	case msg.isResponse():
		var c subConfirmation
		if msg.Error != nil {
			return nil, nil, msg.Error
		} else if err := json.Unmarshal(msg.Result, &c.subid); err != nil {
			return nil, nil, fmt.Errorf("invalid response: %w", err)
		} else if err := json.Unmarshal(msg.ID, &c.reqid); err != nil {
			return nil, nil, fmt.Errorf("invalid request id: %w", err)
		} else {
			return &c, nil, nil
		}
	default:
		return nil, nil, fmt.Errorf("unrecognized message: %v", msg)
	}
}

type streamedPayload struct{}

func (streamedPayload) MarshalFastJSONTo(w *jsonstream.Stream) error {
	w.WriteHex([]byte{0xab})
	return nil
}

// valueFastJSON has a value receiver, so a typed nil panics unless Notify sends it down the
// reflection path.
type valueFastJSON struct{ data []byte }

func (b valueFastJSON) MarshalFastJSONTo(w *jsonstream.Stream) error {
	w.WriteHex(b.data)
	return nil
}

// newActiveNotifier returns a notifier of subscription 0x9a whose ID the client already has.
func newActiveNotifier(conn jsonWriter, namespace string) *RemoteNotifier {
	n := newRemoteNotifier(&handler{conn: conn}, namespace)
	n.prefix = notificationPrefix(namespace, "0x9a")
	n.sub = &Subscription{ID: "0x9a"}
	n.activate()
	return n
}

type wireOnly struct{ v int }

func (w wireOnly) LocalValue() any { return w.v }

// A payload that carries a wire encoding reaches an in-process subscriber as the value it wraps.
func TestLocalNotifierDeliversLocalValue(t *testing.T) {
	resc, closec := make(chan any, 1), make(chan any)
	n := NewLocalNotifier("eth", resc, closec)
	sub := n.CreateSubscription()
	if err := n.Notify(sub.ID, wireOnly{v: 7}); err != nil {
		t.Fatal(err)
	}
	if got := <-resc; got != 7 {
		t.Fatalf("delivered %#v, want 7", got)
	}
}

// The notification is built around bytes that are already encoded, and must come out as the
// message json.Marshal made of them.
func TestNotificationMatchesMarshalledMessage(t *testing.T) {
	result := json.RawMessage(`[{"blockHash":"0x01","logs":[]},{"blockHash":"0x02","logs":[]}]`)
	params, err := json.Marshal(&subscriptionResult{ID: "0x9a", Result: result})
	if err != nil {
		t.Fatal(err)
	}
	for _, namespace := range []string{"eth", `quote"back\slash`} {
		want, err := json.Marshal(&jsonrpcMessage{Version: vsn, Method: namespace + notificationMethodSuffix, Params: params})
		if err != nil {
			t.Fatal(err)
		}
		w := &captureWriter{}
		n := newActiveNotifier(w, namespace)
		if err := n.Notify("0x9a", result); err != nil {
			t.Fatal(err)
		}
		if got := w.got; !bytes.Equal(got, want) {
			t.Fatalf("notification = %s, want %s", got, want)
		}
	}
}

// An activated notifier streams the whole notification: the prefix, the result and "}}".
// emptyStreamed writes nothing; a notification still carries a result, as a response does.
type emptyStreamed struct{}

func (emptyStreamed) MarshalFastJSONTo(*jsonstream.Stream) error { return nil }

func TestNotifyStreamsTheNotification(t *testing.T) {
	for payload, result := range map[any]string{streamedPayload{}: `"0xab"`, 7: `7`, (*valueFastJSON)(nil): `null`, &valueFastJSON{data: []byte{0xab}}: `"0xab"`, emptyStreamed{}: `null`, common.Hash{0xab}: `"0xab00000000000000000000000000000000000000000000000000000000000000"`} {
		w := &captureWriter{}
		n := newActiveNotifier(w, "eth")
		if err := n.Notify("0x9a", payload); err != nil {
			t.Fatal(err)
		}
		if want := string(notificationPrefix("eth", "0x9a")) + result + "}}"; string(w.got) != want {
			t.Fatalf("%T: notification = %s, want %s", payload, w.got, want)
		}
	}
}

// A pending-tx hash is sent to every subscriber, so it must not go through reflection:
// only the any box and the envelope's rawResponse box may allocate.
func TestNotifyHashSkipsReflection(t *testing.T) {
	n := newActiveNotifier(discardWriter{}, "eth")
	h := common.Hash{0xab}
	allocs := testing.AllocsPerRun(100, func() {
		if err := n.Notify("0x9a", h); err != nil {
			t.Fatal(err)
		}
	})
	if !race.Enabled && allocs > 2 { // the race detector allocates inside sync.Pool
		t.Fatalf("Notify(hash) allocates %.0f times, want at most 2", allocs)
	}
}

// captureWriter keeps a copy of what it is given: a notification's buffer is reused once the
// write returns.
type captureWriter struct{ got []byte }

func (w *captureWriter) WriteJSON(_ context.Context, v any) error {
	w.got = bytes.Clone(v.(rawResponse))
	return nil
}
func (*captureWriter) closed() <-chan any { return nil }
func (*captureWriter) remoteAddr() string { return "" }

type discardWriter struct{}

func (discardWriter) WriteJSON(context.Context, any) error { return nil }
func (discardWriter) closed() <-chan any                   { return nil }
func (discardWriter) remoteAddr() string                   { return "" }

type encodedPayload []byte

func (p encodedPayload) MarshalFastJSONTo(w *jsonstream.Stream) error {
	w.WriteRawBytes(p)
	return nil
}

// Every subscriber gets the same encoded result, so wrapping it for one subscriber must not
// allocate its size: at 2000 subscribers a block's receipts would be allocated 2000 times.
func TestNotifySendDoesNotAllocateResult(t *testing.T) {
	result := encodedPayload(`"` + strings.Repeat("x", 160*1024) + `"`)
	n := newActiveNotifier(discardWriter{}, "eth")
	send := func() {
		if err := n.Notify("0x9a", result); err != nil {
			t.Fatal(err)
		}
	}
	send()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	const runs = 100
	for range runs {
		send()
	}
	runtime.ReadMemStats(&m1)
	perSend := (m1.TotalAlloc - m0.TotalAlloc) / runs
	if !race.Enabled && perSend > uint64(len(result))/10 { // the race detector drops sync.Pool puts at random
		t.Fatalf("a send allocates %d bytes for a %d-byte result", perSend, len(result))
	}
}

const subscribeRequest = `{"jsonrpc":"2.0","id":1,"method":"nftest_subscribe","params":["someSubscription",0,0]}`

func serverCall(t *testing.T, server *Server) func(request string) *jsonrpcMessage {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	go server.ServeCodec(NewCodec(serverConn))
	t.Cleanup(server.Stop)
	if err := clientConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	in := json.NewDecoder(clientConn)
	return func(request string) *jsonrpcMessage {
		t.Helper()
		if _, err := clientConn.Write([]byte(request)); err != nil {
			t.Fatal(err)
		}
		var resp jsonrpcMessage
		if err := in.Decode(&resp); err != nil {
			t.Fatal(err)
		}
		return &resp
	}
}

func TestDefaultSubscriptionLimit(t *testing.T) {
	t.Parallel()
	call := serverCall(t, newTestServer(log.New()))
	for i := range rpccfg.DefaultSubscriptionLimit {
		if resp := call(subscribeRequest); resp.Error != nil {
			t.Fatalf("subscription %d rejected below the default limit: %v", i+1, resp.Error)
		}
	}
	resp := call(subscribeRequest)
	if resp.Error == nil || resp.Error.Code != ErrCodeServerOverloaded {
		t.Fatalf("subscription above the default limit returned %v, want overload error", resp.Error)
	}
}

// A connection holds at most the server's subscription limit; an unsubscribe frees a slot.
func TestSubscriptionLimit(t *testing.T) {
	t.Parallel()
	server := newTestServer(log.New())
	server.SetSubscriptionLimit(2)
	call := serverCall(t, server)

	first := call(subscribeRequest)
	if first.Error != nil {
		t.Fatalf("first subscription rejected: %v", first.Error)
	}
	if second := call(subscribeRequest); second.Error != nil {
		t.Fatalf("second subscription rejected: %v", second.Error)
	}
	third := call(subscribeRequest)
	if third.Error == nil {
		t.Fatal("third subscription accepted above the limit of 2")
	}
	if third.Error.Code != ErrCodeServerOverloaded {
		t.Fatalf("error code %d, want %d", third.Error.Code, ErrCodeServerOverloaded)
	}

	if resp := call(`{"jsonrpc":"2.0","id":2,"method":"nftest_unsubscribe","params":[` + string(first.Result) + `]}`); resp.Error != nil {
		t.Fatalf("unsubscribe failed: %v", resp.Error)
	}
	if again := call(subscribeRequest); again.Error != nil {
		t.Fatalf("subscription rejected after a slot was freed: %v", again.Error)
	}
}

// The subscribe calls of one batch count against the limit as the batch runs, before any of
// them is registered, so a batch cannot take the connection past it.
func TestSubscriptionLimitAppliesWithinBatch(t *testing.T) {
	t.Parallel()
	const limit = 3
	server := newTestServer(log.New())
	server.SetSubscriptionLimit(limit)
	clientConn, serverConn := net.Pipe()
	go server.ServeCodec(NewCodec(serverConn))
	defer server.Stop()
	if err := clientConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}

	batch := make([]map[string]any, limit+2)
	for i := range batch {
		batch[i] = map[string]any{"jsonrpc": "2.0", "id": i, "method": "nftest_subscribe", "params": []any{"someSubscription", 0, 0}}
	}
	if err := json.NewEncoder(clientConn).Encode(batch); err != nil {
		t.Fatal(err)
	}
	var answers []jsonrpcMessage
	if err := json.NewDecoder(clientConn).Decode(&answers); err != nil {
		t.Fatal(err)
	}
	if len(answers) != len(batch) {
		t.Fatalf("%d answers for %d calls", len(answers), len(batch))
	}
	for i, answer := range answers {
		if accepted := answer.Error == nil; accepted != (i < limit) {
			t.Errorf("call %d accepted: %v, want %v with limit %d", i, accepted, i < limit, limit)
		}
	}
}

// A subscribe call holds its slot while it runs, so a second request on the connection cannot
// take the connection past the limit while the first is still pending.
func TestSubscriptionLimitCountsPendingSubscribe(t *testing.T) {
	t.Parallel()
	server := newTestServer(log.New())
	server.SetSubscriptionLimit(1)
	service := &notificationTestService{gotHangSubscriptionReq: make(chan struct{}, 1), unblockHangSubscription: make(chan struct{})}
	if err := server.RegisterName("nftest2", service); err != nil {
		t.Fatal(err)
	}
	clientConn, serverConn := net.Pipe()
	go server.ServeCodec(NewCodec(serverConn))
	defer server.Stop()
	unblock := sync.OnceFunc(func() { close(service.unblockHangSubscription) })
	defer unblock()
	if err := clientConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	in := json.NewDecoder(clientConn)

	if _, err := clientConn.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"nftest2_subscribe","params":["hangSubscription",1]}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-service.gotHangSubscriptionReq:
	case <-time.After(10 * time.Second):
		t.Fatal("subscription callback did not start")
	}
	if _, err := clientConn.Write([]byte(`{"jsonrpc":"2.0","id":2,"method":"nftest2_subscribe","params":["someSubscription",0,0]}`)); err != nil {
		t.Fatal(err)
	}
	var second jsonrpcMessage
	if err := in.Decode(&second); err != nil {
		t.Fatal(err)
	}
	if string(second.ID) != "2" {
		t.Fatalf("answer to request %s arrived before the pending subscribe returned", second.ID)
	}
	if second.Error == nil || second.Error.Code != ErrCodeServerOverloaded {
		t.Fatalf("second subscription accepted while the first held the only slot: %v", second.Error)
	}

	unblock()
	for {
		var msg jsonrpcMessage
		if err := in.Decode(&msg); err != nil {
			t.Fatal(err)
		}
		if msg.isNotification() {
			continue
		}
		if msg.Error != nil || len(msg.Result) == 0 {
			t.Fatalf("pending subscription failed: %v", msg.Error)
		}
		return
	}
}

// A subscribe call that fails gives its slot back at once, so the later calls of the same
// batch can still take it.
func TestSubscriptionLimitFreesSlotOfFailedSubscribeWithinBatch(t *testing.T) {
	t.Parallel()
	server := newTestServer(log.New())
	server.SetSubscriptionLimit(1)
	clientConn, serverConn := net.Pipe()
	go server.ServeCodec(NewCodec(serverConn))
	defer server.Stop()
	if err := clientConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}

	batch := `[{"jsonrpc":"2.0","id":1,"method":"nftest_subscribe","params":["failingSubscription"]},` +
		`{"jsonrpc":"2.0","id":2,"method":"nftest_subscribe","params":["someSubscription",0,0]}]`
	if _, err := clientConn.Write([]byte(batch)); err != nil {
		t.Fatal(err)
	}
	var answers []jsonrpcMessage
	if err := json.NewDecoder(clientConn).Decode(&answers); err != nil {
		t.Fatal(err)
	}
	if len(answers) != 2 {
		t.Fatalf("%d answers for 2 calls", len(answers))
	}
	if answers[0].Error == nil {
		t.Fatal("failingSubscription did not fail")
	}
	if answers[1].Error != nil {
		t.Fatalf("subscription after a failed one in the same batch rejected: %v", answers[1].Error)
	}
}

// eventsService sends count notifications to each subscriber and counts those Notify took.
type eventsService struct {
	count    int
	padding  string // sent with each event
	coalesce bool
	notified atomic.Int64
	ended    atomic.Bool
}

func (s *eventsService) Events(ctx context.Context) (*Subscription, error) {
	notifier, supported := NotifierFromContext(ctx)
	if !supported {
		return nil, ErrNotificationsUnsupported
	}
	sub := notifier.CreateSubscription()
	send := func() {
		for i := range s.count {
			var event any = i
			if s.padding != "" {
				event = s.padding
			}
			if notifier.Notify(sub.ID, event) != nil {
				return
			}
			s.notified.Add(1)
		}
	}
	go func() {
		defer s.ended.Store(true)
		if s.coalesce {
			_ = CoalesceNotifications(notifier, send)
		} else {
			send()
		}
	}()
	return sub, nil
}

func serveEvents(ctx context.Context, t *testing.T, count int, coalesce bool, wrap func(net.Conn) Conn) (*eventsService, net.Conn) {
	service, _, conn := serveEventsOn(ctx, t, count, coalesce, func(c net.Conn) ServerCodec { return NewCodec(wrap(c)) })
	return service, conn
}

func serveEventsOn(ctx context.Context, t *testing.T, count int, coalesce bool, newCodec func(net.Conn) ServerCodec) (*eventsService, *Server, net.Conn) {
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	server := newTestServer(logger)
	service := &eventsService{count: count, coalesce: coalesce}
	require.NoError(t, server.RegisterName("events", service))
	clientConn, serverConn := net.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		server.ServeCodecWithContext(ctx, newCodec(serverConn))
	}()
	t.Cleanup(func() {
		clientConn.Close()
		<-served
	})
	return service, server, clientConn
}

const (
	subscribeEvents = `{"jsonrpc":"2.0","id":1,"method":"events_subscribe","params":["events"]}`
	sleepOneMinute  = `{"jsonrpc":"2.0","id":2,"method":"test_sleep","params":[60000000000]}`
)

// Until the client has its subscription ID, events must wait at their source, whose queue is
// bounded, and not pile up in the notifier.
func TestNotifyWaitsForSubscriptionAnswer(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		request  string
		coalesce bool
	}{
		"client does not read the answer":          {request: subscribeEvents, coalesce: true},
		"slow call in the same batch":              {request: "[" + subscribeEvents + "," + sleepOneMinute + "]", coalesce: true},
		"slow call, notifications sent one by one": {request: "[" + subscribeEvents + "," + sleepOneMinute + "]"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				const count = 100
				service, conn := serveEvents(t.Context(), t, count, test.coalesce, func(c net.Conn) Conn { return c })
				_, err := conn.Write([]byte(test.request))
				require.NoError(t, err)

				synctest.Wait()
				require.Zero(t, service.notified.Load(), "notifications accepted before the subscription was answered")

				in := json.NewDecoder(conn)
				var answer json.RawMessage
				require.NoError(t, in.Decode(&answer))
				answers, _, err := parseMessage(answer, 0)
				require.NoError(t, err)
				require.Equal(t, "1", string(answers[0].ID))
				var id string
				require.NoError(t, json.Unmarshal(answers[0].Result, &id))
				require.NotEmpty(t, id)
				for i := range count {
					_, event, err := readAndValidateMessage(in)
					require.NoError(t, err)
					require.NotNil(t, event)
					require.Equal(t, id, event.ID)
					require.Equal(t, fmt.Sprint(i), string(event.Result))
				}
			})
		})
	}
}

// slowBatchCodec gives other writers time to go before a batch answer.
type slowBatchCodec struct{ ServerCodec }

func (c slowBatchCodec) WriteJSON(ctx context.Context, v any) error {
	if _, ok := v.(rawBatch); ok {
		time.Sleep(time.Second)
	}
	return c.ServerCodec.WriteJSON(ctx, v)
}

func TestNotifyWaitsUntilTheBatchAnswerIsWritten(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, _, conn := serveEventsOn(t.Context(), t, 1, false, func(c net.Conn) ServerCodec { return slowBatchCodec{NewCodec(c)} })
		_, err := conn.Write([]byte("[" + subscribeEvents + "]"))
		require.NoError(t, err)
		in := json.NewDecoder(conn)
		var answers []jsonrpcMessage
		require.NoError(t, in.Decode(&answers), "the event came before the answer")
		_, event, err := readAndValidateMessage(in)
		require.NoError(t, err)
		require.NotNil(t, event)
	})
}

// Events that wait for their subscription's answer must not hold back other answers on the connection.
func TestWaitingNotificationsDoNotHoldOtherAnswers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, conn := serveEvents(t.Context(), t, 1, true, func(c net.Conn) Conn { return &heldConn{Conn: c} })
		_, err := conn.Write([]byte("[" + subscribeEvents + "," + sleepOneMinute + "]"))
		require.NoError(t, err)
		synctest.Wait()

		_, err = conn.Write([]byte(`{"jsonrpc":"2.0","id":3,"method":"rpc_modules"}`))
		require.NoError(t, err)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
		var msg jsonrpcMessage
		require.NoError(t, json.NewDecoder(conn).Decode(&msg))
		require.Equal(t, "3", string(msg.ID))
	})
}

// A client that misses a notification must not stay connected and wait for events that never come.
func TestFailedNotificationClosesTheConnection(t *testing.T) {
	t.Parallel()
	held := func(c net.Conn) Conn { return &heldConn{Conn: c} }
	for name, test := range map[string]struct {
		size     int
		coalesce bool
		wrap     func(net.Conn) Conn
	}{
		"held until the last flush": {size: 100, coalesce: true, wrap: held},
		"too large to hold":         {size: heldWriteLimit, coalesce: true, wrap: held},
		"sent alone":                {size: 100, wrap: held},
		"plain codec":               {size: 100, wrap: func(c net.Conn) Conn { return c }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				service, conn := serveEvents(t.Context(), t, 1, test.coalesce, test.wrap)
				service.padding = strings.Repeat("x", test.size)
				_, err := conn.Write([]byte(subscribeEvents))
				require.NoError(t, err)
				answer, _, err := readAndValidateMessage(json.NewDecoder(conn))
				require.NoError(t, err)
				require.NotNil(t, answer)

				require.NoError(t, conn.SetReadDeadline(time.Now().Add(defaultWriteTimeout+2*time.Second)))
				time.Sleep(defaultWriteTimeout + time.Second)
				require.True(t, service.ended.Load())
				_, err = io.ReadAll(conn)
				require.NoError(t, err, "the connection is still open")
			})
		})
	}
}

// failingDeadlineConn fails the setDeadlines-th deadline set after it is armed.
type failingDeadlineConn struct {
	net.Conn
	armed        atomic.Bool
	setDeadlines atomic.Int64
}

func (c *failingDeadlineConn) SetWriteDeadline(deadline time.Time) error {
	if c.armed.Load() && c.setDeadlines.Add(-1) == 0 {
		return errors.New("cannot set the deadline")
	}
	return c.Conn.SetWriteDeadline(deadline)
}

func TestFailedWriteDeadlineClosesTheConnection(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		coalesce bool
		failAt   int64
	}{
		"last flush": {coalesce: true, failAt: 2}, // the first one is set when the notification is held
		"sent alone": {failAt: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				failing := &failingDeadlineConn{}
				failing.setDeadlines.Store(test.failAt)
				_, conn := serveEvents(t.Context(), t, 1, test.coalesce, func(c net.Conn) Conn {
					failing.Conn = c
					return &heldConn{Conn: failing}
				})
				_, err := conn.Write([]byte(subscribeEvents))
				require.NoError(t, err)
				synctest.Wait()
				failing.armed.Store(true)
				require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
				answer, _, err := readAndValidateMessage(json.NewDecoder(conn))
				require.NoError(t, err)
				require.NotNil(t, answer)

				_, err = io.ReadAll(conn)
				require.NoError(t, err, "the connection is still open")
			})
		})
	}
}

// The connection can outlive the context it was served with, and its client still gets the answer.
func TestCanceledContextDoesNotEndAnAnsweredSubscription(t *testing.T) {
	t.Parallel()
	for name, coalesce := range map[string]bool{"coalesced": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				_, conn := serveEvents(ctx, t, 1, coalesce, func(c net.Conn) Conn { return c })
				_, err := conn.Write([]byte("[" + subscribeEvents + "," + sleepOneMinute + "]"))
				require.NoError(t, err)
				synctest.Wait()
				cancel()
				synctest.Wait()

				in := json.NewDecoder(conn)
				var answers []jsonrpcMessage
				require.NoError(t, in.Decode(&answers))
				require.Equal(t, "1", string(answers[0].ID))
				require.Nil(t, answers[0].Error)
				require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
				_, event, err := readAndValidateMessage(in)
				require.NoError(t, err)
				require.NotNil(t, event)
			})
		})
	}
}

func TestDisconnectReleasesWaitingNotifications(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct{ coalesce, contextEnded bool }{
		"coalesced":                   {coalesce: true},
		"one by one":                  {},
		"after the context has ended": {contextEnded: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				service, conn := serveEvents(ctx, t, 1, test.coalesce, func(c net.Conn) Conn { return c })
				_, err := conn.Write([]byte("[" + subscribeEvents + "," + sleepOneMinute + "]"))
				require.NoError(t, err)
				if test.contextEnded {
					synctest.Wait()
					cancel()
				}
				synctest.Wait()
				require.False(t, service.ended.Load())

				conn.Close()
				synctest.Wait()
				require.True(t, service.ended.Load(), "the sender still waits for the slow call")
				require.Zero(t, service.notified.Load())
			})
		})
	}
}

func TestServerStopReleasesWaitingNotificationsAfterCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		service, server, conn := serveEventsOn(ctx, t, 1, false, func(c net.Conn) ServerCodec { return NewCodec(c) })
		_, err := conn.Write([]byte("[" + subscribeEvents + "," + sleepOneMinute + "]"))
		require.NoError(t, err)
		synctest.Wait()
		cancel()
		synctest.Wait()
		require.False(t, service.ended.Load())

		server.Stop()
		synctest.Wait()
		require.True(t, service.ended.Load(), "the sender still waits for the slow call")
		require.Zero(t, service.notified.Load())
	})
}

// Other calls share the connection, so a call that has no time left to be sent must not close it.
func TestExpiredCallKeepsTheConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		logger := log.New()
		logger.SetHandler(log.DiscardHandler())
		server := newTestServer(logger)
		client := DialInProc(server, logger)
		defer client.Close()
		inFlight := make(chan error, 1)
		go func() { inFlight <- client.CallContext(t.Context(), nil, "test_sleep", 2*time.Second) }()
		synctest.Wait()

		expired, cancel := context.WithDeadline(t.Context(), time.Now())
		defer cancel()
		for range 100 { // the client can also see the deadline before it writes
			require.ErrorIs(t, client.CallContext(expired, nil, "test_sleep", time.Duration(0)), context.DeadlineExceeded)
		}
		require.NoError(t, client.CallContext(t.Context(), nil, "test_sleep", time.Duration(0)))
		require.NoError(t, <-inFlight)
	})
}

type closeCountingConn struct {
	net.Conn
	closes atomic.Int64
}

func (c *closeCountingConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

func TestFailedWriteClosesTheCodecOnce(t *testing.T) {
	t.Parallel()
	client, server := net.Pipe()
	client.Close()
	conn := &closeCountingConn{Conn: server}
	codec := NewCodec(conn)
	require.Error(t, codec.WriteJSON(t.Context(), rawResponse("1")))
	select {
	case <-codec.closed():
	default:
		t.Error("the codec is still open")
	}
	codec.Close()
	require.EqualValues(t, 1, conn.closes.Load())
}

func TestFailedWebsocketWriteDeadlineClosesTheConnection(t *testing.T) {
	t.Parallel()
	writeErr := make(chan error, 1)
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			writeErr <- err
			return
		}
		failing := &failingDeadlineConn{}
		failing.setDeadlines.Store(1)
		failing.armed.Store(true)
		codec := newWebsocketCodec(conn, &heldConn{Conn: failing}, nil, wsMessageSizeLimit, "", nil, "")
		writeErr <- codec.WriteJSON(r.Context(), rawResponse("1"))
		<-r.Context().Done()
	}))
	defer httpServer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http"), nil) //nolint:bodyclose
	require.NoError(t, err)
	defer conn.CloseNow() //nolint:errcheck
	require.ErrorContains(t, <-writeErr, "cannot set the deadline")
	_, _, err = conn.Read(ctx)
	require.Error(t, err)
	require.NoError(t, ctx.Err(), "the connection is still open")
}
