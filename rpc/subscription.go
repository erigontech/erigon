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
	"container/list"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/pool"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

var (
	// ErrNotificationsUnsupported is returned when the connection doesn't support notifications
	ErrNotificationsUnsupported = errors.New("notifications not supported")
	// ErrSubscriptionNotFound is returned when the notification for the given id is not found
	ErrSubscriptionNotFound = errors.New("subscription not found")
	// ErrFilterNotFound is returned when the filter for the given id is not found
	ErrFilterNotFound = errors.New("filter not found")
)

var globalGen = randomIDGenerator()

// ID defines a pseudo random number that is used to identify RPC subscriptions.
type ID string

// NewID returns a new, random ID.
func NewID() ID {
	return globalGen()
}

// randomIDGenerator returns a function that generates cryptographically-strong random IDs.
// We avoid math/rand and time-based seeds to prevent predictable sequences.
// If crypto/rand fails, we propagate the error by panicking to avoid producing weak IDs.
func randomIDGenerator() func() ID {
	return func() ID {
		id := make([]byte, 16)
		if _, err := crand.Read(id); err != nil {
			panic("crypto/rand failure generating subscription ID: " + err.Error())
		}
		return encodeID(id)
	}
}

func encodeID(b []byte) ID {
	id := hex.EncodeToString(b)
	id = strings.TrimLeft(id, "0")
	if id == "" {
		id = "0" // ID's are RPC quantities, no leading zero's and 0 is 0x0.
	}
	return ID("0x" + id)
}

type notifierKey struct{}

// NotifierFromContext returns the Notifier value stored in ctx, if any.
func NotifierFromContext(ctx context.Context) (Notifier, bool) {
	n, ok := ctx.Value(notifierKey{}).(Notifier)
	return n, ok
}

func ContextWithNotifier(ctx context.Context, n Notifier) context.Context {
	return context.WithValue(ctx, notifierKey{}, n)
}

// Notifier is used by Server callbacks to send notifications.
type Notifier interface {
	CreateSubscription() *Subscription
	Notify(id ID, data any) error
	Closed() <-chan any
}

// coalescingConn is a connection that can send several messages in one socket write.
type coalescingConn interface {
	coalesce(send func()) error
	writeJSONHeld(ctx context.Context, v any) error
}

// CoalesceNotifications runs send so the notifications it sends leave the socket together.
func CoalesceNotifications(n Notifier, send func()) error {
	if rn, ok := n.(*RemoteNotifier); ok {
		if c, ok := rn.h.conn.(coalescingConn); ok {
			rn.setCoalescing(true)
			defer rn.setCoalescing(false)
			return c.coalesce(send)
		}
	}
	send()
	return nil
}

type LocalNotifier struct {
	idgen     func() ID
	namespace string
	resc      chan<- any
	closec    <-chan any
	sub       *Subscription
}

func NewLocalNotifier(namespace string, resc chan<- any, closec <-chan any) *LocalNotifier {
	return &LocalNotifier{
		idgen:     randomIDGenerator(),
		namespace: namespace,
		resc:      resc,
		closec:    closec,
	}
}

func (n *LocalNotifier) CreateSubscription() *Subscription {
	if n.sub != nil {
		panic("can't create multiple subscriptions with LocalNotifier")
	}

	n.sub = &Subscription{
		ID:        n.idgen(),
		namespace: n.namespace,
		err:       make(chan error, 1),
	}

	return n.sub
}

// localValuer is a notification that carries its wire encoding; an in-process subscriber gets
// the value it wraps instead.
type localValuer interface{ LocalValue() any }

func (n *LocalNotifier) Notify(id ID, data any) error {
	if lv, ok := data.(localValuer); ok {
		data = lv.LocalValue()
	}
	if n.sub == nil {
		panic("can't Notify before subscription is created")
	} else if n.sub.ID != id {
		panic("Notify with wrong ID")
	}

	select {
	case <-n.closec:
		return errDead
	case n.resc <- data:
		return nil
	}
}

func (n *LocalNotifier) Closed() <-chan any {
	return n.closec
}

// RemoteNotifier is tied to a RPC connection that supports subscriptions.
type RemoteNotifier struct {
	h         *handler
	namespace string
	prefix    []byte // the notification up to its result

	mu           sync.Mutex
	sub          *Subscription
	buffer       []json.RawMessage
	callReturned bool
	activated    bool
	coalescing   bool // Notify runs inside CoalesceNotifications
}

func (n *RemoteNotifier) setCoalescing(coalescing bool) {
	n.mu.Lock()
	n.coalescing = coalescing
	n.mu.Unlock()
}

// CreateSubscription returns a new subscription that is coupled to the
// RPC connection. By default subscriptions are inactive and notifications
// are dropped until the subscription is marked as active. This is done
// by the RPC server after the subscription ID is send to the client.
func (n *RemoteNotifier) CreateSubscription() *Subscription {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.sub != nil {
		panic("can't create multiple subscriptions with RemoteNotifier")
	} else if n.callReturned {
		panic("can't create subscription after subscribe call has returned")
	}
	n.sub = &Subscription{ID: n.h.idgen(), namespace: n.namespace, err: make(chan error, 1)}
	n.prefix = notificationPrefix(n.namespace, n.sub.ID)
	return n.sub
}

// Notify sends a notification to the client with the given data as payload.
// If an error occurs the RPC connection is closed and the error is returned.
func (n *RemoteNotifier) Notify(id ID, data any) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.sub == nil {
		panic("can't Notify before subscription is created")
	} else if n.sub.ID != id {
		panic("Notify with wrong ID")
	}
	// The whole notification is encoded into one pooled stream: a result of its own would be
	// allocated and copied once per subscriber.
	s := jsonstream.Get(nil)
	defer jsonstream.Put(s)
	s.WriteRawBytes(n.prefix)
	if err := writeNotificationResult(s, data); err != nil {
		return err
	}
	if len(s.Buffer()) == len(n.prefix) {
		s.WriteNil() // a notification carries a result even when the marshaller wrote none, as a response does
	}
	if !n.activated {
		n.buffer = append(n.buffer, bytes.Clone(s.Buffer()[len(n.prefix):]))
		return nil
	}
	s.WriteRaw("}}")
	if c, ok := n.h.conn.(coalescingConn); ok && n.coalescing {
		return c.writeJSONHeld(context.Background(), rawResponse(s.Buffer()))
	}
	return n.h.conn.WriteJSON(context.Background(), rawResponse(s.Buffer()))
}

func writeNotificationResult(s *jsonstream.Stream, data any) error {
	if fm, ok := data.(jsonstream.Marshaler); ok && !isNilPointer(data) {
		if err := fm.MarshalFastJSONTo(s); err != nil {
			return err
		}
		return s.Err()
	}
	if h, ok := data.(common.Hash); ok { // pending-tx hashes, sent to every subscriber
		s.WriteHex(h[:])
		return s.Err()
	}
	enc, err := json.Marshal(data)
	if err != nil {
		return err
	}
	s.WriteRawBytes(enc)
	return nil
}

// Closed returns a channel that is closed when the RPC connection is closed.
//
// Deprecated: use subscription error channel
func (n *RemoteNotifier) Closed() <-chan any {
	return n.h.conn.closed()
}

// takeSubscription returns the subscription (if one has been created). No subscription can
// be created after this call.
func (n *RemoteNotifier) takeSubscription() *Subscription {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.callReturned = true
	return n.sub
}

// activate is called after the subscription ID was sent to client. Notifications are
// buffered before activation. This prevents notifications being sent to the client before
// the subscription ID is sent to the client.
func (n *RemoteNotifier) activate() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Set first: after a failed flush, later notifications must reach the writer and fail, not buffer.
	n.activated = true
	buffer := n.buffer
	n.buffer = nil
	for _, data := range buffer {
		if err := n.send(data); err != nil {
			return err
		}
	}
	return nil
}

func (n *RemoteNotifier) send(data json.RawMessage) error {
	// A pooled buffer, not a fresh one: every subscriber of an event gets the same result, and a
	// buffer per send would allocate its size once per subscriber.
	buf := pool.GetBuffer()
	defer pool.PutBuffer(buf)
	buf.Write(n.prefix)
	buf.Write(data)
	buf.WriteString("}}")
	return n.h.conn.WriteJSON(context.Background(), rawResponse(buf.Bytes()))
}

// notificationPrefix is the part of a notification before its result, fixed for a subscription.
func notificationPrefix(namespace string, id ID) []byte {
	method, _ := json.Marshal(namespace + notificationMethodSuffix) //nolint:errchkjson
	quotedID, _ := json.Marshal(string(id))                         //nolint:errchkjson
	return slices.Concat([]byte(`{"jsonrpc":"`+vsn+`","method":`), method, []byte(`,"params":{"subscription":`),
		quotedID, []byte(`,"result":`))
}

// A Subscription is created by a notifier and tied to that notifier. The client can use
// this subscription to wait for an unsubscribe request for the client, see Err().
type Subscription struct {
	ID        ID
	namespace string
	err       chan error // closed on unsubscribe
}

// Err returns a channel that is closed when the client send an unsubscribe request.
func (s *Subscription) Err() <-chan error {
	return s.err
}

// MarshalJSON marshals a subscription as its ID.
func (s *Subscription) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.ID)
}

// ClientSubscription is a subscription established through the Client's Subscribe or
// EthSubscribe methods.
type ClientSubscription struct {
	client    *Client
	etype     reflect.Type
	channel   reflect.Value
	namespace string
	subid     string
	in        chan json.RawMessage

	quitOnce sync.Once     // ensures quit is closed once
	quit     chan struct{} // quit is closed when the subscription exits
	errOnce  sync.Once     // ensures err is closed once
	err      chan error
}

func newClientSubscription(c *Client, namespace string, channel reflect.Value) *ClientSubscription {
	sub := &ClientSubscription{
		client:    c,
		namespace: namespace,
		etype:     channel.Type().Elem(),
		channel:   channel,
		quit:      make(chan struct{}),
		err:       make(chan error, 1),
		in:        make(chan json.RawMessage),
	}
	return sub
}

// Err returns the subscription error channel. The intended use of Err is to schedule
// resubscription when the client connection is closed unexpectedly.
//
// The error channel receives a value when the subscription has ended due
// to an error. The received error is nil if Close has been called
// on the underlying client and no other error has occurred.
//
// The error channel is closed when Unsubscribe is called on the subscription.
func (sub *ClientSubscription) Err() <-chan error {
	return sub.err
}

// Unsubscribe unsubscribes the notification and closes the error channel.
// It can safely be called more than once.
func (sub *ClientSubscription) Unsubscribe() {
	sub.quitWithError(true, nil)
	sub.errOnce.Do(func() { close(sub.err) })
}

func (sub *ClientSubscription) quitWithError(unsubscribeServer bool, err error) {
	sub.quitOnce.Do(func() {
		// The dispatch loop won't be able to execute the unsubscribe call
		// if it is blocked on deliver. Close sub.quit first because it
		// unblocks deliver.
		close(sub.quit)
		if unsubscribeServer {
			if err := sub.requestUnsubscribe(); err != nil {
				sub.client.logger.Trace("RPC client failed to unsubscribe", "err", err)
			}
		}
		if err != nil {
			if errors.Is(err, ErrClientQuit) {
				err = nil // Adhere to subscription semantics.
			}
			sub.err <- err
		}
	})
}

func (sub *ClientSubscription) deliver(result json.RawMessage) (ok bool) {
	select {
	case sub.in <- result:
		return true
	case <-sub.quit:
		return false
	}
}

func (sub *ClientSubscription) start() {
	sub.quitWithError(sub.forward())
}

func (sub *ClientSubscription) forward() (unsubscribeServer bool, err error) {
	cases := []reflect.SelectCase{
		{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(sub.quit)},
		{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(sub.in)},
		{Dir: reflect.SelectSend, Chan: sub.channel},
	}
	buffer := list.New()
	defer buffer.Init()
	for {
		var chosen int
		var recv reflect.Value
		if buffer.Len() == 0 {
			// Idle, omit send case.
			chosen, recv, _ = reflect.Select(cases[:2])
		} else {
			// Non-empty buffer, send the first queued item.
			cases[2].Send = reflect.ValueOf(buffer.Front().Value)
			chosen, recv, _ = reflect.Select(cases)
		}

		switch chosen {
		case 0: // <-sub.quit
			return false, nil
		case 1: // <-sub.in
			val, err := sub.unmarshal(recv.Interface().(json.RawMessage))
			if err != nil {
				return true, err
			}
			if buffer.Len() == maxClientSubscriptionBuffer {
				return true, ErrSubscriptionQueueOverflow
			}
			buffer.PushBack(val)
		case 2: // sub.channel<-
			cases[2].Send = reflect.Value{} // Don't hold onto the value.
			buffer.Remove(buffer.Front())
		}
	}
}

func (sub *ClientSubscription) unmarshal(result json.RawMessage) (any, error) {
	val := reflect.New(sub.etype)
	err := json.Unmarshal(result, val.Interface())
	return val.Elem().Interface(), err
}

func (sub *ClientSubscription) requestUnsubscribe() error {
	var result any
	return sub.client.Call(&result, sub.namespace+unsubscribeMethodSuffix, sub.subid)
}
