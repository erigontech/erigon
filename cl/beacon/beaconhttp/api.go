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

package beaconhttp

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/ssz"
)

var (
	_ error = EndpointError{}
	_ error = (*EndpointError)(nil)
)

type EndpointError struct {
	Code        int      `json:"code"`
	Message     string   `json:"message"`
	Stacktraces []string `json:"stacktraces,omitempty"`

	err error
}

var (
	ErrorCantFindBeaconState = errors.New("could not find beacon state")
	ErrorSszNotSupported     = errors.New("this endpoint does not support SSZ response")
)

func WrapEndpointError(err error) *EndpointError {
	// Handlers build these with NewEndpointError, so the pointer form is the one that carries a
	// deliberate code; matching only the value form would silently turn it into a 500.
	if byPointer, ok := errors.AsType[*EndpointError](err); ok {
		return byPointer
	}
	byValue := EndpointError{}
	if errors.As(err, &byValue) {
		return &byValue
	}
	if errors.Is(err, fork_graph.ErrStateNotFound) {
		return NewEndpointError(http.StatusNotFound, ErrorCantFindBeaconState)
	}
	// A node without a head state is transiently unavailable, not faulty.
	if errors.Is(err, synced_data.ErrNotSynced) {
		return NewEndpointError(http.StatusServiceUnavailable, err)
	}
	return NewEndpointError(http.StatusInternalServerError, err)
}

func NewEndpointError(code int, err error) *EndpointError {
	// TODO: consider adding stack traces/debug mode ?
	// b := make([]byte, 2048)
	// n := runtime.Stack(b, false)
	// s := string(b[:n])
	message := err.Error()
	if inner, ok := errors.AsType[*EndpointError](err); ok {
		message = inner.Message // re-wrapping keeps the message without the inner "Code N:" prefix
	}
	return &EndpointError{
		Code:    code,
		Message: message,
		//	Stacktraces: []string{s}
		err: err,
	}
}

func (e EndpointError) Error() string {
	return fmt.Sprintf("Code %d: %s", e.Code, e.Message)
}

func (e EndpointError) Unwrap() error {
	return e.err
}

func (e *EndpointError) WriteTo(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.Code)
	encErr := json.NewEncoder(w).Encode(e)
	if encErr != nil {
		log.Error("beaconapi failed to write json error", "err", encErr)
	}
}

type EndpointHandler[T any] interface {
	Handle(w http.ResponseWriter, r *http.Request) (T, error)
}

type EndpointHandlerFunc[T any] func(w http.ResponseWriter, r *http.Request) (T, error)

func (e EndpointHandlerFunc[T]) Handle(w http.ResponseWriter, r *http.Request) (T, error) {
	return e(w, r)
}

func HandleEndpointFunc[T any](h EndpointHandlerFunc[T]) http.HandlerFunc {
	return HandleEndpoint[T](h)
}

func HandleEndpoint[T any](h EndpointHandler[T]) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ans, err := h.Handle(w, r)
		if err != nil {
			var endpointError *EndpointError
			if !errors.As(err, &endpointError) {
				// Wrap the error in an EndpointError otherwise
				endpointError = WrapEndpointError(err)
			}

			// Write the endpoint error to the response writer
			if endpointError != nil {
				endpointError.WriteTo(w)
			} else {
				// Failsafe: If the error is nil, write a generic 500 error
				NewEndpointError(http.StatusInternalServerError, errors.New("internal server error")).WriteTo(w)
			}
			return
		}
		// TODO: potentially add a context option to buffer these
		contentType := r.Header.Get("Accept")

		// early return for event stream
		if slices.Contains(w.Header().Values("Content-Type"), "text/event-stream") {
			return
		}
		beaconResponse, _ := any(ans).(*BeaconResponse)
		if beaconResponse != nil {
			for key, value := range beaconResponse.Headers() {
				w.Header().Set(key, value)
			}
			// If the JSON body includes "version", also expose it via the standard header.
			// Many consumers rely on this header for fork-specific types.
			if beaconResponse.Version != nil && w.Header().Get("Eth-Consensus-Version") == "" {
				w.Header().Set("Eth-Consensus-Version", beaconResponse.Version.String())
			}
			if beaconResponse.noContent {
				statusCode := beaconResponse.statusCode
				if statusCode == 0 {
					statusCode = http.StatusNoContent
				}
				w.WriteHeader(statusCode)
				return
			}
		}
		switch responseEncodingForAccept(contentType, supportsSSZ(ans)) {
		case responseEncodingJSON:
			if !isNil(ans) {
				w.Header().Set("Content-Type", "application/json")
				var err error
				if beaconResponse != nil {
					err = beaconResponse.encodeJSON(w)
				} else {
					err = json.NewEncoder(w).Encode(ans)
				}
				if err != nil {
					// this error is fatal, log to console
					log.Error("beaconapi failed to encode json", "type", reflect.TypeOf(ans), "err", err)
				}
			} else {
				w.WriteHeader(200)
			}
		case responseEncodingSSZ:
			if !supportsSSZ(ans) {
				NewEndpointError(http.StatusBadRequest, ErrorSszNotSupported).WriteTo(w)
				return
			}
			sizeMarshaller, ok := any(ans).(ssz.Marshaler)
			if !ok {
				NewEndpointError(http.StatusBadRequest, ErrorSszNotSupported).WriteTo(w)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			if res, ok := any(ans).(*BeaconResponse); ok {
				if st, ok := res.Data.(*state.CachingBeaconState); ok && writeStateSSZ(w, st) {
					return
				}
			}
			// Other SSZ responses still use the buffered encoder.
			encoded, err := sizeMarshaller.EncodeSSZ(nil)
			if err != nil {
				WrapEndpointError(err).WriteTo(w)
				return
			}
			if _, err := w.Write(encoded); err != nil {
				log.Debug("beaconapi failed to write ssz response", "err", err)
			}
		case responseEncodingEventStream:
			return
		default:
			NewEndpointError(http.StatusNotAcceptable, errors.New("content type must include application/json, application/octet-stream, or text/event-stream, got "+contentType)).WriteTo(w)
		}
	}
}

type stateSSZ struct {
	bytes.Buffer
	split      int
	validators *solid.ValidatorSet
}

func (s *stateSSZ) WriteValidators(v *solid.ValidatorSet) error {
	s.split, s.validators = s.Len(), v
	return nil
}

func (s *stateSSZ) prepare(st *state.CachingBeaconState) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			log.Debug("beaconapi failed to prepare SSZ state", "panic", r)
			ok = false
		}
	}()
	s.Grow(st.EncodingSizeSSZ() - st.Validators().EncodingSizeSSZ())
	if err := st.EncodeSSZTo(s); err != nil {
		log.Debug("beaconapi failed to prepare SSZ state", "err", err)
		return false
	}
	return s.validators != nil
}

func writeStateSSZ(w http.ResponseWriter, st *state.CachingBeaconState) bool {
	var s stateSSZ
	if !s.prepare(st) {
		return false
	}
	w.Header().Set("Content-Length", strconv.Itoa(s.Len()+s.validators.EncodingSizeSSZ()))
	bw := bufio.NewWriterSize(w, 256*1024)
	data := s.Bytes()
	_, err := bw.Write(data[:s.split])
	if err == nil {
		err = s.validators.EncodeSSZTo(bw)
	}
	if err == nil {
		_, err = bw.Write(data[s.split:])
	}
	if err == nil {
		err = bw.Flush()
	}
	if err != nil {
		log.Debug("beaconapi failed to write ssz response", "err", err)
	}
	return true
}

// WillEncodeSSZ reports whether the given Accept header will cause
// HandleEndpoint to use SSZ encoding. Mirrors the switch priority above.
func WillEncodeSSZ(accept string) bool {
	return responseEncodingForAccept(accept, true) == responseEncodingSSZ
}

func AcceptsJSON(accept string) bool {
	if accept == "" {
		return true
	}
	for _, mediaRange := range []string{"application/json", "application/*", "*/*"} {
		if q, ok := acceptQuality(accept, mediaRange); ok {
			return q > 0
		}
	}
	htmlQ, _ := acceptQuality(accept, "text/html")
	return htmlQ > 0
}

type responseEncoding int

const (
	responseEncodingUnsupported responseEncoding = iota
	responseEncodingJSON
	responseEncodingSSZ
	responseEncodingEventStream
)

func responseEncodingForAccept(accept string, sszSupported bool) responseEncoding {
	if accept == "" {
		return responseEncodingJSON
	}

	jsonQ, jsonOK := acceptQuality(accept, "application/json")
	htmlQ, htmlOK := acceptQuality(accept, "text/html")
	anyQ, anyOK := acceptQuality(accept, "*/*")
	sszQ, sszOK := acceptQuality(accept, "application/octet-stream")
	eventQ, eventOK := acceptQuality(accept, "text/event-stream")

	hasExplicitJSON := (jsonOK && jsonQ > 0) || (htmlOK && htmlQ > 0)
	explicitJSONQ := max(jsonQ, htmlQ)

	if sszSupported && sszOK && sszQ > 0 {
		switch {
		case !jsonOK && !htmlOK && !anyOK:
			return responseEncodingSSZ
		case hasExplicitJSON && sszQ > explicitJSONQ:
			return responseEncodingSSZ
		case !hasExplicitJSON && anyOK && sszQ >= anyQ:
			// Exact type beats wildcard at equal quality (RFC 9110 §12.5.1).
			return responseEncodingSSZ
		}
	}
	hasJSONAlternative := hasExplicitJSON || (anyOK && anyQ > 0)
	hasEventStreamAlternative := eventOK && eventQ > 0
	if !sszSupported && sszOK && sszQ > 0 && !hasJSONAlternative && !hasEventStreamAlternative {
		return responseEncodingSSZ
	}
	if hasJSONAlternative {
		return responseEncodingJSON
	}
	if hasEventStreamAlternative {
		return responseEncodingEventStream
	}
	return responseEncodingUnsupported
}

func supportsSSZ(ans any) bool {
	if beaconResponse, ok := ans.(*BeaconResponse); ok {
		if beaconResponse == nil {
			return false
		}
		_, ok = beaconResponse.Data.(ssz.Marshaler)
		return ok
	}
	_, ok := ans.(ssz.Marshaler)
	return ok
}

func acceptQuality(accept, target string) (float64, bool) {
	var best float64
	var found bool
	for part := range strings.SplitSeq(accept, ",") {
		mediaType, params, err := mime.ParseMediaType(strings.TrimSpace(part))
		if err != nil || mediaType != target {
			continue
		}
		q := 1.0
		if qValue, ok := params["q"]; ok {
			parsed, err := strconv.ParseFloat(qValue, 64)
			if err != nil {
				parsed = 0
			}
			q = max(0, min(1, parsed))
		}
		if !found || q > best {
			best = q
		}
		found = true
	}
	return best, found
}

func isNil[T any](t T) bool {
	v := reflect.ValueOf(t)
	kind := v.Kind()
	// Must be one of these types to be nillable
	return (kind == reflect.Pointer ||
		kind == reflect.Interface ||
		kind == reflect.Slice ||
		kind == reflect.Map ||
		kind == reflect.Chan ||
		kind == reflect.Func) &&
		v.IsNil()
}
