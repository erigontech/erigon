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

package handler

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
)

// maxValidatorListRequestSize is the body limit of the endpoints that take a list of validators. It fits about
// 3.3M indices, so a list of every mainnet validator index still fits, or about 330k public keys.
const maxValidatorListRequestSize = 32 << 20

const (
	maxValidatorObjectListRequestSize   = 8 << 20
	maxValidatorRegistrationRequestSize = 64 << 20
)

var errUnexpectedJSONEnd = errors.New("unexpected end of JSON input")

// readJSONBody reads the body to EOF before decoding, so data after the JSON value counts against limit too.
func readJSONBody(w http.ResponseWriter, r *http.Request, limit int64, v any) error {
	body, err := readChunked(limitedRequestBody(w, r, limit))
	if err != nil {
		return err
	}
	return json.Unmarshal(body, v)
}

func decodeValidatorObjectList[T any](w http.ResponseWriter, r *http.Request, limit int64) ([]*T, error) {
	return decodeJSONList[T](w, r, limit, math.MaxUint64)
}

func decodeJSONList[T any](w http.ResponseWriter, r *http.Request, maxBytes int64, maxItems uint64) ([]*T, error) {
	return decodeJSONListWith[T](w, r, maxBytes, maxItems, nil)
}

// decodeVersionedJSONList is decodeJSONList for types whose JSON shape depends on the version.
func decodeVersionedJSONList[T any, PT interface {
	*T
	SetVersion(clparams.StateVersion)
}](w http.ResponseWriter, r *http.Request, maxBytes int64, maxItems uint64, version clparams.StateVersion) ([]*T, error) {
	return decodeJSONListWith(w, r, maxBytes, maxItems, func(item *T) { PT(item).SetVersion(version) })
}

func decodeJSONListWith[T any](w http.ResponseWriter, r *http.Request, maxBytes int64, maxItems uint64, prepare func(*T)) ([]*T, error) {
	body := limitedRequestBody(w, r, maxBytes)
	dec := json.NewDecoder(body)
	first, err := dec.Token()
	if errors.Is(err, io.EOF) {
		return nil, errUnexpectedJSONEnd
	}
	if err != nil {
		return nil, err
	}
	var list []*T
	switch first {
	case json.Delim('['):
		list = make([]*T, 0)
		for dec.More() {
			if uint64(len(list)) >= maxItems {
				return nil, jsonListErrorAtLimit(dec, body, maxItems, len(list) > 0)
			}
			item := new(T)
			if prepare != nil {
				prepare(item)
			}
			if err := dec.Decode(&item); err != nil {
				return nil, err
			}
			if item == nil {
				return nil, nullElementError(len(list))
			}
			list = append(list, item)
		}
		if _, err := dec.Token(); err != nil {
			return nil, err
		}
	case nil: // A top-level null decodes to a nil slice.
	default:
		return nil, errors.New("expected a JSON array")
	}
	c, err := firstRemainingJSONByte(dec, body, false)
	if err == nil {
		return nil, fmt.Errorf("invalid character %q after top-level value", c)
	}
	if !errors.Is(err, io.EOF) {
		return nil, err
	}
	return list, nil
}

func jsonListErrorAtLimit(dec *json.Decoder, body io.Reader, maxItems uint64, expectComma bool) error {
	const valueStartBytes = `{["-0123456789tfn`

	// More can return true on a syntax or read error. Check where the next value starts without decoding it.
	c, err := firstRemainingJSONByte(dec, body, expectComma)
	if errors.Is(err, io.EOF) {
		return errUnexpectedJSONEnd
	}
	if err != nil {
		return err
	}
	if strings.IndexByte(valueStartBytes, c) < 0 {
		return fmt.Errorf("invalid character %q looking for beginning of value", c)
	}
	return fmt.Errorf("request allows at most %d items", maxItems)
}

// firstRemainingJSONByte scans the decoder's buffered bytes, then the body, skipping JSON whitespace
// and any required comma. Use it only for a final check because it can read past the byte it returns.
func firstRemainingJSONByte(dec *json.Decoder, body io.Reader, expectComma bool) (byte, error) {
	const (
		whitespace   = " \t\r\n"
		bulkReadSize = 4 << 10
	)
	tail := io.MultiReader(dec.Buffered(), body)
	// Most requests only need a short read to reach EOF after the JSON value.
	buf := make([]byte, 64)
	for {
		n, err := tail.Read(buf)
		extra := bytes.TrimLeft(buf[:n], whitespace)
		if expectComma && len(extra) != 0 {
			if extra[0] != ',' {
				return 0, fmt.Errorf("invalid character %q after array element", extra[0])
			}
			expectComma = false
			extra = bytes.TrimLeft(extra[1:], whitespace)
		}
		if len(extra) != 0 {
			return extra[0], nil
		}
		if err != nil {
			return 0, err
		}
		if n == len(buf) && len(buf) < bulkReadSize {
			buf = make([]byte, bulkReadSize)
		}
	}
}

func decodeVersionedJSONElements[T any, PT interface {
	*T
	SetVersion(clparams.StateVersion)
}](raws []json.RawMessage, version clparams.StateVersion) ([]*T, error) {
	list := make([]*T, len(raws))
	for i, raw := range raws {
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return nil, nullElementError(i)
		}
		list[i] = new(T)
		PT(list[i]).SetVersion(version)
		if err := json.Unmarshal(raw, list[i]); err != nil {
			return nil, err
		}
	}
	return list, nil
}

func nullElementError(index int) error {
	return fmt.Errorf("element at index %d is null", index)
}
