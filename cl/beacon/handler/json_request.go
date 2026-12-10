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
	"slices"
)

// maxValidatorListRequestSize is the body limit of the endpoints that take a list of validators. It fits about
// 3.3M indices, so a list of every mainnet validator index still fits, or about 330k public keys.
const maxValidatorListRequestSize = 32 << 20

const (
	maxValidatorObjectListRequestSize   = 8 << 20
	maxValidatorRegistrationRequestSize = 64 << 20
)

// readJSONBody reads the body to EOF before decoding, so data after the JSON value counts against limit too.
func readJSONBody(w http.ResponseWriter, r *http.Request, limit int64, v any) error {
	body, err := io.ReadAll(limitedRequestBody(w, r, limit))
	if err != nil {
		return err
	}
	return json.Unmarshal(body, v)
}

func decodeValidatorObjectList[T any](w http.ResponseWriter, r *http.Request, limit int64) ([]*T, error) {
	return decodeJSONList[T](w, r, limit, math.MaxUint64)
}

func decodeJSONList[T any](w http.ResponseWriter, r *http.Request, maxBytes int64, maxItems uint64) ([]*T, error) {
	body := limitedRequestBody(w, r, maxBytes)
	dec := json.NewDecoder(body)
	first, err := dec.Token()
	if err != nil {
		return nil, err
	}
	var list []*T
	switch first {
	case json.Delim('['):
		list = make([]*T, 0)
		for dec.More() {
			if uint64(len(list)) >= maxItems {
				// More can return true on a read error. Check for input without decoding another item.
				if _, err := firstRemainingJSONByte(dec, body); err != nil {
					return nil, err
				}
				return nil, fmt.Errorf("request allows at most %d items", maxItems)
			}
			var item *T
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
	c, err := firstRemainingJSONByte(dec, body)
	if err == nil {
		return nil, fmt.Errorf("invalid character %q after top-level value", c)
	}
	if !errors.Is(err, io.EOF) {
		return nil, err
	}
	return list, nil
}

func firstRemainingJSONByte(dec *json.Decoder, body io.Reader) (byte, error) {
	tail := io.MultiReader(dec.Buffered(), body)
	var buf [4096]byte
	for {
		n, err := tail.Read(buf[:])
		if extra := bytes.TrimLeft(buf[:n], " \t\r\n"); len(extra) != 0 {
			return extra[0], nil
		}
		if err != nil {
			return 0, err
		}
	}
}

// checkNoNullElements is needed because encoding/json stores a null array element as a nil
// pointer without calling the element's UnmarshalJSON, so per-type field checks never run.
func checkNoNullElements[T any](list []*T) error {
	if i := slices.Index(list, nil); i >= 0 {
		return nullElementError(i)
	}
	return nil
}

func nullElementError(index int) error {
	return fmt.Errorf("element at index %d is null", index)
}
