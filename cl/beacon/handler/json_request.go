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
	"encoding/json"
	"fmt"
	"io"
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
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		return err
	}
	return json.Unmarshal(body, v)
}

func decodeValidatorObjectList[T any](w http.ResponseWriter, r *http.Request, limit int64) ([]*T, error) {
	var list []*T
	if err := readJSONBody(w, r, limit, &list); err != nil {
		return nil, err
	}
	if err := checkNoNullElements(list); err != nil {
		return nil, err
	}
	return list, nil
}

// decodeBoundedJSONList decodes a JSON array of objects within limit and rejects null elements.
func decodeBoundedJSONList[T any](w http.ResponseWriter, r *http.Request, limit int64) ([]*T, error) {
	list := []*T{}
	if err := readJSONBody(w, r, limit, &list); err != nil {
		return nil, err
	}
	if err := checkNoNullElements(list); err != nil {
		return nil, err
	}
	return list, nil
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
