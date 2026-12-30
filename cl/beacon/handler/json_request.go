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
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
)

// maxValidatorListRequestSize is the body limit of the endpoints that take a list of validators. It fits about
// 3.3M indices, so a list of every mainnet validator index still fits, or about 330k public keys.
const maxValidatorListRequestSize = 32 << 20

// readJSONBody reads the body to EOF before decoding, so data after the JSON value counts against limit too.
func readJSONBody(w http.ResponseWriter, r *http.Request, limit int64, v any) error {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		return err
	}
	return json.Unmarshal(body, v)
}

func decodeValidatorObjectList[T any](r *http.Request) ([]*T, *beaconhttp.EndpointError) {
	if media, err := requestContentType(r); err != nil || media != "application/json" {
		return nil, beaconhttp.NewEndpointError(http.StatusUnsupportedMediaType, errors.New("expected application/json"))
	}
	list, err := decodeJSONList[T](r.Body)
	if err != nil {
		return nil, beaconhttp.NewEndpointError(http.StatusBadRequest, err)
	}
	return list, nil
}

// decodeJSONList decodes a JSON array of objects and rejects null elements.
func decodeJSONList[T any](body io.Reader) ([]*T, error) {
	var list []*T
	if err := json.NewDecoder(body).Decode(&list); err != nil {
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
