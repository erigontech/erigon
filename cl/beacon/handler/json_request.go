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
	"fmt"
	"io"
	"slices"

	"github.com/erigontech/erigon/cl/clparams"
)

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

// decodeVersionedJSONList is decodeJSONList for types whose JSON shape depends on the version.
func decodeVersionedJSONList[T any, PT interface {
	*T
	SetVersion(clparams.StateVersion)
}](body io.Reader, version clparams.StateVersion) ([]*T, error) {
	var raws []json.RawMessage
	if err := json.NewDecoder(body).Decode(&raws); err != nil {
		return nil, err
	}
	return decodeVersionedJSONElements[T, PT](raws, version)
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
