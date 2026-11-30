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

package scid

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// MarshalLog renders a log for storage or transport.
func MarshalLog(entries []map[string]any) ([]byte, error) {
	if len(entries) == 0 {
		return nil, fmt.Errorf("log: empty")
	}
	return json.MarshalIndent(entries, "", "  ")
}

// ParseLog reads a log back. Verification is the caller's next step: these
// bytes may have come from anywhere, which is exactly what an append-only,
// self-certifying log is for.
func ParseLog(raw []byte) ([]map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("log: %w", err)
	}
	if err := refuseBareNumbers(parsed, "log"); err != nil {
		return nil, fmt.Errorf("log: %w", err)
	}
	list, ok := parsed.([]any)
	if !ok {
		return nil, fmt.Errorf("log: not a list of entries")
	}
	if len(list) == 0 {
		return nil, fmt.Errorf("log: empty")
	}
	entries := make([]map[string]any, 0, len(list))
	for i, el := range list {
		entry, ok := el.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("log: entry %d is not an object", i)
		}
		entries = append(entries, entry)
	}
	return entries, nil
}
