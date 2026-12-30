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

package beaconhttp

import (
	"encoding/json"
	"io"

	"github.com/erigontech/erigon/rpc/jsonstream"
)

type FastJSONMarshaler interface {
	json.Marshaler
	MarshalBeaconJSONTo(*jsonstream.Stream) error
}

func (r *BeaconResponse) encodeJSON(w io.Writer) error {
	data, ok := r.Data.(FastJSONMarshaler)
	if !ok || len(r.Extra) != 0 || isNil(r.Data) {
		return json.NewEncoder(w).Encode(r.jsonFields())
	}

	s := jsonstream.Get(w)
	defer jsonstream.Put(s)

	s.WriteObjectStart()
	s.Field("data")
	if err := data.MarshalBeaconJSONTo(s); err != nil {
		return err
	}
	if r.ExecutionOptimistic != nil {
		s.Field("execution_optimistic")
		s.WriteBool(*r.ExecutionOptimistic)
	}
	if r.Finalized != nil {
		s.Field("finalized")
		s.WriteBool(*r.Finalized)
	}
	if r.Version != nil {
		s.Field("version")
		s.WriteString(r.Version.String())
	}
	s.WriteObjectEnd()
	s.WriteRaw("\n")
	if err := s.Err(); err != nil {
		return err
	}
	return s.Flush()
}
