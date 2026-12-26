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
	"encoding/json"
	"maps"
	"net/http"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/ssz"
)

type BeaconResponse struct {
	Data                any
	Finalized           *bool
	Version             *clparams.StateVersion
	ExecutionOptimistic *bool

	Extra      map[string]any
	headers    map[string]string
	noContent  bool
	statusCode int
}

func NewBeaconResponse(data any) *BeaconResponse {
	return &BeaconResponse{
		Data: data,
	}
}

func NewNoContentResponse() *BeaconResponse {
	return &BeaconResponse{noContent: true}
}

func NewOKResponse() *BeaconResponse {
	return &BeaconResponse{noContent: true, statusCode: http.StatusOK}
}

func NewAcceptedResponse() *BeaconResponse {
	return &BeaconResponse{noContent: true, statusCode: http.StatusAccepted}
}

func (r *BeaconResponse) Headers() map[string]string {
	if r.headers == nil {
		return make(map[string]string)
	}
	return r.headers
}

func (r *BeaconResponse) WithHeaders(headers map[string]string) (out *BeaconResponse) {
	if r.headers == nil {
		r.headers = make(map[string]string)
	}
	r.headers = headers
	return r
}

func (r *BeaconResponse) WithHeader(key string, value string) (out *BeaconResponse) {
	if r.headers == nil {
		r.headers = make(map[string]string)
	}
	r.headers[key] = value
	return r
}

func (r *BeaconResponse) With(key string, value any) (out *BeaconResponse) {
	out = new(BeaconResponse)
	*out = *r
	if out.Extra == nil {
		out.Extra = make(map[string]any)
	}
	out.Extra[key] = value
	return out
}

func (r *BeaconResponse) WithFinalized(finalized bool) (out *BeaconResponse) {
	out = new(BeaconResponse)
	*out = *r
	out.Finalized = &finalized
	if out.ExecutionOptimistic == nil {
		out.ExecutionOptimistic = new(bool)
	}
	return out
}

func (r *BeaconResponse) WithOptimistic(optimistic bool) (out *BeaconResponse) {
	out = new(BeaconResponse)
	*out = *r
	out.ExecutionOptimistic = new(bool)
	out.ExecutionOptimistic = &optimistic
	return out
}

func (r *BeaconResponse) WithVersion(version clparams.StateVersion) (out *BeaconResponse) {
	out = new(BeaconResponse)
	*out = *r
	out.Version = new(clparams.StateVersion)
	out.Version = &version
	return out
}

type beaconResponseJSON struct {
	Data                any    `json:"data"`
	ExecutionOptimistic *bool  `json:"execution_optimistic,omitempty"`
	Finalized           *bool  `json:"finalized,omitempty"`
	Version             string `json:"version,omitempty"`
}

func (r *BeaconResponse) jsonFields() any {
	if len(r.Extra) == 0 {
		out := beaconResponseJSON{
			Data:                r.Data,
			ExecutionOptimistic: r.ExecutionOptimistic,
			Finalized:           r.Finalized,
		}
		if r.Version != nil {
			out.Version = r.Version.String()
		}
		return out
	}
	o := map[string]any{
		"data": r.Data,
	}
	if r.Finalized != nil {
		o["finalized"] = *r.Finalized
	}
	if r.Version != nil {
		o["version"] = r.Version.String()
	}
	if r.ExecutionOptimistic != nil {
		o["execution_optimistic"] = *r.ExecutionOptimistic
	}
	maps.Copy(o, r.Extra)
	return o
}

func (r *BeaconResponse) MarshalJSON() ([]byte, error) {
	return json.Marshal(r.jsonFields())
}

func (r *BeaconResponse) EncodeSSZ(xs []byte) ([]byte, error) {
	marshaler, ok := r.Data.(ssz.Marshaler)
	if !ok {
		return nil, NewEndpointError(http.StatusBadRequest, ErrorSszNotSupported)
	}
	encoded, err := marshaler.EncodeSSZ(nil)
	if err != nil {
		return nil, err
	}
	return encoded, nil
}

func (r *BeaconResponse) EncodingSizeSSZ() int {
	marshaler, ok := r.Data.(ssz.Marshaler)
	if !ok {
		return 9
	}
	return marshaler.EncodingSizeSSZ()
}
