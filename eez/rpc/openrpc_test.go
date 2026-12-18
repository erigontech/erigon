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

package rpc_test

import (
	"bytes"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode"

	"github.com/stretchr/testify/require"

	eezrpc "github.com/erigontech/erigon/eez/rpc"
)

type openRPC struct {
	Info struct {
		Version string `json:"version"`
	} `json:"info"`
	Methods []struct {
		Name string `json:"name"`
	} `json:"methods"`
	Components struct {
		Schemas map[string]schema `json:"schemas"`
	} `json:"components"`
}

type schema struct {
	Properties map[string]json.RawMessage `json:"properties"`
	AllOf      []struct {
		If struct {
			Properties struct {
				Event struct {
					Const string `json:"const"`
				} `json:"event"`
			} `json:"properties"`
		} `json:"if"`
	} `json:"allOf"`
}

func loadOpenRPC(t *testing.T) openRPC {
	t.Helper()
	raw, err := os.ReadFile("openrpc/openrpc.json")
	require.NoError(t, err)
	var doc openRPC
	require.NoError(t, json.Unmarshal(raw, &doc))
	return doc
}

// TestOpenRPCMethods: the document names every method the API serves, and
// only those, at the version the event stream reports.
func TestOpenRPCMethods(t *testing.T) {
	doc := loadOpenRPC(t)
	require.Equal(t, eezrpc.Version, doc.Info.Version)
	var documented []string
	for _, m := range doc.Methods {
		documented = append(documented, m.Name)
	}
	served := []string{"eez_subscribe", "eez_unsubscribe"}
	for m := range eezrpc.NewAPI().API().Iface.Methods() {
		if m.Name == "Events" {
			continue
		}
		served = append(served, "eez_"+string(unicode.ToLower(rune(m.Name[0])))+m.Name[1:])
	}
	slices.Sort(documented)
	slices.Sort(served)
	require.Equal(t, served, documented)
}

// TestOpenRPCSchemas: each result type has the fields its schema names.
func TestOpenRPCSchemas(t *testing.T) {
	schemas := loadOpenRPC(t).Components.Schemas
	for name, v := range map[string]any{
		"FollowerStatus":  eezrpc.FollowerStatus{},
		"Settlement":      eezrpc.Settlement{},
		"Anchor":          eezrpc.Anchor{},
		"SignedHead":      eezrpc.SignedHead{},
		"SequencerStatus": eezrpc.SequencerStatus{},
		"BlockRef":        eezrpc.BlockRef{},
		"BatchInFlight":   eezrpc.BatchStatus{},
		"ComposerStatus":  eezrpc.ComposerStatus{},
		"ComposeLink":     eezrpc.ComposeLink{},
		"HeldDirection":   eezrpc.HeldStatus{},
		"AttesterStatus":  eezrpc.AttesterStatus{},
		"Batch":           eezrpc.Batch{},
		"Entry":           eezrpc.Entry{},
		"RollupUpdate":    eezrpc.RollupUpdate{},
		"Payload":         eezrpc.Payload{},
		"SpanBlock":       eezrpc.Block{},
		"Action":          eezrpc.Action{},
		"EventsOptions":   eezrpc.EventsOptions{},
	} {
		s, ok := schemas[name]
		require.True(t, ok, name)
		var fields []string
		for f := range reflect.TypeOf(v).Fields() {
			fields = append(fields, strings.Split(f.Tag.Get("json"), ",")[0])
		}
		var properties []string
		for p := range s.Properties {
			properties = append(properties, p)
		}
		slices.Sort(fields)
		slices.Sort(properties)
		require.Equal(t, properties, fields, name)
	}
}

// TestOpenRPCEvents: every typed event is one the code logs.
func TestOpenRPCEvents(t *testing.T) {
	var sources [][]byte
	for _, root := range []string{"..", "../../cmd/erigon", "../../cmd/eez"} {
		require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			src, err := os.ReadFile(path)
			sources = append(sources, src)
			return err
		}))
	}
	typed := loadOpenRPC(t).Components.Schemas["Event"].AllOf
	require.NotEmpty(t, typed)
	for _, c := range typed {
		name := c.If.Properties.Event.Const
		if name == "eez.stream.opened" {
			continue
		}
		quoted := []byte(`"` + name + `"`)
		require.True(t, slices.ContainsFunc(sources, func(src []byte) bool { return bytes.Contains(src, quoted) }), name)
	}
}
