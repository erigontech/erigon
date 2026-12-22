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
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose"
	"github.com/erigontech/erigon/eez/composer"
	"github.com/erigontech/erigon/eez/ingress"
	eezrpc "github.com/erigontech/erigon/eez/rpc"
)

type openRPC struct {
	Info struct {
		Version string `json:"version"`
	} `json:"info"`
	Methods []struct {
		Name   string `json:"name"`
		Params []struct {
			Schema schema `json:"schema"`
		} `json:"params"`
		Result struct {
			Schema schema `json:"schema"`
		} `json:"result"`
	} `json:"methods"`
	Components struct {
		Schemas map[string]schema `json:"schemas"`
	} `json:"components"`
}

type schema struct {
	Ref        string            `json:"$ref"`
	Type       string            `json:"type"`
	Enum       []string          `json:"enum"`
	Const      string            `json:"const"`
	Properties map[string]schema `json:"properties"`
	Required   []string          `json:"required"`
	Items      *schema           `json:"items"`
	Additional json.RawMessage   `json:"additionalProperties"`
	OneOf      []schema          `json:"oneOf"`
	AllOf      []schema          `json:"allOf"`
	If         *schema           `json:"if"`
	Then       *schema           `json:"then"`
}

func loadOpenRPC(t *testing.T) openRPC {
	t.Helper()
	raw, err := os.ReadFile("openrpc/openrpc.json")
	require.NoError(t, err)
	var doc openRPC
	require.NoError(t, json.Unmarshal(raw, &doc))
	return doc
}

// wireName is the name method is called by.
func wireName(method string) string {
	return "eez_" + string(unicode.ToLower(rune(method[0]))) + method[1:]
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
		served = append(served, wireName(m.Name))
	}
	slices.Sort(documented)
	slices.Sort(served)
	require.Equal(t, served, documented)
}

// encodings are the schemas of the types that encode themselves.
var encodings = map[reflect.Type][]string{
	reflect.TypeFor[hexutil.Uint64](): {"Quantity"},
	reflect.TypeFor[hexutil.Big]():    {"Quantity", "SignedQuantity"},
	reflect.TypeFor[hexutil.Bytes]():  {"Bytes"},
	reflect.TypeFor[common.Hash]():    {"Hash"},
	reflect.TypeFor[common.Address](): {"Address"},
}

// enums are the values of the enumerated types.
var enums = map[reflect.Type][]string{
	reflect.TypeFor[compose.LinkState]():    values(compose.LinkStates),
	reflect.TypeFor[composer.SlotOutcome](): values(composer.SlotOutcomes),
}

func values[T ~string](in []T) []string {
	out := make([]string, len(in))
	for i, v := range in {
		out[i] = string(v)
	}
	return out
}

// contract compares Go types with the schemas of the document.
type contract struct {
	*testing.T
	schemas map[string]schema
}

// resolve follows s to the schema that types it, and returns the name of
// the last one referred to and whether s admits null.
func (c contract) resolve(s schema) (out schema, name string, null bool) {
	for {
		switch {
		case s.Ref != "":
			name = strings.TrimPrefix(s.Ref, "#/components/schemas/")
			s = c.schemas[name]
		case len(s.OneOf) == 2 && s.OneOf[1].Type == "null":
			s, null = s.OneOf[0], true
		case len(s.AllOf) == 1:
			s = s.AllOf[0]
		default:
			return s, name, null
		}
	}
}

// compare checks that s describes typ at path, of a result, whose fields are
// required but where omitted when empty, or of a parameter.
func (c contract) compare(path string, typ reflect.Type, s schema, result bool) {
	c.Helper()
	s, name, null := c.resolve(s)
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	} else if typ.Kind() != reflect.Slice {
		require.False(c, null, "%s is never null", path)
	}
	if names, ok := encodings[typ]; ok {
		require.Contains(c, names, name, path)
		return
	}
	if typ == reflect.TypeFor[json.RawMessage]() {
		return
	}
	switch typ.Kind() {
	case reflect.Struct:
		var fields, required []string
		for f := range typ.Fields() {
			field, options, _ := strings.Cut(f.Tag.Get("json"), ",")
			fields = append(fields, field)
			if options != "omitempty" {
				required = append(required, field)
			}
			at := path + "." + field
			c.compare(at, f.Type, s.Properties[field], result)
			if _, _, null := c.resolve(s.Properties[field]); result && f.Type.Kind() == reflect.Pointer && options != "omitempty" && f.Type.Elem() != reflect.TypeFor[hexutil.Big]() {
				require.True(c, null, "%s may be null", at)
			}
		}
		require.ElementsMatch(c, slices.Collect(maps.Keys(s.Properties)), fields, path)
		if result {
			require.ElementsMatch(c, s.Required, required, path)
		}
	case reflect.Slice:
		require.Equal(c, "array", s.Type, path)
		c.compare(path+"[]", typ.Elem(), *s.Items, result)
	case reflect.Map:
		var values schema
		require.NoError(c, json.Unmarshal(s.Additional, &values), path)
		c.compare(path+"{}", typ.Elem(), values, result)
	case reflect.String:
		require.Equal(c, "string", s.Type, path)
		if want, ok := enums[typ]; ok {
			require.ElementsMatch(c, want, s.Enum, path)
		}
	case reflect.Bool:
		require.Equal(c, "boolean", s.Type, path)
	default:
		require.Equal(c, "integer", s.Type, path)
	}
}

// TestOpenRPCSchemas: the parameters and the result of each method are of
// the types their schemas describe, down to the last field.
func TestOpenRPCSchemas(t *testing.T) {
	doc := loadOpenRPC(t)
	c := contract{T: t, schemas: doc.Components.Schemas}
	methods := map[string]reflect.Type{}
	for m := range eezrpc.NewAPI().API().Iface.Methods() {
		methods[wireName(m.Name)] = m.Type
	}
	for _, m := range doc.Methods {
		typ, ok := methods[m.Name]
		if !ok {
			continue // eez_subscribe and eez_unsubscribe
		}
		require.Len(t, m.Params, typ.NumIn()-1, m.Name)
		for i, p := range m.Params {
			c.compare(m.Name+" parameter", typ.In(i+1), p.Schema, false)
		}
		c.compare(m.Name, typ.Out(0), m.Result.Schema, true)
	}
	c.compare("events options", reflect.TypeFor[eezrpc.EventsOptions](), schema{Ref: "EventsOptions"}, false)
	require.ElementsMatch(t, values(ingress.Reasons), c.schemas["IngressRefused"].Properties["reason"].Enum)
}

// TestOpenRPCEventsOptions: the server takes every events option the schema
// admits, those partly filled included.
func TestOpenRPCEventsOptions(t *testing.T) {
	f, err := os.Open("openrpc/openrpc.json")
	require.NoError(t, err)
	defer f.Close()
	doc, err := jsonschema.UnmarshalJSON(f)
	require.NoError(t, err)
	compiler := jsonschema.NewCompiler()
	require.NoError(t, compiler.AddResource("file:///openrpc.json", doc))
	options, err := compiler.Compile("file:///openrpc.json#/components/schemas/EventsOptions")
	require.NoError(t, err)

	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	api := eezrpc.NewAPI()
	api.AttachEvents(eezrpc.TapEvents(logger))
	client := eventsClient(t, api)
	stream := next(t, subscribe(t, client, nil)).Fields["stream"].(string)
	for o, admitted := range map[string]bool{
		`{}`:                               true,
		`{"after":{"seq":0}}`:              true,
		`{"after":{"stream":"","seq":0}}`:  true,
		`{"after":{"stream":"S","seq":3}}`: true,
		`{"after":{"stream":"x","seq":3}}`: true,
		`{"after":{"seq":3}}`:              false,
		`{"after":{"stream":"","seq":3}}`:  false,
		`{"events":[]}`:                    true,
		`{"events":["eez.composer."]}`:     true,
		`{"level":"warn"}`:                 true,
		`{"level":"loud"}`:                 false,
	} {
		o = strings.ReplaceAll(o, `"S"`, strconv.Quote(stream))
		instance, err := jsonschema.UnmarshalJSON(strings.NewReader(o))
		require.NoError(t, err)
		require.Equal(t, admitted, options.Validate(instance) == nil, o)
		if !admitted {
			continue
		}
		sub, err := client.Subscribe(t.Context(), "eez", make(chan json.RawMessage, 16), "events", json.RawMessage(o))
		require.NoError(t, err, o)
		sub.Unsubscribe()
	}
}

// added are the fields of typed events that their log calls do not name:
// those appended to the call's context, or of its logger.
var added = map[string][]string{
	"eez.ingress.refused":        {"reason", "err"},
	"eez.prover_client.attested": {"proofSystem", "attester"},
}

// variable are the expressions naming the typed events no log call names
// as a literal.
var variable = map[string]string{
	"eez.composer.bundle.dispatched":            "dispatched[kind]",
	"eez.composer.phase1.bundle.dispatched":     "dispatched[kind]",
	"eez.composer.emission.historical_chunk":    "dispatched[kind]",
	"eez.composer.recovery.poison_evicted":      "event",
	"eez.composer.recovery.exclusion_evicted":   "event",
	"eez.composer.recovery.nonce_chain_evicted": "event",
}

// TestOpenRPCEvents: each typed event is one the code logs, with every field
// its schema requires, and none it does not describe.
func TestOpenRPCEvents(t *testing.T) {
	calls, literals := map[string][][]string{}, map[string]bool{}
	for _, root := range []string{"..", "../../cmd/erigon", "../../cmd/eez"} {
		require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.CallExpr:
					addEvent(calls, n.Args)
				case *ast.CompositeLit:
					addEvent(calls, n.Elts)
				case *ast.BasicLit:
					literals[literal(n)] = true
				}
				return true
			})
			return nil
		}))
	}
	doc := loadOpenRPC(t)
	c := contract{T: t, schemas: doc.Components.Schemas}
	typed := doc.Components.Schemas["Event"].AllOf
	require.NotEmpty(t, typed)
	for _, e := range typed {
		event := e.If.Properties["event"].Const
		if event == "eez.stream.opened" {
			continue
		}
		require.True(t, literals[event], event)
		fields, _, _ := c.resolve(e.Then.Properties["fields"])
		described := func(keys []string) bool {
			keys = slices.Concat(keys, added[event])
			undescribed := slices.ContainsFunc(keys, func(k string) bool { _, ok := fields.Properties[k]; return !ok })
			return !undescribed && !slices.ContainsFunc(fields.Required, func(f string) bool { return !slices.Contains(keys, f) })
		}
		if name, ok := variable[event]; ok {
			require.True(t, slices.ContainsFunc(calls[name], described), "%s, logged as %s with %v", event, name, calls[name])
			continue
		}
		require.NotEmpty(t, calls[event], "%s is named by a variable", event)
		for _, keys := range calls[event] {
			require.True(t, described(keys), "%s logged with %v", event, keys)
		}
	}
}

// literal is the string e writes, empty for another expression.
func literal(e ast.Expr) string {
	if lit, ok := e.(*ast.BasicLit); ok && lit.Kind == token.STRING {
		s, _ := strconv.Unquote(lit.Value)
		return s
	}
	return ""
}

// addEvent adds the keys beside the event that args, a log call's, name, to
// the calls of that event, or of the expression naming it.
func addEvent(calls map[string][][]string, args []ast.Expr) {
	at := slices.IndexFunc(args, func(e ast.Expr) bool { return literal(e) == "event" })
	if at < 0 || at+1 == len(args) {
		return
	}
	event := literal(args[at+1])
	if event == "" {
		event = types.ExprString(args[at+1])
	}
	var keys []string
	for i := at + 2; i < len(args); i += 2 {
		keys = append(keys, literal(args[i]))
	}
	calls[event] = append(calls[event], keys)
}
