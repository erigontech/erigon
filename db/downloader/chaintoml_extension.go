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

package downloader

import (
	"bytes"
	"fmt"
	"regexp"

	"github.com/pelletier/go-toml/v2"
)

// ChainExtensionBaseName prefixes every extension document. It is deliberately
// not under chain.v2, which names the core manifest a consumer must understand
// to follow the chain.
const ChainExtensionBaseName = "chain.ext"

// extensionTypePattern is the type token's shape. The token is
// snaptype.ParseFileName's TypeString - the one a file name already carries,
// so an extension needs no vocabulary of its own - and those contain hyphens
// (`transactions-to-block`). A dot is excluded because it separates the
// segments of the name the token sits in.
const extensionTypePattern = `[a-z0-9]+(?:-[a-z0-9]+)*`

// chainExtensionNameRE matches chain.ext.<type>.<enr-fp>.<genID>.toml.
var chainExtensionNameRE = regexp.MustCompile(
	`^chain\.ext\.(` + extensionTypePattern + `)\.([0-9a-f]{16})\.([0-9a-f]{16})\.toml$`)

// extensionTypeRE matches a type token on its own.
var extensionTypeRE = regexp.MustCompile(`^` + extensionTypePattern + `$`)

// ExtensionTomlVersion is the only version this build writes or accepts.
const ExtensionTomlVersion = 1

// spec:Lookup.the_grant_segment_names_the_document
// spec:Lookup.two_extensions_do_not_share_a_document
//
// ExtensionToml is one extension's carriage. One document per extension: a
// reader that knows one extension is never handed another's schema to
// understand, and a reader that knows none still reads the core manifest.
type ExtensionToml struct {
	Version int `toml:"version"`

	// Type is the capability segment this document travels under: the type
	// token a snapshot file name already carries, which is what
	// snaptype.ParseFileName returns as TypeString - `rcache`, `logaddrs`,
	// `transactions-to-block`. A grant of /snapshot/advertise/<type> is
	// authority over exactly this document.
	Type string `toml:"type"`

	Files []ExtensionFileEntry `toml:"files,omitempty"`
}

// ChainExtensionFileName formats an extension document's filename:
// chain.ext.<type>.<enr-fp>.<genID>.toml. It refuses a type token it could not
// read back, so the builder cannot emit a name its own parser rejects.
func ChainExtensionFileName(typ, enrFP, genID string) (string, error) {
	if !extensionTypeRE.MatchString(typ) {
		return "", fmt.Errorf("%q is not a snapshot type token", typ)
	}
	name := fmt.Sprintf("%s.%s.%s.%s.toml", ChainExtensionBaseName, typ, enrFP, genID)
	if _, _, _, ok := ParseChainExtensionFileName(name); !ok {
		return "", fmt.Errorf("type %q, fingerprint %q or generation %q does not name a document", typ, enrFP, genID)
	}
	return name, nil
}

// ParseChainExtensionFileName extracts the type token, ENR fingerprint and
// generation ID from an extension document's filename. ok=false for any other
// shape, including a core manifest.
func ParseChainExtensionFileName(name string) (typ, enrFP, genID string, ok bool) {
	m := chainExtensionNameRE.FindStringSubmatch(name)
	if m == nil {
		return "", "", "", false
	}
	return m[1], m[2], m[3], true
}

// ParseExtensionToml decodes an extension document. Strict, for the same
// reason the core manifest is: every document is ours, so a key we do not
// recognise is a producer we do not control or a version skew.
func ParseExtensionToml(data []byte) (*ExtensionToml, error) {
	var doc ExtensionToml
	dec := toml.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parsing extension document: %w", err)
	}
	if doc.Version != ExtensionTomlVersion {
		return nil, fmt.Errorf("extension document version %d is not %d", doc.Version, ExtensionTomlVersion)
	}
	if doc.Type == "" {
		return nil, fmt.Errorf("extension document names no snapshot type")
	}
	return &doc, nil
}
