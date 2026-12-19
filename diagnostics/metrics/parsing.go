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

package metrics

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

func parseMetric(s string) (string, prometheus.Labels, error) {
	if len(s) == 0 {
		return "", nil, errors.New("metric cannot be empty")
	}

	ident, rest, ok := strings.Cut(s, "{")
	if !ok {
		if err := validateIdent(s); err != nil {
			return "", nil, err
		}
		return s, nil, nil
	}

	if err := validateIdent(ident); err != nil {
		return "", nil, err
	}

	if len(rest) == 0 || rest[len(rest)-1] != '}' {
		return "", nil, fmt.Errorf("missing closing curly brace at the end of %q", ident)
	}

	tags, err := parseTags(rest[:len(rest)-1])
	if err != nil {
		return "", nil, err
	}

	return ident, tags, nil
}

func parseTags(s string) (prometheus.Labels, error) {
	if len(s) == 0 {
		return nil, nil
	}

	var labels prometheus.Labels

	for {
		n := strings.IndexByte(s, '=')
		if n < 0 {
			return nil, fmt.Errorf("missing `=` after %q", s)
		}
		ident := s[:n]
		s = s[n+1:]
		if err := validateIdent(ident); err != nil {
			return nil, err
		}
		if len(s) == 0 || s[0] != '"' {
			return nil, fmt.Errorf("missing starting `\"` for %q value; tail=%q", ident, s)
		}
		value, rest, ok := parseLabelValue(s[1:])
		if !ok {
			return nil, fmt.Errorf("missing trailing `\"` for %q value; tail=%q", ident, s[1:])
		}
		if labels == nil {
			labels = prometheus.Labels{}
		}
		labels[ident] = value
		if len(rest) == 0 {
			return labels, nil
		}
		if rest[0] != ',' {
			return nil, fmt.Errorf("missing `,` after %q value; tail=%q", ident, rest)
		}
		s = skipSpace(rest[1:])
	}
}

func parseLabelValue(s string) (string, string, bool) {
	var value strings.Builder
	for {
		n := strings.IndexAny(s, "\"\\")
		if n < 0 {
			return "", "", false
		}
		value.WriteString(s[:n])
		if s[n] == '"' {
			return value.String(), s[n+1:], true
		}
		if n+1 == len(s) {
			return "", "", false
		}
		switch s[n+1] {
		case '"', '\\':
			value.WriteByte(s[n+1])
		case 'n':
			value.WriteByte('\n')
		default:
			value.WriteString(s[n : n+2])
		}
		s = s[n+2:]
	}
}

func skipSpace(s string) string {
	for len(s) > 0 && s[0] == ' ' {
		s = s[1:]
	}
	return s
}

func validateIdent(s string) error {
	if !identRegexp.MatchString(s) {
		return fmt.Errorf("invalid identifier %q", s)
	}
	return nil
}

var identRegexp = regexp.MustCompile("^[a-zA-Z_:.][a-zA-Z0-9_:.]*$")
