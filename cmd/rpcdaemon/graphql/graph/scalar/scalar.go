package scalar

import (
	"encoding/json"
	"fmt"
	"io"
	"strconv"

	"github.com/99designs/gqlgen/graphql"
)

type Uint64 = uint64

func MarshalUint64(v uint64) graphql.Marshaler {
	return graphql.WriterFunc(func(w io.Writer) {
		fmt.Fprintf(w, `"0x%x"`, v)
	})
}

func UnmarshalUint64(v any) (uint64, error) {
	switch val := v.(type) {
	case string:
		digits, base := val, 10
		if len(val) > 2 && val[0] == '0' && (val[1] == 'x' || val[1] == 'X') {
			digits, base = val[2:], 16
		}
		u, err := strconv.ParseUint(digits, base, 64)
		if err != nil {
			return 0, fmt.Errorf("type Long has an invalid value %q: %w", val, err)
		}
		return u, nil
	case json.Number:
		return UnmarshalUint64(val.String())
	case int64:
		if val < 0 {
			return 0, fmt.Errorf("type Long cannot be negative: %d", val)
		}
		return uint64(val), nil
	case float64:
		return 0, fmt.Errorf("type Long must be an integer, got float %v", val)
	default:
		u, err := graphql.UnmarshalUint64(v)
		if err != nil {
			return 0, fmt.Errorf("type Long: %w", err)
		}
		return u, nil
	}
}

type BigInt = string

func MarshalBigInt(v string) graphql.Marshaler {
	return graphql.MarshalString(v)
}

// UnmarshalBigInt rejects float literals: they arrive as float64, which has
// already lost precision for large amounts.
func UnmarshalBigInt(v any) (string, error) {
	if val, ok := v.(float64); ok {
		return "", fmt.Errorf("type BigInt must be an integer: %v", val)
	}
	return graphql.UnmarshalString(v)
}
