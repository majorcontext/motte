package d1

import (
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
)

// Row is one row of a result, in column order. A value is nil, a json.Number, a string or a {"$blob": base64} object.
type Row []any

// Scan stores the columns of the row in dst. A destination is *string, *int, *int64, *bool, *[]byte, *sql.NullString or
// *sql.NullInt64.
func (r Row) Scan(dst ...any) error {
	if len(r) != len(dst) {
		return fmt.Errorf("d1: row has %d columns, scan wants %d", len(r), len(dst))
	}
	for i, d := range dst {
		if err := scanValue(r[i], d); err != nil {
			return fmt.Errorf("d1: column %d: %w", i, err)
		}
	}
	return nil
}

func scanValue(v, dst any) error {
	switch d := dst.(type) {
	case *sql.NullString:
		d.Valid = v != nil
		if v == nil {
			return nil
		}
		return scanValue(v, &d.String)
	case *sql.NullInt64:
		d.Valid = v != nil
		if v == nil {
			return nil
		}
		return scanValue(v, &d.Int64)
	}
	if v == nil {
		return fmt.Errorf("NULL into %T", dst)
	}
	switch d := dst.(type) {
	case *string:
		s, ok := v.(string)
		if !ok {
			return fmt.Errorf("%T into *string", v)
		}
		*d = s
	case *int64:
		n, err := integer(v)
		*d = n
		return err
	case *int:
		n, err := integer(v)
		*d = int(n)
		return err
	case *bool:
		n, err := integer(v)
		*d = n != 0
		return err
	case *[]byte:
		b, err := blob(v)
		*d = b
		return err
	default:
		return fmt.Errorf("unsupported destination %T", dst)
	}
	return nil
}

func integer(v any) (int64, error) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, fmt.Errorf("%T into an integer", v)
	}
	i, err := n.Int64()
	if err != nil {
		f, ferr := n.Float64()
		if ferr != nil {
			return 0, ferr
		}
		i = int64(f)
	}
	if i < -MaxInt || i > MaxInt {
		return 0, fmt.Errorf("integer %s is outside ±%d, which D1 cannot hold exactly", n, int64(MaxInt))
	}
	return i, nil
}

func blob(v any) ([]byte, error) {
	m, _ := v.(map[string]any)
	text, ok := m["$blob"].(string)
	if !ok {
		return nil, fmt.Errorf("%T into a blob", v)
	}
	return base64.StdEncoding.DecodeString(text)
}
