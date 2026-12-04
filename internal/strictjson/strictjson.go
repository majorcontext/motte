// Package strictjson decodes one JSON value for a file format that other tools also read, so the value must mean the
// same in every parser.
package strictjson

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Decode stores the one JSON value of data in v. It refuses an object member that repeats at any depth, a field that
// v lacks, and any data after the value but white space.
func Decode(data []byte, v any) error {
	if err := noRepeats(data); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("data after the JSON value")
	}
	return nil
}

func noRepeats(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := value(dec); err != nil {
		return err
	}
	return nil
}

func value(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	d, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	seen := map[string]bool{}
	for dec.More() {
		if d == '{' {
			name, err := dec.Token()
			if err != nil {
				return err
			}
			if seen[name.(string)] {
				return fmt.Errorf("the member %q repeats", name)
			}
			seen[name.(string)] = true
		}
		if err := value(dec); err != nil {
			return err
		}
	}
	_, err = dec.Token()
	return err
}
