package strictjson

import "testing"

func TestDecodeRefusesWhatParsersDisagreeOn(t *testing.T) {
	t.Parallel()
	type doc struct {
		A int              `json:"a"`
		B []map[string]int `json:"b"`
	}
	for name, in := range map[string]string{
		"repeat":            `{"a":1,"a":2}`,
		"repeat in a list":  `{"b":[{"x":1,"x":2}]}`,
		"repeat after nest": `{"b":[{"x":1}],"a":1,"a":2}`,
		"unknown field":     `{"c":1}`,
		"trailing garbage":  `{"a":1} x`,
		"second value":      `{"a":1}{"a":2}`,
		"not an object":     `[]`,
	} {
		var d doc
		if err := Decode([]byte(in), &d); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	var d doc
	if err := Decode([]byte(" {\"a\":1,\"b\":[{\"x\":1},{\"x\":2}]}\n\t "), &d); err != nil || d.A != 1 || len(d.B) != 2 {
		t.Errorf("a good value: %+v, %v", d, err)
	}
}
