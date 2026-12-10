// Package otlpwire reads the few protobuf fields of OTLP trace requests and answers that the span relay needs.
package otlpwire

import (
	"encoding/binary"
	"math"
	"unicode/utf8"
)

type msgType int

const (
	tRequest msgType = iota
	tResourceSpans
	tResource
	tScopeSpans
	tScope
	tSpan
	tEvent
	tLink
	tStatus
	tKeyValue
	tAnyValue
	tArray
	tKeyValueList
	tEntityRef
	tResponse
	tPartial
)

type kind int

const (
	raw kind = iota
	str
	msg
)

type rule struct {
	kind kind
	sub  msgType
}

const maxDepth = 32

var rules = map[msgType]map[int]rule{
	tRequest:       {1: {msg, tResourceSpans}},
	tResourceSpans: {1: {msg, tResource}, 2: {msg, tScopeSpans}, 3: {str, 0}},
	tResource:      {1: {msg, tKeyValue}, 3: {msg, tEntityRef}},
	tEntityRef:     {1: {str, 0}, 2: {str, 0}, 3: {str, 0}, 4: {str, 0}},
	tScopeSpans:    {1: {msg, tScope}, 2: {msg, tSpan}, 3: {str, 0}},
	tScope:         {1: {str, 0}, 2: {str, 0}, 3: {msg, tKeyValue}},
	tSpan:          {1: {raw, 0}, 2: {raw, 0}, 3: {str, 0}, 4: {raw, 0}, 5: {str, 0}, 9: {msg, tKeyValue}, 11: {msg, tEvent}, 13: {msg, tLink}, 15: {msg, tStatus}},
	tEvent:         {2: {str, 0}, 3: {msg, tKeyValue}},
	tLink:          {1: {raw, 0}, 2: {raw, 0}, 3: {str, 0}, 4: {msg, tKeyValue}},
	tStatus:        {2: {str, 0}},
	tKeyValue:      {1: {str, 0}, 2: {msg, tAnyValue}},
	tAnyValue:      {1: {str, 0}, 5: {msg, tArray}, 6: {msg, tKeyValueList}, 7: {raw, 0}},
	tArray:         {1: {msg, tAnyValue}},
	tKeyValueList:  {1: {msg, tKeyValue}},
	tResponse:      {1: {msg, tPartial}},
	tPartial:       {2: {str, 0}},
}

func valid(m msgType, b []byte, depth int) bool {
	if depth > maxDepth {
		return false
	}
	return each(b, func(num, wire int, sub []byte) bool {
		r, ok := rules[m][num]
		if !ok {
			return true
		}
		if wire != 2 {
			return false
		}
		switch r.kind {
		case str:
			return utf8.Valid(sub)
		case msg:
			return valid(r.sub, sub, depth+1)
		}
		return true
	})
}

// SpanCount returns the spans of an ExportTraceServiceRequest, and false when the request is not well formed: the
// messages of the trace data model and their strings are checked, to a depth of 32, and unknown fields only by their
// framing. A batch is the concatenation of requests, so one request that is not well formed would make a collector
// refuse them all.
func SpanCount(b []byte) (int, bool) {
	n, ok := 0, len(b) > 0 && valid(tRequest, b, 0)
	ok = ok && each(b, func(num, wire int, sub []byte) bool {
		if num != 1 || wire != 2 {
			return true
		}
		return each(sub, func(num, wire int, sub []byte) bool {
			if num != 2 || wire != 2 {
				return true
			}
			return each(sub, func(num, wire int, sub []byte) bool {
				if num != 2 || wire != 2 {
					return true
				}
				n++
				return each(sub, func(int, int, []byte) bool { return true })
			})
		})
	})
	return n, ok
}

// RejectedSpans reads partial_success.rejected_spans of an ExportTraceServiceResponse, and false when the answer is not
// well formed.
func RejectedSpans(b []byte) (int64, bool) {
	var rejected int64
	ok := valid(tResponse, b, 0) && each(b, func(num, wire int, sub []byte) bool {
		if num != 1 || wire != 2 {
			return true
		}
		return eachVarint(sub, func(num int, v uint64) {
			if num == 1 {
				rejected = int64(min(v, math.MaxInt64))
			}
		})
	})
	return rejected, ok
}

func each(b []byte, f func(num, wire int, sub []byte) bool) bool {
	for len(b) > 0 {
		num, wire, v, rest, ok := field(b)
		if !ok {
			return false
		}
		var sub []byte
		if wire == 2 {
			sub = b[len(b)-len(rest)-int(v) : len(b)-len(rest)]
		}
		if !f(num, wire, sub) {
			return false
		}
		b = rest
	}
	return true
}

func eachVarint(b []byte, f func(num int, v uint64)) bool {
	for len(b) > 0 {
		num, wire, v, rest, ok := field(b)
		if !ok {
			return false
		}
		if wire == 0 {
			f(num, v)
		}
		b = rest
	}
	return true
}

func field(b []byte) (num, wire int, v uint64, rest []byte, ok bool) {
	tag, n := binary.Uvarint(b)
	if n <= 0 || tag>>3 == 0 || tag>>3 >= 1<<29 {
		return 0, 0, 0, nil, false
	}
	num, wire, b = int(tag>>3), int(tag&7), b[n:]
	switch wire {
	case 0:
		v, n = binary.Uvarint(b)
		if n <= 0 {
			return 0, 0, 0, nil, false
		}
		return num, wire, v, b[n:], true
	case 1:
		return num, wire, 0, b[min(8, len(b)):], len(b) >= 8
	case 5:
		return num, wire, 0, b[min(4, len(b)):], len(b) >= 4
	case 2:
		l, n := binary.Uvarint(b)
		if n <= 0 || l > uint64(len(b)-n) {
			return 0, 0, 0, nil, false
		}
		return num, wire, l, b[n+int(l):], true
	}
	return 0, 0, 0, nil, false
}
