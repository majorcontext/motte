package otlpwire

import (
	"testing"

	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestSpanCountAcceptsOnlyWellFormedRequests(t *testing.T) {
	t.Parallel()
	wrap := func(num byte, b string) string { return string([]byte{num<<3 | 2, byte(len(b))}) + b }
	span := wrap(2, "\x2a\x01n")
	req := wrap(1, wrap(2, span+span))
	if n, ok := SpanCount([]byte(req)); !ok || n != 2 {
		t.Errorf("SpanCount = %d, %v; want 2, true", n, ok)
	}
	for _, bad := range []string{"", "\x0a\x05ab", "\x00\x01", "\x0b", "\x0a\x04\x12\x02\x12\x09", "\x80\x80\x80\x80\x10\x01"} {
		if _, ok := SpanCount([]byte(bad)); ok {
			t.Errorf("SpanCount(%q) accepted", bad)
		}
	}
}

func TestRejectedSpansReadsPartialSuccessAndRefusesTruncation(t *testing.T) {
	t.Parallel()
	if n, ok := RejectedSpans([]byte{0x0a, 0x02, 0x08, 0x03}); !ok || n != 3 {
		t.Errorf("RejectedSpans = %d, %v; want 3, true", n, ok)
	}
	if n, ok := RejectedSpans([]byte{0x0a, 0x0b, 0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}); !ok || n != 1<<63-1 {
		t.Errorf("RejectedSpans of a huge value = %d, %v; want the largest int64", n, ok)
	}
	if _, ok := RejectedSpans([]byte{0x0a, 0x05, 0x08}); ok {
		t.Error("a truncated answer was accepted")
	}
}

func TestSpanCountRefusesAnInvalidResourceAttributeAndAKeyThatIsNotUTF8(t *testing.T) {
	t.Parallel()
	wrap := func(num byte, b string) string { return string([]byte{num<<3 | 2, byte(len(b))}) + b }
	span := wrap(2, "\x2a\x01n")
	badKey := wrap(1, "\xff")
	for name, resource := range map[string]string{"key not UTF-8": wrap(1, badKey), "entity reference with a key that is not UTF-8": wrap(3, wrap(3, "\xff")), "attribute value cut short": wrap(1, wrap(2, "\x0a\x05"))} {
		req := wrap(1, wrap(1, resource)+wrap(2, span))
		if _, ok := SpanCount([]byte(req)); ok {
			t.Errorf("%s: a request with a bad resource was accepted", name)
		}
	}
	good := wrap(1, wrap(1, wrap(1, wrap(1, "k")+wrap(2, wrap(1, "v"))))+wrap(2, span))
	if n, ok := SpanCount([]byte(good)); !ok || n != 1 {
		t.Errorf("SpanCount of a request with a resource attribute = %d, %v; want 1, true", n, ok)
	}
}

func TestSpanCountAgreesWithTheGeneratedDecoderOnWhatItAccepts(t *testing.T) {
	t.Parallel()
	wrap := func(num byte, b string) string { return string([]byte{num<<3 | 2, byte(len(b))}) + b }
	span := wrap(2, "\x2a\x01n")
	kv := func(key string) string { return wrap(1, key) }
	cases := map[string]string{
		"good":                       wrap(1, wrap(2, span)),
		"bad entity id":              wrap(1, wrap(1, wrap(3, wrap(3, "\xff")))+wrap(2, span)),
		"bad span attribute key":     wrap(1, wrap(2, wrap(2, "\x4a\x03\x0a\x01\xff"))),
		"bad event name":             wrap(1, wrap(2, wrap(2, wrap(11, wrap(2, "\xff"))))),
		"bad link attribute":         wrap(1, wrap(2, wrap(2, wrap(13, wrap(4, kv("\xff")))))),
		"bad status message":         wrap(1, wrap(2, wrap(2, wrap(15, wrap(2, "\xff"))))),
		"bad nested any value":       wrap(1, wrap(1, wrap(1, kv("k")+wrap(2, wrap(5, wrap(1, wrap(1, "\xff"))))))+wrap(2, span)),
		"bad scope version":          wrap(1, wrap(2, wrap(1, wrap(2, "\xff"))+span)),
		"bad schema url":             wrap(1, wrap(3, "\xff")+wrap(2, span)),
		"wrong wire type for a name": wrap(1, wrap(2, wrap(2, "\x28\x01"))),
	}
	for name, body := range cases {
		_, ours := SpanCount([]byte(body))
		var req coltrace.ExportTraceServiceRequest
		theirs := proto.Unmarshal([]byte(body), &req) == nil
		if ours && !theirs {
			t.Errorf("%s: accepted, but the generated decoder refuses it", name)
		}
		if name != "good" && ours {
			t.Errorf("%s: accepted", name)
		}
		if name == "good" && (!ours || !theirs) {
			t.Errorf("good request: ours %v, generated decoder %v; want both to accept", ours, theirs)
		}
	}
}
