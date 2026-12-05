package observeflow

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/trace"

	observeflowv1 "github.com/ObserveFlow/observeflow-proto/observeflow/v1"
)

type stringer struct{}

func (stringer) String() string { return "from String" }

type panicky struct{}

func (*panicky) String() string { panic("nil receiver") }

func TestAttributeValue(t *testing.T) {
	when := time.Date(2026, 11, 12, 8, 58, 49, 0, time.UTC)
	var nilPanicky *panicky
	tests := []struct {
		in   any
		want *observeflowv1.AttributeValue
	}{
		{"text", str("text")},
		{true, &observeflowv1.AttributeValue{Kind: &observeflowv1.AttributeValue_BoolValue{BoolValue: true}}},
		{42, integer(42)},
		{int8(-8), integer(-8)},
		{uint32(7), integer(7)},
		{uint64(math.MaxUint64), str("18446744073709551615")},
		{float32(1.5), &observeflowv1.AttributeValue{Kind: &observeflowv1.AttributeValue_DoubleValue{DoubleValue: 1.5}}},
		{when, str("2026-11-12T08:58:49Z")},
		{1500 * time.Millisecond, str("1.5s")},
		{nil, str("<nil>")},
		{errors.New("an error"), str("an error")},
		{stringer{}, str("from String")},
		{struct{ A int }{3}, str("{3}")},
		{[]string{"a", "b"}, str("[a b]")},
		{"bad \xff", str("bad �")},
	}
	for _, tt := range tests {
		got := attributeValue(tt.in)
		if got.String() != tt.want.String() {
			t.Errorf("attributeValue(%#v) = %v, want %v", tt.in, got, tt.want)
		}
	}
	// A String method that panics must not crash the caller.
	if got := attributeValue(nilPanicky).GetStringValue(); got == "" {
		t.Error("panicking String method produced nothing")
	}
}

func str(s string) *observeflowv1.AttributeValue {
	return &observeflowv1.AttributeValue{Kind: &observeflowv1.AttributeValue_StringValue{StringValue: s}}
}

func integer(i int64) *observeflowv1.AttributeValue {
	return &observeflowv1.AttributeValue{Kind: &observeflowv1.AttributeValue_IntValue{IntValue: i}}
}

type nilPointerError struct{ msg string }

func (e *nilPointerError) Error() string { return e.msg }

func TestErrorTextSurvivesNilPointers(t *testing.T) {
	var err *nilPointerError
	if got := errorText(err); got == "" {
		t.Error("errorText of a nil pointer error returned nothing")
	}
	if got := typeName(err); got != "*observeflow.nilPointerError" {
		t.Errorf("typeName = %q", got)
	}
}

func TestLimitAttributes(t *testing.T) {
	long := strings.Repeat("a", 200)
	attrs := map[string]*observeflowv1.AttributeValue{
		"":                       str("empty"),
		long:                     str("long"),
		long + "b":               str("collides once shortened"),
		strings.Repeat("é", 100): str("two-byte runes"), // 200 bytes
		"keep":                   str("kept"),
	}
	got := limitAttributes(attrs)
	if got.dropped != 2 || got.shortened != 2 {
		t.Errorf("trim = %+v, want 2 dropped and 2 shortened", got)
	}
	if _, ok := attrs[""]; ok {
		t.Error("empty key kept")
	}
	// Long keys are handled in sorted order, so the shorter original wins.
	if v := attrs[long[:maxAttributeKeyBytes]]; v.GetStringValue() != "long" {
		t.Errorf("shortened long key = %v", v)
	}
	if v := attrs[strings.Repeat("é", 64)]; v.GetStringValue() != "two-byte runes" {
		t.Errorf("multi-byte key not cut at a character boundary: %v", attrs)
	}
	for k := range attrs {
		if len(k) == 0 || len(k) > maxAttributeKeyBytes || !utf8.ValidString(k) {
			t.Errorf("key %q breaks the service's limits", k)
		}
	}

	many := make(map[string]*observeflowv1.AttributeValue)
	for i := range maxAttributes + 50 {
		many[fmt.Sprintf("k%03d", i)] = integer(int64(i))
	}
	if got := limitAttributes(many); got.dropped != 50 || len(many) != maxAttributes {
		t.Errorf("trim = %+v, %d attributes left", got, len(many))
	}
	if _, ok := many["k099"]; !ok {
		t.Error("kept the wrong keys: k099 should survive, the keys that sort last are dropped")
	}

	ok := map[string]*observeflowv1.AttributeValue{"a": str("1")}
	if got := limitAttributes(ok); got.any() || len(ok) != 1 {
		t.Errorf("attributes within limits were changed: %+v", got)
	}
}

func TestRedactionHappensBeforeKeysAreShortened(t *testing.T) {
	st := &state{cfg: Configuration{}.withDefaults(), filters: lowerAll(defaultParamsFilters)}
	key := strings.Repeat("x", 150) + "_password"
	p := capture(st, notice{message: "m", severity: SeverityInfo}, []any{Fields{key: "hunter2"}})
	if v := p.event.GetAttributes()[key[:maxAttributeKeyBytes]]; v.GetStringValue() != filtered {
		t.Errorf("shortened key leaked its value: %v", p.event.GetAttributes())
	}
}

func TestRedactIsCaseInsensitive(t *testing.T) {
	attrs := map[string]*observeflowv1.AttributeValue{"X-Auth-TOKEN": str("t"), "user": str("u")}
	redact(attrs, lowerAll([]string{"Token"}))
	if attrs["X-Auth-TOKEN"].GetStringValue() != filtered || attrs["user"].GetStringValue() != "u" {
		t.Errorf("attrs = %v", attrs)
	}
}

func TestContextLinksEventToSpan(t *testing.T) {
	st := &state{cfg: Configuration{}.withDefaults()}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36},
		SpanID:  trace.SpanID{0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7},
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	p := capture(st, notice{err: errors.New("boom"), severity: SeverityError}, []any{ctx})
	if p.event.GetTraceId() != "4bf92f3577b34da6a3ce929d0e0e4736" || p.event.GetSpanId() != "00f067aa0ba902b7" {
		t.Errorf("trace context = %q %q", p.event.GetTraceId(), p.event.GetSpanId())
	}
	// A context without a span adds nothing.
	p = capture(st, notice{err: errors.New("boom"), severity: SeverityError}, []any{context.Background()})
	if p.event.GetTraceId() != "" || p.event.GetSpanId() != "" {
		t.Errorf("trace context without a span = %q %q", p.event.GetTraceId(), p.event.GetSpanId())
	}
}
