package ydb

import (
	"context"
	"testing"

	otelTrace "go.opentelemetry.io/otel/trace"
)

func TestSpanIsSampled(t *testing.T) {
	for _, tt := range []struct {
		name  string
		flags otelTrace.TraceFlags
		want  bool
	}{
		{name: "sampled", flags: otelTrace.FlagsSampled, want: true},
		{name: "not sampled", flags: 0, want: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sc := otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
				TraceID:    otelTrace.TraceID{0x8e, 0x37, 0x90, 0x82},
				SpanID:     otelTrace.SpanID{0x72, 0x9d, 0x84, 0x7c},
				TraceFlags: tt.flags,
			})
			s := &span{span: otelTrace.SpanFromContext(otelTrace.ContextWithSpanContext(context.Background(), sc))}

			if got := s.IsSampled(); got != tt.want {
				t.Fatalf("IsSampled() = %v, want %v", got, tt.want)
			}
		})
	}
}
