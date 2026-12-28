package sqlutil

import (
	"slices"

	"github.com/upfluence/tracing"

	ttracing "github.com/upfluence/sql/middleware/tracing"
)

// WithTracer traces the statements, the transactions and the connections of
// each database with tracer. The statement spans tell apart the time spent
// waiting for a connection, opening it included, from the time spent
// running the query. A nil tracer or tracing.NoopTracer leaves the databases
// opened as without WithTracer.
func WithTracer(t tracing.Tracer, opts ...ttracing.Option) Option {
	if t == nil || t == tracing.NoopTracer {
		return func(*builder) {}
	}

	f := ttracing.NewFactory(
		t,
		append(slices.Clone(opts), ttracing.WithConnectionWait())...,
	)

	return WithGlobalDBOptions(WithConnectorMiddleware(f), WithDBMiddleware(f))
}
