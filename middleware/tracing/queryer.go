package tracing

import (
	"context"

	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/sql"
)

type queryer struct {
	sql.Queryer

	instrument instrument
	scope      *txScope
}

// startStatement starts the span of a statement and, outside of a
// transaction, the wait for its connection.
func (q *queryer) startStatement(ctx context.Context, method, query string) (context.Context, tracing.Span, *connWait) {
	ctx, span := q.instrument.startStatement(q.scope.context(ctx), method, query)

	if q.scope != nil {
		return ctx, span, nil
	}

	ctx, wait := q.instrument.startConnWait(ctx)

	return ctx, span, wait
}

func (q *queryer) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	ctx, span, wait := q.startStatement(ctx, methodExec, query)
	res, err := q.Queryer.Exec(ctx, query, args...)

	wait.end(err)
	endSpan(span, err)

	return res, err //nolint:wrapcheck
}

func (q *queryer) QueryRow(ctx context.Context, query string, args ...any) sql.Scanner {
	ctx, span, wait := q.startStatement(ctx, methodQueryRow, query)

	return &scanner{
		Scanner: q.Queryer.QueryRow(ctx, query, args...),
		span:    span,
		wait:    wait,
	}
}

func (q *queryer) Query(ctx context.Context, query string, args ...any) (sql.Cursor, error) {
	ctx, span, wait := q.startStatement(ctx, methodQuery, query)
	rawCursor, err := q.Queryer.Query(ctx, query, args...)

	wait.end(err)

	if err != nil {
		endSpan(span, err)

		return rawCursor, err //nolint:wrapcheck
	}

	return &cursor{Cursor: rawCursor, span: span}, nil
}

// txScope makes the span of a transaction the parent of its statements.
type txScope struct {
	parent record.SpanContext
	span   tracing.Span
}

// context returns a context carrying the span of the transaction when ctx
// carries the span which was current at BeginTx, ctx otherwise.
func (s *txScope) context(ctx context.Context) context.Context {
	if s == nil {
		return ctx
	}

	sc := tracing.SpanContextFromContext(ctx)

	if sc.TraceID != s.parent.TraceID || sc.SpanID != s.parent.SpanID {
		return ctx
	}

	return tracing.ContextWithSpan(ctx, s.span)
}
