//go:build cgo

package sqlutil

import (
	"context"
	stdsql "database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/sql"
	"github.com/upfluence/sql/internal/spantest"
)

func sqliteSpan(name string, kind record.Kind, sc record.SpanContext, opts ...spantest.SpanOption) record.Span {
	return spantest.Span(
		name,
		sc,
		append(
			[]spantest.SpanOption{
				spantest.WithKind(kind),
				spantest.WithAttributes(record.String("db.system.name", "sqlite")),
			},
			opts...,
		)...,
	)
}

func statementSpan(op, method, query string, sc record.SpanContext, opts ...spantest.SpanOption) record.Span {
	return sqliteSpan(
		op,
		record.KindClient,
		sc,
		append(
			[]spantest.SpanOption{
				spantest.WithAttributes(
					record.String("sql.method", method),
					record.String("db.operation.name", op),
					record.String("db.query.text", query),
				),
			},
			opts...,
		)...,
	)
}

func waitSpan(sc, parent record.SpanContext, opts ...spantest.SpanOption) record.Span {
	return sqliteSpan(
		"db.client.connection.wait",
		record.KindInternal,
		sc,
		append([]spantest.SpanOption{spantest.WithParent(parent)}, opts...)...,
	)
}

func TestWithTracer(t *testing.T) {
	var (
		ctx = t.Context()
		r   = spantest.NewRecorder()

		ns [2]int
	)

	db, err := Open(
		WithMaster(
			"sqlite3",
			":memory:",
			WithMaxOpenConns(1),
			WithStdDBCallback(func(db *stdsql.DB) {
				t.Cleanup(func() { assert.NoError(t, db.Close()) })
			}),
		),
		WithTracer(r.Tracer),
	)

	require.NoError(t, err)

	// Opens the connection.
	require.NoError(t, db.QueryRow(ctx, "SELECT 1").Scan(&ns[0]))

	// Reuses the connection.
	require.NoError(t, db.QueryRow(ctx, "SELECT 2").Scan(&ns[1]))

	tx, err := db.BeginTx(ctx, sql.TxOptions{})

	require.NoError(t, err)

	// Waits for the connection held by the transaction.
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()

	_, err = db.Exec(waitCtx, "UPDATE foo SET bar = 1")

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, tx.Rollback())

	assert.Equal(t, [2]int{1, 2}, ns)
	assert.Equal(
		t,
		[]record.Span{
			sqliteSpan(
				"BEGIN",
				record.KindClient,
				spantest.SpanContext(3, 6),
				spantest.WithAttributes(
					record.String("sql.method", "begin_tx"),
					record.String("db.transaction.outcome", "rollback"),
				),
			),
			statementSpan("SELECT", "query_row", "SELECT 1", spantest.SpanContext(1, 1)),
			statementSpan("SELECT", "query_row", "SELECT 2", spantest.SpanContext(2, 4)),
			statementSpan(
				"UPDATE",
				"exec",
				"UPDATE foo SET bar = 1",
				spantest.SpanContext(4, 8),
				spantest.WithError(context.DeadlineExceeded),
			),
			sqliteSpan(
				"db.client.connection.create",
				record.KindClient,
				spantest.SpanContext(1, 3),
				spantest.WithParent(spantest.SpanContext(1, 2)),
			),
			waitSpan(spantest.SpanContext(1, 2), spantest.SpanContext(1, 1)),
			waitSpan(spantest.SpanContext(2, 5), spantest.SpanContext(2, 4)),
			waitSpan(spantest.SpanContext(3, 7), spantest.SpanContext(3, 6)),
			waitSpan(
				spantest.SpanContext(4, 9),
				spantest.SpanContext(4, 8),
				spantest.WithError(context.DeadlineExceeded),
			),
		},
		r.Spans(),
	)
}
