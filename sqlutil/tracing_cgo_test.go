//go:build cgo

package sqlutil

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
	"github.com/upfluence/tracing/tracingtest"

	"github.com/upfluence/sql"
)

func TestWithTracer(t *testing.T) {
	var (
		ctx = context.Background()
		t0  = time.Date(2026, time.December, 10, 0, 0, 0, 0, time.UTC)

		collector = tracingtest.NewCollector()
		tracer    = tracing.NewTracer(
			tracing.WithCollector(collector),
			tracing.WithIDGenerator(tracingtest.NewIDGenerator()),
			tracing.WithClock(tracingtest.NewClock(t0)),
		)

		system = record.String("db.system.name", "sqlite")
		n      int
	)

	sc := func(traceID, spanID uint64) record.SpanContext {
		return record.SpanContext{
			TraceID:    tracingtest.TraceID(traceID),
			SpanID:     tracingtest.SpanID(spanID),
			TraceFlags: record.FlagsSampled,
		}
	}

	span := func(name string, kind record.Kind, sc, parent record.SpanContext, attrs ...record.Attribute) record.Span {
		return record.Span{
			Name:        name,
			Kind:        kind,
			SpanContext: sc,
			Parent:      parent,
			StartTime:   t0,
			EndTime:     t0,
			Attributes:  append([]record.Attribute{system}, attrs...),
		}
	}

	statement := func(name, method, query string, sc record.SpanContext) record.Span {
		return span(
			name,
			record.KindClient,
			sc,
			record.SpanContext{},
			record.String("sql.method", method),
			record.String("db.operation.name", name),
			record.String("db.query.text", query),
		)
	}

	wait := func(sc, parent record.SpanContext) record.Span {
		return span("db.client.connection.wait", record.KindInternal, sc, parent)
	}

	withDeadlineExceeded := func(s record.Span) record.Span {
		msg := context.DeadlineExceeded.Error()

		s.Attributes = append(
			s.Attributes,
			record.String("error.type", "context.deadlineExceededError"),
		)

		s.Events = []record.Event{
			{
				Name: "exception",
				Time: t0,
				Attributes: []record.Attribute{
					record.String("exception.message", msg),
					record.String("exception.type", "context.deadlineExceededError"),
				},
			},
		}

		s.Status = record.Status{Code: record.StatusError, Description: msg}

		return s
	}

	db, err := Open(
		WithMaster("sqlite3", ":memory:", WithMaxOpenConns(1)),
		WithTracer(tracer),
	)

	require.NoError(t, err)

	// Opens the connection.
	require.NoError(t, db.QueryRow(ctx, "SELECT 1").Scan(&n))

	// Reuses the connection.
	require.NoError(t, db.QueryRow(ctx, "SELECT 2").Scan(&n))

	tx, err := db.BeginTx(ctx, sql.TxOptions{})

	require.NoError(t, err)

	// Waits for the connection held by the transaction.
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()

	_, err = db.Exec(waitCtx, "UPDATE foo SET bar = 1")

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, tx.Rollback())

	assert.Equal(
		t,
		[]record.Span{
			span(
				"BEGIN",
				record.KindClient,
				sc(3, 6),
				record.SpanContext{},
				record.String("sql.method", "begin_tx"),
				record.String("db.transaction.outcome", "rollback"),
			),
			statement("SELECT", "query_row", "SELECT 1", sc(1, 1)),
			statement("SELECT", "query_row", "SELECT 2", sc(2, 4)),
			withDeadlineExceeded(
				statement("UPDATE", "exec", "UPDATE foo SET bar = 1", sc(4, 8)),
			),
			span("db.client.connection.create", record.KindClient, sc(1, 3), sc(1, 2)),
			wait(sc(1, 2), sc(1, 1)),
			wait(sc(2, 5), sc(2, 4)),
			wait(sc(3, 7), sc(3, 6)),
			withDeadlineExceeded(wait(sc(4, 9), sc(4, 8))),
		},
		collector.Spans(),
	)
}
