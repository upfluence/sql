package tracing

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/errors"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
	"github.com/upfluence/tracing/tracingtest"

	"github.com/upfluence/sql"
	"github.com/upfluence/sql/backend/static"
)

const (
	insertQuery = "INSERT INTO foo(bar) VALUES ($1)"
	selectQuery = "SELECT bar FROM foo WHERE id = $1"
	updateQuery = "UPDATE foo SET bar = $1"
)

var (
	t0 = time.Date(2026, time.December, 9, 0, 0, 0, 0, time.UTC)

	remoteParent = record.SpanContext{
		TraceID:    tracingtest.TraceID(42),
		SpanID:     tracingtest.SpanID(42),
		TraceFlags: record.FlagsSampled,
		Remote:     true,
	}
)

type testError struct{}

func (testError) Error() string { return "boom" }

func newTracer() (tracing.Tracer, *tracingtest.Collector) {
	collector := tracingtest.NewCollector()
	tracer := tracing.NewTracer(
		tracing.WithCollector(collector),
		tracing.WithIDGenerator(tracingtest.NewIDGenerator()),
		tracing.WithClock(tracingtest.NewClock(t0)),
	)

	return tracer, collector
}

func withRemoteParent(ctx context.Context) context.Context {
	return tracing.ContextWithRemoteSpanContext(ctx, remoteParent)
}

func spanContext(traceID, spanID uint64) record.SpanContext {
	return record.SpanContext{
		TraceID:    tracingtest.TraceID(traceID),
		SpanID:     tracingtest.SpanID(spanID),
		TraceFlags: record.FlagsSampled,
	}
}

func newSpan(name string, kind record.Kind, sc record.SpanContext, attrs ...record.Attribute) record.Span {
	return record.Span{
		Name:        name,
		Kind:        kind,
		SpanContext: sc,
		StartTime:   t0,
		EndTime:     t0,
		Attributes: append(
			[]record.Attribute{record.String("db.system.name", "sqltest")},
			attrs...,
		),
	}
}

// statementSpan returns the span of a statement, named after op. The
// db.operation.name and db.query.text attributes are left out when op and
// query are empty.
func statementSpan(method, op, query string, sc record.SpanContext, extra ...record.Attribute) record.Span {
	attrs := []record.Attribute{record.String("sql.method", method)}

	if op != "" {
		attrs = append(attrs, record.String("db.operation.name", op))
	}

	if query != "" {
		attrs = append(attrs, record.String("db.query.text", query))
	}

	return newSpan(op, record.KindClient, sc, append(attrs, extra...)...)
}

// txSpan returns the span of a transaction, without db.transaction.outcome
// when outcome is empty.
func txSpan(outcome string, sc record.SpanContext) record.Span {
	attrs := []record.Attribute{record.String("sql.method", "begin_tx")}

	if outcome != "" {
		attrs = append(attrs, record.String("db.transaction.outcome", outcome))
	}

	return newSpan("BEGIN", record.KindClient, sc, attrs...)
}

func waitSpan(sc, parent record.SpanContext) record.Span {
	return withParent(
		newSpan("db.client.connection.wait", record.KindInternal, sc),
		parent,
	)
}

func rowsAttribute(n int) record.Attribute {
	return record.Int("db.response.returned_rows", n)
}

func withName(s record.Span, name string) record.Span {
	s.Name = name

	return s
}

func withParent(s record.Span, parent record.SpanContext) record.Span {
	s.Parent = parent

	return s
}

// withError adds what endSpan records for err, whose cause is a testError.
func withError(s record.Span, msg string) record.Span {
	s.Attributes = append(
		s.Attributes,
		record.String("error.type", "tracing.testError"),
	)

	s.Events = []record.Event{
		{
			Name: "exception",
			Time: t0,
			Attributes: []record.Attribute{
				record.String("exception.message", msg),
				record.String("exception.type", "tracing.testError"),
			},
		},
	}

	s.Status = record.Status{Code: record.StatusError, Description: msg}

	return s
}

func beginTx(t *testing.T, db sql.DB) sql.Tx {
	t.Helper()

	tx, err := db.BeginTx(t.Context(), sql.TxOptions{})

	require.NoError(t, err)

	return tx
}

func scrollCursor(t *testing.T, db sql.DB) error {
	t.Helper()

	c, err := db.Query(t.Context(), selectQuery, 42)

	require.NoError(t, err)

	return sql.ScrollCursor(c, func(s sql.Scanner) error { return s.Scan() })
}

func exec(ctx context.Context, q sql.Queryer) error {
	_, err := q.Exec(ctx, updateQuery, 42)

	return err
}

func TestMiddleware(t *testing.T) {
	var (
		insertSpan   = statementSpan("exec", "INSERT", insertQuery, spanContext(1, 1))
		queryRowSpan = statementSpan("query_row", "SELECT", selectQuery, spanContext(1, 1))
		querySpan    = statementSpan("query", "SELECT", selectQuery, spanContext(1, 1))

		rowsSpan = func(n int) record.Span {
			return statementSpan(
				"query",
				"SELECT",
				selectQuery,
				spanContext(1, 1),
				rowsAttribute(n),
			)
		}

		cursorDB = func(c *static.MultipleCursor) *static.DB {
			return &static.DB{Queryer: static.Queryer{QueryScanner: c}}
		}
	)

	for _, tt := range []struct {
		name string

		haveDB   *static.DB
		haveOpts []Option
		haveCall func(*testing.T, sql.DB)

		want []record.Span
	}{
		{
			name:   "exec",
			haveDB: &static.DB{},
			haveCall: func(t *testing.T, db sql.DB) {
				_, err := db.Exec(t.Context(), insertQuery, 42)

				assert.NoError(t, err)
			},
			want: []record.Span{insertSpan},
		},
		{
			name:   "exec of an unknown statement named after the method",
			haveDB: &static.DB{},
			haveCall: func(t *testing.T, db sql.DB) {
				_, err := db.Exec(t.Context(), "CREATE TABLE foo()")

				assert.NoError(t, err)
			},
			want: []record.Span{
				withName(
					statementSpan("exec", "", "CREATE TABLE foo()", spanContext(1, 1)),
					"exec",
				),
			},
		},
		{
			name: "exec error",
			haveDB: &static.DB{
				Queryer: static.Queryer{ExecErr: errors.Wrap(testError{}, "exec")},
			},
			haveCall: func(t *testing.T, db sql.DB) {
				_, err := db.Exec(t.Context(), insertQuery, 42)

				assert.ErrorIs(t, err, testError{})
			},
			want: []record.Span{withError(insertSpan, "exec: boom")},
		},
		{
			name:     "without query text",
			haveDB:   &static.DB{},
			haveOpts: []Option{WithoutQueryText()},
			haveCall: func(t *testing.T, db sql.DB) {
				_, err := db.Exec(t.Context(), insertQuery, 42)

				assert.NoError(t, err)
			},
			want: []record.Span{
				statementSpan("exec", "INSERT", "", spanContext(1, 1)),
			},
		},
		{
			name:   "custom name and attributes",
			haveDB: &static.DB{},
			haveOpts: []Option{
				WithSpanNameFormatter(
					func(m, _ string) string { return "custom." + m },
				),
				WithAttributes(record.String("db.namespace", "foo")),
			},
			haveCall: func(t *testing.T, db sql.DB) {
				_, err := db.Exec(t.Context(), insertQuery, 42)

				assert.NoError(t, err)
			},
			want: []record.Span{
				withName(
					statementSpan(
						"exec",
						"INSERT",
						insertQuery,
						spanContext(1, 1),
						record.String("db.namespace", "foo"),
					),
					"custom.exec",
				),
			},
		},
		{
			name:   "child of the context span",
			haveDB: &static.DB{},
			haveCall: func(t *testing.T, db sql.DB) {
				_, err := db.Exec(withRemoteParent(t.Context()), insertQuery, 42)

				assert.NoError(t, err)
			},
			want: []record.Span{
				withParent(
					statementSpan("exec", "INSERT", insertQuery, spanContext(42, 1)),
					remoteParent,
				),
			},
		},
		{
			name:   "query row",
			haveDB: &static.DB{Queryer: static.Queryer{QueryRowScanner: static.Scanner{}}},
			haveCall: func(t *testing.T, db sql.DB) {
				assert.NoError(t, db.QueryRow(t.Context(), selectQuery, 42).Scan())
			},
			want: []record.Span{queryRowSpan},
		},
		{
			name:   "query row not scanned",
			haveDB: &static.DB{Queryer: static.Queryer{QueryRowScanner: static.Scanner{}}},
			haveCall: func(t *testing.T, db sql.DB) {
				db.QueryRow(t.Context(), selectQuery, 42)
			},
		},
		{
			name: "query row without rows",
			haveDB: &static.DB{
				Queryer: static.Queryer{
					QueryRowScanner: static.Scanner{Err: sql.ErrNoRows},
				},
			},
			haveCall: func(t *testing.T, db sql.DB) {
				err := db.QueryRow(t.Context(), selectQuery, 42).Scan()

				assert.Equal(t, sql.ErrNoRows, err)
			},
			want: []record.Span{queryRowSpan},
		},
		{
			name: "query row error",
			haveDB: &static.DB{
				Queryer: static.Queryer{
					QueryRowScanner: static.Scanner{Err: testError{}},
				},
			},
			haveCall: func(t *testing.T, db sql.DB) {
				err := db.QueryRow(t.Context(), selectQuery, 42).Scan()

				assert.Equal(t, testError{}, err)
			},
			want: []record.Span{withError(queryRowSpan, "boom")},
		},
		{
			name:   "query error",
			haveDB: &static.DB{Queryer: static.Queryer{QueryErr: testError{}}},
			haveCall: func(t *testing.T, db sql.DB) {
				_, err := db.Query(t.Context(), selectQuery, 42)

				assert.Equal(t, testError{}, err)
			},
			want: []record.Span{withError(querySpan, "boom")},
		},
		{
			name:   "query not consumed",
			haveDB: cursorDB(&static.MultipleCursor{Scanners: []static.Scanner{{}}}),
			haveCall: func(t *testing.T, db sql.DB) {
				_, err := db.Query(t.Context(), selectQuery, 42)

				assert.NoError(t, err)
			},
		},
		{
			name: "query scrolled",
			haveDB: cursorDB(
				&static.MultipleCursor{Scanners: []static.Scanner{{}, {}}},
			),
			haveCall: func(t *testing.T, db sql.DB) {
				assert.NoError(t, scrollCursor(t, db))
			},
			want: []record.Span{rowsSpan(2)},
		},
		{
			name: "query scan error",
			haveDB: cursorDB(
				&static.MultipleCursor{
					Scanners: []static.Scanner{{}, {Err: testError{}}},
				},
			),
			haveCall: func(t *testing.T, db sql.DB) {
				assert.Equal(t, testError{}, scrollCursor(t, db))
			},
			want: []record.Span{withError(rowsSpan(1), "boom")},
		},
		{
			name: "query cursor error",
			haveDB: cursorDB(
				&static.MultipleCursor{
					Scanners:    []static.Scanner{{}},
					ReturnedErr: testError{},
				},
			),
			haveCall: func(t *testing.T, db sql.DB) {
				assert.Equal(t, testError{}, scrollCursor(t, db))
			},
			want: []record.Span{withError(rowsSpan(1), "boom")},
		},
		{
			name:   "query err before the end",
			haveDB: cursorDB(&static.MultipleCursor{Scanners: []static.Scanner{{}}}),
			haveCall: func(t *testing.T, db sql.DB) {
				c, err := db.Query(t.Context(), selectQuery, 42)

				require.NoError(t, err)
				assert.NoError(t, c.Err())
			},
			want: []record.Span{rowsSpan(0)},
		},
		{
			name: "query close error",
			haveDB: cursorDB(
				&static.MultipleCursor{
					Scanners: []static.Scanner{{}},
					CloseErr: testError{},
				},
			),
			haveCall: func(t *testing.T, db sql.DB) {
				c, err := db.Query(t.Context(), selectQuery, 42)

				require.NoError(t, err)
				assert.Equal(t, testError{}, c.Close())
			},
			want: []record.Span{withError(rowsSpan(0), "boom")},
		},
		{
			name:   "begin error",
			haveDB: &static.DB{TxErr: testError{}},
			haveCall: func(t *testing.T, db sql.DB) {
				_, err := db.BeginTx(t.Context(), sql.TxOptions{})

				assert.Equal(t, testError{}, err)
			},
			want: []record.Span{withError(txSpan("", spanContext(1, 1)), "boom")},
		},
		{
			name:   "commit",
			haveDB: &static.DB{Tx: &static.Tx{}},
			haveCall: func(t *testing.T, db sql.DB) {
				tx := beginTx(t, db)

				assert.NoError(t, tx.Commit())
				assert.NoError(t, tx.Rollback(), "ignored once ended")
			},
			want: []record.Span{txSpan("commit", spanContext(1, 1))},
		},
		{
			name:   "commit error",
			haveDB: &static.DB{Tx: &static.Tx{CommitErr: testError{}}},
			haveCall: func(t *testing.T, db sql.DB) {
				assert.Equal(t, testError{}, beginTx(t, db).Commit())
			},
			want: []record.Span{
				withError(txSpan("commit", spanContext(1, 1)), "boom"),
			},
		},
		{
			name:   "rollback error",
			haveDB: &static.DB{Tx: &static.Tx{RollbackErr: testError{}}},
			haveCall: func(t *testing.T, db sql.DB) {
				assert.Equal(t, testError{}, beginTx(t, db).Rollback())
			},
			want: []record.Span{
				withError(txSpan("rollback", spanContext(1, 1)), "boom"),
			},
		},
		{
			name:   "statements are children of the transaction",
			haveDB: &static.DB{Tx: &static.Tx{}},
			haveCall: func(t *testing.T, db sql.DB) {
				ctx := withRemoteParent(t.Context())
				tx, err := db.BeginTx(ctx, sql.TxOptions{})

				require.NoError(t, err)

				assert.NoError(t, exec(ctx, tx))
				assert.NoError(t, tx.Rollback())
			},
			want: []record.Span{
				withParent(txSpan("rollback", spanContext(42, 1)), remoteParent),
				withParent(
					statementSpan("exec", "UPDATE", updateQuery, spanContext(42, 2)),
					spanContext(42, 1),
				),
			},
		},
		{
			name:   "statements keep a span started by the caller",
			haveDB: &static.DB{Tx: &static.Tx{}},
			haveCall: func(t *testing.T, db sql.DB) {
				tx := beginTx(t, db)

				assert.NoError(t, exec(withRemoteParent(t.Context()), tx))
				assert.NoError(t, tx.Rollback())
			},
			want: []record.Span{
				txSpan("rollback", spanContext(1, 1)),
				withParent(
					statementSpan("exec", "UPDATE", updateQuery, spanContext(42, 2)),
					remoteParent,
				),
			},
		},
		{
			name:     "connection wait",
			haveDB:   &static.DB{},
			haveOpts: []Option{WithConnectionWait()},
			haveCall: func(t *testing.T, db sql.DB) {
				_, err := db.Exec(t.Context(), insertQuery, 42)

				assert.NoError(t, err)
			},
			want: []record.Span{
				insertSpan,
				waitSpan(spanContext(1, 2), spanContext(1, 1)),
			},
		},
		{
			name: "connection wait error",
			haveDB: &static.DB{
				Queryer: static.Queryer{QueryRowScanner: static.Scanner{Err: testError{}}},
			},
			haveOpts: []Option{WithConnectionWait()},
			haveCall: func(t *testing.T, db sql.DB) {
				err := db.QueryRow(t.Context(), selectQuery, 42).Scan()

				assert.Equal(t, testError{}, err)
			},
			want: []record.Span{
				withError(queryRowSpan, "boom"),
				withError(waitSpan(spanContext(1, 2), spanContext(1, 1)), "boom"),
			},
		},
		{
			name:     "connection wait of a transaction",
			haveDB:   &static.DB{Tx: &static.Tx{}},
			haveOpts: []Option{WithConnectionWait()},
			haveCall: func(t *testing.T, db sql.DB) {
				tx := beginTx(t, db)

				assert.NoError(t, exec(t.Context(), tx))
				assert.NoError(t, tx.Rollback())
			},
			want: []record.Span{
				txSpan("rollback", spanContext(1, 1)),
				withParent(
					statementSpan("exec", "UPDATE", updateQuery, spanContext(1, 3)),
					spanContext(1, 1),
				),
				waitSpan(spanContext(1, 2), spanContext(1, 1)),
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tracer, collector := newTracer()
			db := NewFactory(tracer, tt.haveOpts...).Wrap(tt.haveDB)

			tt.haveCall(t, db)

			assert.Equal(t, tt.want, collector.Spans())
		})
	}
}

func TestWrapNoop(t *testing.T) {
	for _, tt := range []struct {
		name       string
		haveTracer tracing.Tracer
	}{
		{name: "nil tracer"},
		{name: "noop tracer", haveTracer: tracing.NoopTracer},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rawDB := &static.DB{}

			assert.Same(t, rawDB, NewFactory(tt.haveTracer).Wrap(rawDB))
		})
	}
}

func TestDriver(t *testing.T) {
	tracer, _ := newTracer()
	db := NewFactory(tracer).Wrap(&static.DB{Tx: &static.Tx{}})

	assert.Equal(t, "sqltest", db.Driver())
	assert.Equal(t, "sqltest", sql.DriverOf(beginTx(t, db)))
}

func TestSystemName(t *testing.T) {
	for _, tt := range []struct {
		name       string
		haveDriver string
		want       string
	}{
		{name: "postgres", haveDriver: "postgres", want: "postgresql"},
		{name: "sqlite", haveDriver: "sqlite3", want: "sqlite"},
		{name: "other driver", haveDriver: "mysql", want: "mysql"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, systemName(tt.haveDriver))
		})
	}
}
