package tracing

import (
	"context"
	"database/sql/driver"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/errors"
	"github.com/upfluence/errors/errtest"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/sql"
	"github.com/upfluence/sql/backend/static"
	"github.com/upfluence/sql/internal/spantest"
)

const (
	createQuery = "CREATE TABLE foo()"
	insertQuery = "INSERT INTO foo(bar) VALUES ($1)"
	selectQuery = "SELECT bar FROM foo WHERE id = $1"
	updateQuery = "UPDATE foo SET bar = $1"
)

var systemAttribute = record.String("db.system.name", "sqltest")

type testError struct{}

func (testError) Error() string { return "boom" }

func clientSpan(name string, sc record.SpanContext, opts ...spantest.SpanOption) record.Span {
	return spantest.Span(
		name,
		sc,
		append(
			[]spantest.SpanOption{
				spantest.WithKind(record.KindClient),
				spantest.WithAttributes(systemAttribute),
			},
			opts...,
		)...,
	)
}

func statement(method, op, query string) spantest.SpanOption {
	return spantest.WithAttributes(
		record.String("sql.method", method),
		record.String("db.operation.name", op),
		record.String("db.query.text", query),
	)
}

func statementSpan(method, op, query string, sc record.SpanContext, opts ...spantest.SpanOption) record.Span {
	return clientSpan(
		op,
		sc,
		append([]spantest.SpanOption{statement(method, op, query)}, opts...)...,
	)
}

func txSpan(outcome string, sc record.SpanContext, opts ...spantest.SpanOption) record.Span {
	return clientSpan(
		"BEGIN",
		sc,
		append(
			[]spantest.SpanOption{
				spantest.WithAttributes(
					record.String("sql.method", "begin_tx"),
					record.String("db.transaction.outcome", outcome),
				),
			},
			opts...,
		)...,
	)
}

func waitSpan(sc, parent record.SpanContext, opts ...spantest.SpanOption) record.Span {
	return spantest.Span(
		"db.client.connection.wait",
		sc,
		append(
			[]spantest.SpanOption{
				spantest.WithKind(record.KindInternal),
				spantest.WithParent(parent),
				spantest.WithAttributes(systemAttribute),
			},
			opts...,
		)...,
	)
}

func returnedRows(n int) spantest.SpanOption {
	return spantest.WithAttributes(record.Int("db.response.returned_rows", n))
}

func beginTx(t *testing.T, db sql.DB) sql.Tx {
	t.Helper()

	tx, err := db.BeginTx(t.Context(), sql.TxOptions{})

	require.NoError(t, err)

	return tx
}

func exec(ctx context.Context, q sql.Queryer, query string) error {
	_, err := q.Exec(ctx, query, 42)

	return err //nolint:wrapcheck
}

func execInsert(t *testing.T, db sql.DB) error {
	return exec(t.Context(), db, insertQuery)
}

func queryRow(t *testing.T, db sql.DB) error {
	return db.QueryRow(t.Context(), selectQuery, 42).Scan() //nolint:wrapcheck
}

func query(t *testing.T, db sql.DB) error {
	_, err := db.Query(t.Context(), selectQuery, 42)

	return err //nolint:wrapcheck
}

func openCursor(t *testing.T, db sql.DB) sql.Cursor {
	t.Helper()

	c, err := db.Query(t.Context(), selectQuery, 42)

	require.NoError(t, err)

	return c
}

func scrollCursor(t *testing.T, db sql.DB) error {
	return sql.ScrollCursor( //nolint:wrapcheck
		openCursor(t, db),
		func(s sql.Scanner) error { return s.Scan() },
	)
}

func cursorDB(c *static.MultipleCursor) *static.DB {
	return &static.DB{Queryer: static.Queryer{QueryScanner: c}}
}

func TestMiddleware(t *testing.T) {
	var (
		errExec = errors.Wrap(testError{}, "exec")

		insertSpan = statementSpan(
			"exec",
			"INSERT",
			insertQuery,
			spantest.SpanContext(1, 1),
		)
		queryRowSpan = func(opts ...spantest.SpanOption) record.Span {
			return statementSpan(
				"query_row",
				"SELECT",
				selectQuery,
				spantest.SpanContext(1, 1),
				opts...,
			)
		}
		querySpan = func(opts ...spantest.SpanOption) record.Span {
			return statementSpan(
				"query",
				"SELECT",
				selectQuery,
				spantest.SpanContext(1, 1),
				opts...,
			)
		}
	)

	for _, tt := range []struct {
		name string

		haveDB   *static.DB
		haveOpts []Option
		haveCall func(*testing.T, sql.DB) error

		assertErr errtest.ErrorAssertion
		wantSpans []record.Span
	}{
		{
			name:   "exec of an unknown statement named after the method",
			haveDB: &static.DB{},
			haveCall: func(t *testing.T, db sql.DB) error {
				return exec(t.Context(), db, createQuery)
			},
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				clientSpan(
					"exec",
					spantest.SpanContext(1, 1),
					spantest.WithAttributes(
						record.String("sql.method", "exec"),
						record.String("db.query.text", createQuery),
					),
				),
			},
		},
		{
			name:      "exec error",
			haveDB:    &static.DB{Queryer: static.Queryer{ExecErr: errExec}},
			haveCall:  execInsert,
			assertErr: errtest.ErrorCause(testError{}),
			wantSpans: []record.Span{
				statementSpan(
					"exec",
					"INSERT",
					insertQuery,
					spantest.SpanContext(1, 1),
					spantest.WithError(errExec),
				),
			},
		},
		{
			name:      "without query text",
			haveDB:    &static.DB{},
			haveOpts:  []Option{WithoutQueryText()},
			haveCall:  execInsert,
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				clientSpan(
					"INSERT",
					spantest.SpanContext(1, 1),
					spantest.WithAttributes(
						record.String("sql.method", "exec"),
						record.String("db.operation.name", "INSERT"),
					),
				),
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
			haveCall:  execInsert,
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				clientSpan(
					"custom.exec",
					spantest.SpanContext(1, 1),
					statement("exec", "INSERT", insertQuery),
					spantest.WithAttributes(record.String("db.namespace", "foo")),
				),
			},
		},
		{
			name: "query row",
			haveDB: &static.DB{
				Queryer: static.Queryer{QueryRowScanner: static.Scanner{}},
			},
			haveCall:  queryRow,
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{queryRowSpan()},
		},
		{
			name: "query row not scanned",
			haveDB: &static.DB{
				Queryer: static.Queryer{QueryRowScanner: static.Scanner{}},
			},
			haveCall: func(t *testing.T, db sql.DB) error {
				db.QueryRow(t.Context(), selectQuery, 42)

				return nil
			},
			assertErr: errtest.NoError(),
		},
		{
			name: "query row without rows",
			haveDB: &static.DB{
				Queryer: static.Queryer{
					QueryRowScanner: static.Scanner{Err: sql.ErrNoRows},
				},
			},
			haveCall:  queryRow,
			assertErr: errtest.ErrorEqual(sql.ErrNoRows),
			wantSpans: []record.Span{queryRowSpan()},
		},
		{
			name:      "query error",
			haveDB:    &static.DB{Queryer: static.Queryer{QueryErr: testError{}}},
			haveCall:  query,
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{querySpan(spantest.WithError(testError{}))},
		},
		{
			name: "query not consumed",
			haveDB: cursorDB(
				&static.MultipleCursor{Scanners: []static.Scanner{{}}},
			),
			haveCall:  query,
			assertErr: errtest.NoError(),
		},
		{
			name: "query scrolled",
			haveDB: cursorDB(
				&static.MultipleCursor{Scanners: []static.Scanner{{}, {}}},
			),
			haveCall:  scrollCursor,
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{querySpan(returnedRows(2))},
		},
		{
			name: "query scan error",
			haveDB: cursorDB(
				&static.MultipleCursor{
					Scanners: []static.Scanner{{}, {Err: testError{}}},
				},
			),
			haveCall:  scrollCursor,
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{
				querySpan(returnedRows(2), spantest.WithError(testError{})),
			},
		},
		{
			name: "query cursor error",
			haveDB: cursorDB(
				&static.MultipleCursor{
					Scanners:    []static.Scanner{{}},
					ReturnedErr: testError{},
				},
			),
			haveCall:  scrollCursor,
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{
				querySpan(returnedRows(1), spantest.WithError(testError{})),
			},
		},
		{
			name: "query err before the end keeps the span open",
			haveDB: cursorDB(
				&static.MultipleCursor{Scanners: []static.Scanner{{}}},
			),
			haveCall: func(t *testing.T, db sql.DB) error {
				c := openCursor(t, db)
				err := c.Err()

				c.Next()

				return errors.Combine(err, c.Close())
			},
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{querySpan(returnedRows(1))},
		},
		{
			name: "query close error",
			haveDB: cursorDB(
				&static.MultipleCursor{
					Scanners: []static.Scanner{{}},
					CloseErr: testError{},
				},
			),
			haveCall: func(t *testing.T, db sql.DB) error {
				return openCursor(t, db).Close()
			},
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{
				querySpan(returnedRows(0), spantest.WithError(testError{})),
			},
		},
		{
			name:   "begin error",
			haveDB: &static.DB{TxErr: testError{}},
			haveCall: func(t *testing.T, db sql.DB) error {
				_, err := db.BeginTx(t.Context(), sql.TxOptions{})

				return err //nolint:wrapcheck
			},
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{
				clientSpan(
					"BEGIN",
					spantest.SpanContext(1, 1),
					spantest.WithAttributes(record.String("sql.method", "begin_tx")),
					spantest.WithError(testError{}),
				),
			},
		},
		{
			name:   "commit, then rollback ignored once ended",
			haveDB: &static.DB{Tx: &static.Tx{}},
			haveCall: func(t *testing.T, db sql.DB) error {
				tx := beginTx(t, db)

				return errors.Combine(tx.Commit(), tx.Rollback())
			},
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{txSpan("commit", spantest.SpanContext(1, 1))},
		},
		{
			name:   "rollback error",
			haveDB: &static.DB{Tx: &static.Tx{RollbackErr: testError{}}},
			haveCall: func(t *testing.T, db sql.DB) error {
				return beginTx(t, db).Rollback()
			},
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{
				txSpan(
					"rollback",
					spantest.SpanContext(1, 1),
					spantest.WithError(testError{}),
				),
			},
		},
		{
			name:   "statements are children of the transaction",
			haveDB: &static.DB{Tx: &static.Tx{}},
			haveCall: func(t *testing.T, db sql.DB) error {
				ctx := spantest.WithRemoteParent(t.Context())
				tx, err := db.BeginTx(ctx, sql.TxOptions{})

				require.NoError(t, err)

				return errors.Combine(exec(ctx, tx, updateQuery), tx.Rollback())
			},
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				txSpan(
					"rollback",
					spantest.SpanContext(42, 1),
					spantest.WithParent(spantest.RemoteParent),
				),
				statementSpan(
					"exec",
					"UPDATE",
					updateQuery,
					spantest.SpanContext(42, 2),
					spantest.WithParent(spantest.SpanContext(42, 1)),
				),
			},
		},
		{
			name:   "statements keep a span started by the caller",
			haveDB: &static.DB{Tx: &static.Tx{}},
			haveCall: func(t *testing.T, db sql.DB) error {
				tx := beginTx(t, db)

				return errors.Combine(
					exec(spantest.WithRemoteParent(t.Context()), tx, updateQuery),
					tx.Rollback(),
				)
			},
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				txSpan("rollback", spantest.SpanContext(1, 1)),
				statementSpan(
					"exec",
					"UPDATE",
					updateQuery,
					spantest.SpanContext(42, 2),
					spantest.WithParent(spantest.RemoteParent),
				),
			},
		},
		{
			name:      "connection wait",
			haveDB:    &static.DB{},
			haveOpts:  []Option{WithConnectionWait()},
			haveCall:  execInsert,
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				insertSpan,
				waitSpan(spantest.SpanContext(1, 2), spantest.SpanContext(1, 1)),
			},
		},
		{
			name: "connection wait error",
			haveDB: &static.DB{
				Queryer: static.Queryer{
					QueryRowScanner: static.Scanner{Err: testError{}},
				},
			},
			haveOpts:  []Option{WithConnectionWait()},
			haveCall:  queryRow,
			assertErr: errtest.ErrorEqual(testError{}),
			wantSpans: []record.Span{
				queryRowSpan(spantest.WithError(testError{})),
				waitSpan(
					spantest.SpanContext(1, 2),
					spantest.SpanContext(1, 1),
					spantest.WithError(testError{}),
				),
			},
		},
		{
			name:     "connection wait of a transaction",
			haveDB:   &static.DB{Tx: &static.Tx{}},
			haveOpts: []Option{WithConnectionWait()},
			haveCall: func(t *testing.T, db sql.DB) error {
				tx := beginTx(t, db)

				return errors.Combine(
					exec(t.Context(), tx, updateQuery),
					tx.Rollback(),
				)
			},
			assertErr: errtest.NoError(),
			wantSpans: []record.Span{
				txSpan("rollback", spantest.SpanContext(1, 1)),
				statementSpan(
					"exec",
					"UPDATE",
					updateQuery,
					spantest.SpanContext(1, 3),
					spantest.WithParent(spantest.SpanContext(1, 1)),
				),
				waitSpan(spantest.SpanContext(1, 2), spantest.SpanContext(1, 1)),
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := spantest.NewRecorder()

			err := tt.haveCall(t, NewFactory(r.Tracer, tt.haveOpts...).Wrap(tt.haveDB))

			tt.assertErr.Assert(t, err)
			assert.Equal(t, tt.wantSpans, r.Spans())
		})
	}
}

func TestWrapNoop(t *testing.T) {
	var (
		f = NewFactory(nil)

		db sql.DB           = &static.DB{}
		c  driver.Connector = &fakeConnector{}
	)

	assert.Same(t, db, f.Wrap(db))
	assert.Same(t, c, f.WrapConnector("sqltest", c))
}

func TestDriver(t *testing.T) {
	db := NewFactory(spantest.NewRecorder().Tracer).Wrap(
		&static.DB{Tx: &static.Tx{}},
	)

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

func TestTxContextDone(t *testing.T) {
	var (
		r  = spantest.NewRecorder()
		db = NewFactory(r.Tracer).Wrap(&static.DB{Tx: &static.Tx{}})

		ctx, cancel = context.WithCancel(t.Context())
	)

	tx, err := db.BeginTx(ctx, sql.TxOptions{})

	require.NoError(t, err)

	cancel()

	// database/sql rolls back on its own, the span ends asynchronously.
	require.Eventually(
		t,
		func() bool { return len(r.Spans()) == 1 },
		time.Second,
		time.Millisecond,
	)

	require.NoError(t, tx.Rollback(), "ignored once ended")
	assert.Equal(
		t,
		[]record.Span{
			txSpan(
				"rollback",
				spantest.SpanContext(1, 1),
				spantest.WithError(context.Canceled),
			),
		},
		r.Spans(),
	)
}
