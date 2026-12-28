package tracing

import (
	"context"
	"database/sql/driver"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/errors"
	"github.com/upfluence/errors/errtest"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
	"github.com/upfluence/tracing/tracingtest"

	"github.com/upfluence/sql/internal/spantest"
)

// legacyConn only implements driver.Conn.
type legacyConn struct {
	driver.Conn
}

// contextOnlyConn only implements contextConn, its methods fail.
type contextOnlyConn struct {
	driver.Conn
}

func (contextOnlyConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return nil, testError{}
}

func (contextOnlyConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return nil, testError{}
}

func (contextOnlyConn) PrepareContext(context.Context, string) (driver.Stmt, error) {
	return nil, testError{}
}

func (contextOnlyConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return nil, testError{}
}

// fullConn implements all the optional interfaces, its methods fail.
type fullConn struct {
	contextOnlyConn
}

func (fullConn) ResetSession(context.Context) error       { return testError{} }
func (fullConn) IsValid() bool                            { return false }
func (fullConn) CheckNamedValue(*driver.NamedValue) error { return testError{} }
func (fullConn) Ping(context.Context) error               { return testError{} }

// resetterOnlyConn only implements contextConn and driver.SessionResetter.
type resetterOnlyConn struct {
	contextOnlyConn
}

func (resetterOnlyConn) ResetSession(context.Context) error { return testError{} }

// validatorOnlyConn only implements contextConn and driver.Validator.
type validatorOnlyConn struct {
	contextOnlyConn
}

func (validatorOnlyConn) IsValid() bool { return false }

type fakeConnector struct {
	driver.Connector

	conn       driver.Conn
	connectErr error
	closeErr   error
	closed     bool
}

func (c *fakeConnector) Connect(context.Context) (driver.Conn, error) {
	return c.conn, c.connectErr
}

func (c *fakeConnector) Close() error {
	c.closed = true

	return c.closeErr
}

// nonCloserConnector is a connector which is not an io.Closer.
type nonCloserConnector struct {
	driver.Connector
}

func TestConnectorClose(t *testing.T) {
	for _, tt := range []struct {
		name string

		haveConnector driver.Connector

		wantConnector driver.Connector
		assertErr     errtest.ErrorAssertion
	}{
		{
			name:          "closer",
			haveConnector: &fakeConnector{},
			wantConnector: &fakeConnector{closed: true},
			assertErr:     errtest.NoError(),
		},
		{
			name:          "closer error",
			haveConnector: &fakeConnector{closeErr: testError{}},
			wantConnector: &fakeConnector{closeErr: testError{}, closed: true},
			assertErr:     errtest.ErrorEqual(testError{}),
		},
		{
			name:          "not a closer",
			haveConnector: nonCloserConnector{},
			wantConnector: nonCloserConnector{},
			assertErr:     errtest.NoError(),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := NewFactory(spantest.NewRecorder().Tracer)
			c, ok := f.WrapConnector("sqltest", tt.haveConnector).(io.Closer)

			require.True(t, ok)

			err := c.Close()

			tt.assertErr.Assert(t, err)
			assert.Equal(t, tt.wantConnector, tt.haveConnector)
		})
	}
}

func TestConnectorConnect(t *testing.T) {
	var (
		errConnect = errors.Wrap(testError{}, "connect")
		wrapped    = wrapConn(fullConn{})

		waitParent = record.SpanContext{
			TraceID:    tracingtest.TraceID(42),
			SpanID:     tracingtest.SpanID(99),
			TraceFlags: record.FlagsSampled,
			Remote:     true,
		}

		createSpan = func(parent record.SpanContext, opts ...spantest.SpanOption) record.Span {
			return clientSpan(
				"db.client.connection.create",
				spantest.SpanContext(42, 1),
				append([]spantest.SpanOption{spantest.WithParent(parent)}, opts...)...,
			)
		}

		withWait = func(ended bool) spantest.ContextFunc {
			return func(ctx context.Context) context.Context {
				w := &connWait{
					span: tracing.SpanFromContext(
						tracing.ContextWithRemoteSpanContext(ctx, waitParent),
					),
				}

				w.ended.Store(ended)

				return context.WithValue(
					spantest.WithRemoteParent(ctx),
					connWaitKey{},
					w,
				)
			}
		}
	)

	for _, tt := range []struct {
		name string

		haveContext    spantest.ContextFunc
		haveConn       driver.Conn
		haveConnectErr error

		wantConn  driver.Conn
		assertErr errtest.ErrorAssertion
		wantSpans []record.Span
	}{
		{
			name:        "without span",
			haveContext: spantest.NoParentSpan,
			haveConn:    fullConn{},
			wantConn:    wrapped,
			assertErr:   errtest.NoError(),
		},
		{
			name:        "child of the wait span",
			haveContext: withWait(false),
			haveConn:    fullConn{},
			wantConn:    wrapped,
			assertErr:   errtest.NoError(),
			wantSpans:   []record.Span{createSpan(waitParent)},
		},
		{
			name:        "child of the context span once the wait ended",
			haveContext: withWait(true),
			haveConn:    fullConn{},
			wantConn:    wrapped,
			assertErr:   errtest.NoError(),
			wantSpans:   []record.Span{createSpan(spantest.RemoteParent)},
		},
		{
			name:        "connection without context methods",
			haveContext: spantest.NoParentSpan,
			haveConn:    legacyConn{},
			wantConn:    legacyConn{},
			assertErr:   errtest.NoError(),
		},
		{
			name:           "connect error",
			haveContext:    spantest.WithRemoteParent,
			haveConnectErr: errConnect,
			assertErr:      errtest.ErrorEqual(errConnect),
			wantSpans: []record.Span{
				createSpan(spantest.RemoteParent, spantest.WithError(errConnect)),
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				r = spantest.NewRecorder()
				c = NewFactory(r.Tracer).WrapConnector(
					"sqltest",
					&fakeConnector{conn: tt.haveConn, connectErr: tt.haveConnectErr},
				)
			)

			dc, err := c.Connect(tt.haveContext(t.Context()))

			tt.assertErr.Assert(t, err)
			assert.Equal(t, tt.wantConn, dc)
			assert.Equal(t, tt.wantSpans, r.Spans())
		})
	}
}

func TestConn(t *testing.T) {
	for _, tt := range []struct {
		name string

		haveConn contextConn
		haveCall func(context.Context, driver.Conn) (any, error)

		want          any
		assertErr     errtest.ErrorAssertion
		wantWaitEnded bool
	}{
		{
			name:     "exec",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c driver.Conn) (any, error) {
				return c.(driver.ExecerContext).ExecContext(ctx, insertQuery, nil)
			},
			assertErr:     errtest.ErrorEqual(testError{}),
			wantWaitEnded: true,
		},
		{
			name:     "query",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c driver.Conn) (any, error) {
				return c.(driver.QueryerContext).QueryContext(ctx, selectQuery, nil)
			},
			assertErr:     errtest.ErrorEqual(testError{}),
			wantWaitEnded: true,
		},
		{
			name:     "prepare",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c driver.Conn) (any, error) {
				return c.(driver.ConnPrepareContext).PrepareContext(ctx, selectQuery)
			},
			assertErr:     errtest.ErrorEqual(testError{}),
			wantWaitEnded: true,
		},
		{
			name:     "begin",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c driver.Conn) (any, error) {
				return c.(driver.ConnBeginTx).BeginTx(ctx, driver.TxOptions{})
			},
			assertErr:     errtest.ErrorEqual(testError{}),
			wantWaitEnded: true,
		},
		{
			name:     "reset session",
			haveConn: resetterOnlyConn{},
			haveCall: func(ctx context.Context, c driver.Conn) (any, error) {
				return nil, c.(driver.SessionResetter).ResetSession(ctx)
			},
			assertErr: errtest.ErrorEqual(testError{}),
		},
		{
			name:     "is valid",
			haveConn: fullConn{},
			haveCall: func(_ context.Context, c driver.Conn) (any, error) {
				return c.(driver.Validator).IsValid(), nil
			},
			want:      false,
			assertErr: errtest.NoError(),
		},
		{
			name:     "check named value",
			haveConn: fullConn{},
			haveCall: func(_ context.Context, c driver.Conn) (any, error) {
				return nil, c.(driver.NamedValueChecker).CheckNamedValue(&driver.NamedValue{})
			},
			assertErr: errtest.ErrorEqual(testError{}),
		},
		{
			name:     "check named value skipped",
			haveConn: contextOnlyConn{},
			haveCall: func(_ context.Context, c driver.Conn) (any, error) {
				return nil, c.(driver.NamedValueChecker).CheckNamedValue(&driver.NamedValue{})
			},
			assertErr: errtest.ErrorEqual(driver.ErrSkip),
		},
		{
			name:     "ping",
			haveConn: fullConn{},
			haveCall: func(ctx context.Context, c driver.Conn) (any, error) {
				return nil, c.(driver.Pinger).Ping(ctx)
			},
			assertErr: errtest.ErrorEqual(testError{}),
		},
		{
			name:     "ping fallback",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c driver.Conn) (any, error) {
				return nil, c.(driver.Pinger).Ping(ctx)
			},
			assertErr: errtest.NoError(),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w := &connWait{span: tracing.NoopSpan}
			ctx := context.WithValue(t.Context(), connWaitKey{}, w)

			got, err := tt.haveCall(ctx, wrapConn(tt.haveConn))

			assert.Equal(t, tt.want, got)
			tt.assertErr.Assert(t, err)
			assert.Equal(t, tt.wantWaitEnded, w.ended.Load())
		})
	}
}

func TestWrapConnSessionInterfaces(t *testing.T) {
	for _, tt := range []struct {
		name     string
		haveConn contextConn

		wantResetter  bool
		wantValidator bool
	}{
		{name: "neither", haveConn: contextOnlyConn{}},
		{name: "resetter", haveConn: resetterOnlyConn{}, wantResetter: true},
		{name: "validator", haveConn: validatorOnlyConn{}, wantValidator: true},
		{
			name:          "both",
			haveConn:      fullConn{},
			wantResetter:  true,
			wantValidator: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := wrapConn(tt.haveConn)

			_, isResetter := c.(driver.SessionResetter)
			_, isValidator := c.(driver.Validator)

			assert.Equal(t, tt.wantResetter, isResetter)
			assert.Equal(t, tt.wantValidator, isValidator)
		})
	}
}
