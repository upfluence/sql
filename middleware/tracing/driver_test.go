package tracing

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/errors"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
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

type fakeConnector struct {
	driver.Connector

	conn   driver.Conn
	err    error
	closed bool
}

func (c *fakeConnector) Connect(context.Context) (driver.Conn, error) {
	return c.conn, c.err
}

func (c *fakeConnector) Close() error {
	c.closed = true

	return nil
}

func TestWrapConnectorNoop(t *testing.T) {
	c := &fakeConnector{}

	assert.Same(t, c, NewFactory(nil).WrapConnector("sqltest", c))
}

func TestConnectorClose(t *testing.T) {
	var (
		tracer, _ = newTracer()
		c         = &fakeConnector{}
	)

	dc, ok := NewFactory(tracer).WrapConnector("sqltest", c).(*connector)

	require.True(t, ok)
	require.NoError(t, dc.Close())
	assert.True(t, c.closed)
}

func TestConnectorConnect(t *testing.T) {
	var (
		errConnect = errors.Wrap(testError{}, "connect")
		wrapped    = &conn{contextConn: fullConn{}}

		waitParent = func() record.SpanContext {
			sc := spanContext(42, 99)

			sc.Remote = true

			return sc
		}()

		createSpan = func(parent record.SpanContext) record.Span {
			return withParent(
				newSpan(
					"db.client.connection.create",
					record.KindClient,
					spanContext(42, 1),
				),
				parent,
			)
		}

		withWait = func(ended bool) func(context.Context) context.Context {
			return func(ctx context.Context) context.Context {
				w := &connWait{
					span: tracing.SpanFromContext(
						tracing.ContextWithRemoteSpanContext(ctx, waitParent),
					),
				}

				w.ended.Store(ended)

				return context.WithValue(withRemoteParent(ctx), connWaitKey{}, w)
			}
		}
	)

	for _, tt := range []struct {
		name string

		haveCtx  func(context.Context) context.Context
		haveConn driver.Conn
		haveErr  error

		wantConn driver.Conn
		want     []record.Span
	}{
		{name: "without span", haveConn: fullConn{}, wantConn: wrapped},
		{
			name:     "child of the context span",
			haveCtx:  withRemoteParent,
			haveConn: fullConn{},
			wantConn: wrapped,
			want:     []record.Span{createSpan(remoteParent)},
		},
		{
			name:     "child of the wait span",
			haveCtx:  withWait(false),
			haveConn: fullConn{},
			wantConn: wrapped,
			want:     []record.Span{createSpan(waitParent)},
		},
		{
			name:     "child of the context span once the wait ended",
			haveCtx:  withWait(true),
			haveConn: fullConn{},
			wantConn: wrapped,
			want:     []record.Span{createSpan(remoteParent)},
		},
		{
			name:     "connection without context methods",
			haveConn: legacyConn{},
			wantConn: legacyConn{},
		},
		{
			name:    "connect error",
			haveCtx: withRemoteParent,
			haveErr: errConnect,
			want:    []record.Span{withError(createSpan(remoteParent), "connect: boom")},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				ctx               = t.Context()
				tracer, collector = newTracer()
			)

			if tt.haveCtx != nil {
				ctx = tt.haveCtx(ctx)
			}

			c := NewFactory(tracer).WrapConnector(
				"sqltest",
				&fakeConnector{conn: tt.haveConn, err: tt.haveErr},
			)

			dc, err := c.Connect(ctx)

			assert.Equal(t, tt.haveErr, err)
			assert.Equal(t, tt.wantConn, dc)
			assert.Equal(t, tt.want, collector.Spans())
		})
	}
}

func TestConn(t *testing.T) {
	for _, tt := range []struct {
		name string

		haveConn contextConn
		haveCall func(context.Context, *conn) (any, error)

		want          any
		wantErr       error
		wantWaitEnded bool
	}{
		{
			name:     "exec",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c *conn) (any, error) {
				return c.ExecContext(ctx, insertQuery, nil)
			},
			wantErr:       testError{},
			wantWaitEnded: true,
		},
		{
			name:     "query",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c *conn) (any, error) {
				return c.QueryContext(ctx, selectQuery, nil)
			},
			wantErr:       testError{},
			wantWaitEnded: true,
		},
		{
			name:     "prepare",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c *conn) (any, error) {
				return c.PrepareContext(ctx, selectQuery)
			},
			wantErr:       testError{},
			wantWaitEnded: true,
		},
		{
			name:     "begin",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c *conn) (any, error) {
				return c.BeginTx(ctx, driver.TxOptions{})
			},
			wantErr:       testError{},
			wantWaitEnded: true,
		},
		{
			name:     "reset session",
			haveConn: fullConn{},
			haveCall: func(ctx context.Context, c *conn) (any, error) {
				return nil, c.ResetSession(ctx)
			},
			wantErr: testError{},
		},
		{
			name:     "reset session fallback",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c *conn) (any, error) {
				return nil, c.ResetSession(ctx)
			},
		},
		{
			name:     "is valid",
			haveConn: fullConn{},
			haveCall: func(_ context.Context, c *conn) (any, error) {
				return c.IsValid(), nil
			},
			want: false,
		},
		{
			name:     "is valid fallback",
			haveConn: contextOnlyConn{},
			haveCall: func(_ context.Context, c *conn) (any, error) {
				return c.IsValid(), nil
			},
			want: true,
		},
		{
			name:     "check named value",
			haveConn: fullConn{},
			haveCall: func(_ context.Context, c *conn) (any, error) {
				return nil, c.CheckNamedValue(&driver.NamedValue{})
			},
			wantErr: testError{},
		},
		{
			name:     "check named value skipped",
			haveConn: contextOnlyConn{},
			haveCall: func(_ context.Context, c *conn) (any, error) {
				return nil, c.CheckNamedValue(&driver.NamedValue{})
			},
			wantErr: driver.ErrSkip,
		},
		{
			name:     "ping",
			haveConn: fullConn{},
			haveCall: func(ctx context.Context, c *conn) (any, error) {
				return nil, c.Ping(ctx)
			},
			wantErr: testError{},
		},
		{
			name:     "ping fallback",
			haveConn: contextOnlyConn{},
			haveCall: func(ctx context.Context, c *conn) (any, error) {
				return nil, c.Ping(ctx)
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w := &connWait{span: tracing.NoopSpan}
			ctx := context.WithValue(t.Context(), connWaitKey{}, w)

			got, err := tt.haveCall(ctx, &conn{contextConn: tt.haveConn})

			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantErr, err)
			assert.Equal(t, tt.wantWaitEnded, w.ended.Load())
		})
	}
}
