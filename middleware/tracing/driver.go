package tracing

import (
	"context"
	"database/sql/driver"
	"io"
	"sync/atomic"

	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
)

type connWaitKey struct{}

// connWait is the wait of a call for its connection. It ends when the
// driver gets the call or, when it never does, when the call returns.
type connWait struct {
	span  tracing.Span
	ended atomic.Bool
}

func (w *connWait) end(err error) {
	if w == nil || !w.ended.CompareAndSwap(false, true) {
		return
	}

	endSpan(w.span, err)
}

func (w *connWait) waiting() bool {
	return w != nil && !w.ended.Load()
}

func endConnWait(ctx context.Context) {
	w, _ := ctx.Value(connWaitKey{}).(*connWait)

	w.end(nil)
}

// WrapConnector returns a connector creating a db.client.connection.create
// span for each connection opened on behalf of a call carrying a span, and
// whose connections end the wait spans of WithConnectionWait. driver is the
// name of the driver, e.g. postgres.
//
// The connections opened in the background by database/sql, when a call is
// waiting for one, have no span: their time is part of the wait. The
// connections lacking one of the context aware methods ExecContext,
// QueryContext, PrepareContext or BeginTx are not wrapped: their wait spans
// last as long as the calls.
func (f *Factory) WrapConnector(driver string, c driver.Connector) driver.Connector {
	if f.tracer == tracing.NoopTracer {
		return c
	}

	return &connector{Connector: c, instrument: f.instrument(driver)}
}

type connector struct {
	driver.Connector

	instrument instrument
}

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	parent := ctx

	if w, _ := ctx.Value(connWaitKey{}).(*connWait); w.waiting() {
		parent = tracing.ContextWithSpan(ctx, w.span)
	}

	if !tracing.SpanContextFromContext(parent).IsValid() {
		return c.connect(ctx)
	}

	ctx, span := c.instrument.start(parent, connCreateSpanName, record.KindClient)
	dc, err := c.connect(ctx)

	endSpan(span, err)

	return dc, err
}

func (c *connector) connect(ctx context.Context) (driver.Conn, error) {
	dc, err := c.Connector.Connect(ctx)

	if err != nil {
		return nil, err //nolint:wrapcheck
	}

	if cc, ok := dc.(contextConn); ok {
		return &conn{contextConn: cc}, nil
	}

	return dc, nil
}

// Close closes the wrapped connector if it is an io.Closer, as
// database/sql does when the database is closed.
func (c *connector) Close() error {
	if cl, ok := c.Connector.(io.Closer); ok {
		return cl.Close() //nolint:wrapcheck
	}

	return nil
}

// contextConn is a connection implementing all the methods through which
// database/sql hands it a call.
type contextConn interface {
	driver.Conn
	driver.ExecerContext
	driver.QueryerContext
	driver.ConnPrepareContext
	driver.ConnBeginTx
}

// conn ends the wait span as soon as it gets a call. It implements the
// other optional interfaces database/sql looks for and, when the wrapped
// connection lacks one, behaves as database/sql does without it.
type conn struct {
	contextConn
}

var (
	_ driver.SessionResetter   = (*conn)(nil)
	_ driver.Validator         = (*conn)(nil)
	_ driver.NamedValueChecker = (*conn)(nil)
	_ driver.Pinger            = (*conn)(nil)
)

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	endConnWait(ctx)

	return c.contextConn.ExecContext(ctx, query, args) //nolint:wrapcheck
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	endConnWait(ctx)

	return c.contextConn.QueryContext(ctx, query, args) //nolint:wrapcheck
}

func (c *conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	endConnWait(ctx)

	return c.contextConn.PrepareContext(ctx, query) //nolint:wrapcheck
}

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	endConnWait(ctx)

	return c.contextConn.BeginTx(ctx, opts) //nolint:wrapcheck
}

func (c *conn) ResetSession(ctx context.Context) error {
	if r, ok := c.contextConn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx) //nolint:wrapcheck
	}

	return nil
}

func (c *conn) IsValid() bool {
	if v, ok := c.contextConn.(driver.Validator); ok {
		return v.IsValid()
	}

	return true
}

// CheckNamedValue returns driver.ErrSkip when the connection is not a
// driver.NamedValueChecker, for database/sql to use its default checks.
func (c *conn) CheckNamedValue(nv *driver.NamedValue) error {
	if n, ok := c.contextConn.(driver.NamedValueChecker); ok {
		return n.CheckNamedValue(nv) //nolint:wrapcheck
	}

	return driver.ErrSkip
}

func (c *conn) Ping(ctx context.Context) error {
	if p, ok := c.contextConn.(driver.Pinger); ok {
		return p.Ping(ctx) //nolint:wrapcheck
	}

	return nil
}
