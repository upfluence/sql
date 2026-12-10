// Package tracing creates a client span for each SQL statement and
// transaction.
//
// The spans follow the OpenTelemetry database conventions: db.system.name,
// db.operation.name and db.query.text. The query text holds the
// placeholders, never the arguments. sql.method holds the name of the
// matching instrument of the stats middleware, e.g. exec or query_row.
//
// A transaction is a single span, from BeginTx to Commit or Rollback, whose
// outcome is recorded as db.transaction.outcome. The statements run in the
// transaction are its children as long as their context carries the span
// which was current at BeginTx: a span started by the caller in between
// stays their parent.
//
// Errors set error.type to the same value as the status label of the stats
// middleware. sql.ErrNoRows returned by the scanner of QueryRow is a regular
// result, not an error.
package tracing

import (
	"context"
	"fmt"

	"github.com/upfluence/errors"
	errstats "github.com/upfluence/errors/stats"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/sql"
	"github.com/upfluence/sql/sqlparser"
)

const (
	attrSystemName    = "db.system.name"
	attrOperationName = "db.operation.name"
	attrQueryText     = "db.query.text"
	attrReturnedRows  = "db.response.returned_rows"
	attrTxOutcome     = "db.transaction.outcome"
	attrMethod        = "sql.method"
	attrErrorType     = "error.type"
	attrExceptionType = "exception.type"

	// The methods match the instrument names of the stats middleware.
	methodExec     = "exec"
	methodQuery    = "query"
	methodQueryRow = "query_row"
	methodBeginTx  = "begin_tx"

	outcomeCommit   = "commit"
	outcomeRollback = "rollback"

	txSpanName = "BEGIN"
)

type config struct {
	parser      sqlparser.SQLParser
	nameFn      func(string, string) string
	attrs       []record.Attribute
	noQueryText bool
}

// Option configures the factory.
type Option func(*config)

func newConfig(opts []Option) config {
	var cfg = config{parser: sqlparser.DefaultSQLParser()}

	for _, opt := range opts {
		opt(&cfg)
	}

	return cfg
}

// WithAttributes adds attrs to all the spans, e.g. server.address or
// db.namespace. Combined with sqlutil.WithDBMiddleware, it tells apart the
// spans of each database.
func WithAttributes(attrs ...record.Attribute) Option {
	return func(cfg *config) { cfg.attrs = append(cfg.attrs, attrs...) }
}

// WithSpanNameFormatter sets the function naming the spans of the statements
// from the method and the query. Default is the operation name, e.g. SELECT,
// or the method when the parser does not know the statement. The name must
// have a low cardinality. The transaction spans are always named BEGIN.
func WithSpanNameFormatter(fn func(string, string) string) Option {
	return func(cfg *config) { cfg.nameFn = fn }
}

// WithParser sets the parser finding the operation name of the statements.
// Default is sqlparser.DefaultSQLParser.
func WithParser(p sqlparser.SQLParser) Option {
	return func(cfg *config) { cfg.parser = p }
}

// WithoutQueryText disables the db.query.text attribute.
func WithoutQueryText() Option {
	return func(cfg *config) { cfg.noQueryText = true }
}

type factory struct {
	tracer tracing.Tracer
	cfg    config
}

// NewFactory returns a factory creating the spans with tracer. When tracer
// is nil or tracing.NoopTracer, the databases are left unwrapped.
func NewFactory(tracer tracing.Tracer, opts ...Option) sql.MiddlewareFactory {
	if tracer == nil {
		tracer = tracing.NoopTracer
	}

	return &factory{tracer: tracer, cfg: newConfig(opts)}
}

func (f *factory) Wrap(rawDB sql.DB) sql.DB {
	if f.tracer == tracing.NoopTracer {
		return rawDB
	}

	ins := instrument{
		tracer: f.tracer,
		cfg:    f.cfg,
		system: systemName(rawDB.Driver()),
	}

	return &db{queryer: queryer{Queryer: rawDB, instrument: ins}, db: rawDB}
}

type db struct {
	queryer

	db sql.DB
}

func (d *db) Driver() string {
	return d.db.Driver()
}

func (d *db) BeginTx(ctx context.Context, opts sql.TxOptions) (sql.Tx, error) {
	parent := tracing.SpanContextFromContext(ctx)

	ctx, span := d.instrument.start(
		ctx,
		txSpanName,
		record.String(attrMethod, methodBeginTx),
	)

	rawTx, err := d.db.BeginTx(ctx, opts)

	if err != nil {
		endSpan(span, err)

		return nil, err //nolint:wrapcheck
	}

	return &tx{
		queryer: queryer{
			Queryer:    rawTx,
			instrument: d.instrument,
			scope:      &txScope{parent: parent, span: span},
		},
		tx: rawTx,
	}, nil
}

type instrument struct {
	tracer tracing.Tracer
	cfg    config
	system string
}

func (i instrument) startStatement(ctx context.Context, method, query string) (context.Context, tracing.Span) {
	var (
		op    = operationName(i.cfg.parser.GetStatementType(query))
		attrs = []record.Attribute{record.String(attrMethod, method)}
	)

	if op != "" {
		attrs = append(attrs, record.String(attrOperationName, op))
	}

	if !i.cfg.noQueryText {
		attrs = append(attrs, record.String(attrQueryText, query))
	}

	return i.start(ctx, i.spanName(method, op, query), attrs...)
}

func (i instrument) spanName(method, op, query string) string {
	if i.cfg.nameFn != nil {
		return i.cfg.nameFn(method, query)
	}

	if op != "" {
		return op
	}

	return method
}

// start starts a client span with db.system.name followed by attrs and the
// attributes of the config.
func (i instrument) start(ctx context.Context, name string, attrs ...record.Attribute) (context.Context, tracing.Span) {
	all := make([]record.Attribute, 0, len(attrs)+len(i.cfg.attrs)+1)

	if i.system != "" {
		all = append(all, record.String(attrSystemName, i.system))
	}

	all = append(all, attrs...)
	all = append(all, i.cfg.attrs...)

	return i.tracer.Start(
		ctx,
		name,
		tracing.WithKind(record.KindClient),
		tracing.WithAttributes(all...),
	)
}

func operationName(t sqlparser.StmtType) string {
	switch t {
	case sqlparser.StmtSelect:
		return "SELECT"
	case sqlparser.StmtInsert:
		return "INSERT"
	case sqlparser.StmtUpdate:
		return "UPDATE"
	case sqlparser.StmtDelete:
		return "DELETE"
	}

	return ""
}

// systemName maps the drivers to their OpenTelemetry db.system.name.
func systemName(driver string) string {
	switch driver {
	case "postgres":
		return "postgresql"
	case "sqlite3":
		return "sqlite"
	}

	return driver
}

// endSpan records err, if any, on the span and ends it. The span ignores
// the calls once ended, so endSpan can be called more than once.
func endSpan(span tracing.Span, err error) {
	if err != nil && span.IsRecording() {
		span.RecordError(
			err,
			record.String(attrExceptionType, fmt.Sprintf("%T", errors.Cause(err))),
		)

		span.SetAttributes(record.String(attrErrorType, errstats.GetStatus(err)))
		span.SetStatus(record.StatusError, err.Error())
	}

	span.End()
}
