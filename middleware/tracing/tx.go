package tracing

import (
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/sql"
)

type tx struct {
	queryer

	tx sql.Tx
}

func (t *tx) Driver() string { return sql.DriverOf(t.tx) }

func (t *tx) Commit() error {
	err := t.tx.Commit()

	t.end(outcomeCommit, err)

	return err //nolint:wrapcheck
}

func (t *tx) Rollback() error {
	err := t.tx.Rollback()

	t.end(outcomeRollback, err)

	return err //nolint:wrapcheck
}

func (t *tx) end(outcome string, err error) {
	t.scope.span.SetAttributes(record.String(attrTxOutcome, outcome))

	endSpan(t.scope.span, err)
}
