package tracing

import (
	"context"
	"sync"

	"github.com/upfluence/tracing/record"

	"github.com/upfluence/sql"
)

type tx struct {
	queryer

	tx sql.Tx

	once sync.Once
	stop func() bool
}

func newTx(ctx context.Context, q queryer, rawTx sql.Tx) *tx {
	t := &tx{queryer: q, tx: rawTx}

	// database/sql rolls back the transaction once its context is done,
	// without going through Rollback.
	t.stop = context.AfterFunc(
		ctx,
		func() { t.end(outcomeRollback, ctx.Err()) },
	)

	return t
}

func (t *tx) Driver() string { return sql.DriverOf(t.tx) }

func (t *tx) Commit() error {
	t.stop()

	err := t.tx.Commit()

	t.end(outcomeCommit, err)

	return err //nolint:wrapcheck
}

func (t *tx) Rollback() error {
	t.stop()

	err := t.tx.Rollback()

	t.end(outcomeRollback, err)

	return err //nolint:wrapcheck
}

// end records the first outcome only: whichever of Commit, Rollback or the
// end of the context comes first.
func (t *tx) end(outcome string, err error) {
	t.once.Do(
		func() {
			t.scope.span.SetAttributes(record.String(attrTxOutcome, outcome))

			endSpan(t.scope.span, err)
		},
	)
}
