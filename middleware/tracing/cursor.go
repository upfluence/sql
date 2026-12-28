package tracing

import (
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/sql"
)

// cursor ends the span once the rows are consumed, an error occurs or the
// cursor is closed, whichever comes first. It counts the rows returned by
// Next, scanned or not.
type cursor struct {
	sql.Cursor

	span tracing.Span
	rows int
}

func (c *cursor) finish(err error) {
	c.span.SetAttributes(record.Int(attrReturnedRows, c.rows))

	endSpan(c.span, err)
}

func (c *cursor) Scan(vs ...any) error {
	err := c.Cursor.Scan(vs...)

	if err != nil {
		c.finish(err)
	}

	return err //nolint:wrapcheck
}

func (c *cursor) Next() bool {
	next := c.Cursor.Next()

	if next {
		c.rows++
	} else {
		c.finish(c.Cursor.Err())
	}

	return next
}

func (c *cursor) Err() error {
	err := c.Cursor.Err()

	// A nil error does not tell whether the rows are consumed.
	if err != nil {
		c.finish(err)
	}

	return err //nolint:wrapcheck
}

func (c *cursor) Close() error {
	err := c.Cursor.Close()

	if err != nil {
		c.finish(err)

		return err //nolint:wrapcheck
	}

	c.finish(c.Cursor.Err())

	return nil
}
