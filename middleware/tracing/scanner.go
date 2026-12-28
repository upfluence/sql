package tracing

import (
	"github.com/upfluence/errors"
	"github.com/upfluence/tracing"

	"github.com/upfluence/sql"
)

type scanner struct {
	sql.Scanner

	span tracing.Span
	wait *connWait
}

func (s *scanner) Scan(vs ...any) error {
	err := s.Scanner.Scan(vs...)
	spanErr := err

	if errors.Is(err, sql.ErrNoRows) {
		spanErr = nil
	}

	s.wait.end(spanErr)
	endSpan(s.span, spanErr)

	return err //nolint:wrapcheck
}
