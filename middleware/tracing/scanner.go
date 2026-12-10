package tracing

import (
	"github.com/upfluence/errors"
	"github.com/upfluence/tracing"

	"github.com/upfluence/sql"
)

type scanner struct {
	sql.Scanner

	span tracing.Span
}

func (s *scanner) Scan(vs ...any) error {
	err := s.Scanner.Scan(vs...)

	if errors.Is(err, sql.ErrNoRows) {
		endSpan(s.span, nil)
	} else {
		endSpan(s.span, err)
	}

	return err //nolint:wrapcheck
}
