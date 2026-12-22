// Package fault defines errors that are safe to show to the user.
package fault

import (
	"errors"
	"fmt"
)

// Kind classifies a fault.
type Kind int

// Fault kinds.
const (
	KindInvalid Kind = iota + 1
	KindDenied
)

// Error is a user-facing error. Field names the form field it belongs to and
// may be empty.
type Error struct {
	Kind    Kind
	Field   string
	Message string
}

func (e *Error) Error() string { return e.Message }

// Invalid reports a broken business rule or bad input.
func Invalid(field, format string, args ...any) error {
	return &Error{Kind: KindInvalid, Field: field, Message: fmt.Sprintf(format, args...)}
}

// Denied reports an action the user may not perform.
func Denied(format string, args ...any) error {
	return &Error{Kind: KindDenied, Message: fmt.Sprintf(format, args...)}
}

// As extracts a fault from err.
func As(err error) (*Error, bool) {
	var f *Error
	ok := errors.As(err, &f)
	return f, ok
}
