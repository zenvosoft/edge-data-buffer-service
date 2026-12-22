package web

import (
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
)

const (
	dateLayout     = "2006-01-02"
	dateTimeLayout = "2006-01-02T15:04"
)

// Option is one choice in a select box.
type Option struct {
	Value string
	Label string
}

// Form holds submitted or prefilled values together with validation errors.
type Form struct {
	Values url.Values
	Errors map[string]string
}

// NewForm returns a form prefilled with values, for add and edit pages.
func NewForm(values map[string]string) *Form {
	f := &Form{Values: url.Values{}, Errors: map[string]string{}}
	for k, v := range values {
		f.Values.Set(k, v)
	}
	return f
}

// Get returns the trimmed raw value.
func (f *Form) Get(name string) string { return strings.TrimSpace(f.Values.Get(name)) }

// Fail records an error for a field, keeping the first one.
func (f *Form) Fail(name, message string) {
	if _, dup := f.Errors[name]; !dup {
		f.Errors[name] = message
	}
}

// OK reports whether validation has passed so far.
func (f *Form) OK() bool { return len(f.Errors) == 0 }

// Absorb turns a fault.Invalid into a form error and returns true. Any other
// error returns false and must be handled by the caller.
func (f *Form) Absorb(err error) bool {
	if e, ok := fault.As(err); ok && e.Kind == fault.KindInvalid {
		f.Fail(e.Field, e.Message)
		return true
	}
	return false
}

func (f *Form) raw(name, label string, required bool) string {
	v := f.Get(name)
	if v == "" && required {
		f.Fail(name, label+" is required.")
	}
	return v
}

// Text reads a string of at most max characters.
func (f *Form) Text(name, label string, max int, required bool) string {
	v := f.raw(name, label, required)
	if utf8.RuneCountInString(v) > max {
		f.Fail(name, label+" must be at most "+strconv.Itoa(max)+" characters.")
	}
	return v
}

// Int reads a whole number between min and max inclusive.
func (f *Form) Int(name, label string, min, max int64, required bool) int64 {
	v := f.raw(name, label, required)
	if v == "" {
		return 0
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		f.Fail(name, label+" must be a whole number.")
		return 0
	}
	if n < min || n > max {
		f.Fail(name, label+" must be between "+strconv.FormatInt(min, 10)+" and "+strconv.FormatInt(max, 10)+".")
	}
	return n
}

// Float reads a number between min and max inclusive.
func (f *Form) Float(name, label string, min, max float64, required bool) float64 {
	v := f.raw(name, label, required)
	if v == "" {
		return 0
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		f.Fail(name, label+" must be a number.")
		return 0
	}
	if n < min || n > max {
		f.Fail(name, label+" must be between "+FormatFloat(min)+" and "+FormatFloat(max)+".")
	}
	return n
}

// Date reads a calendar date in server local time.
func (f *Form) Date(name, label string, required bool) time.Time {
	return f.time(name, label, dateLayout, required)
}

// DateTime reads a datetime-local value in server local time.
func (f *Form) DateTime(name, label string, required bool) time.Time {
	return f.time(name, label, dateTimeLayout, required)
}

func (f *Form) time(name, label, layout string, required bool) time.Time {
	v := f.raw(name, label, required)
	if v == "" {
		return time.Time{}
	}
	t, err := time.ParseInLocation(layout, v, time.Local)
	if err != nil {
		f.Fail(name, label+" is not a valid date.")
		return time.Time{}
	}
	return t
}

// Choice reads a value that must be one of the options.
func (f *Form) Choice(name, label string, options []Option, required bool) string {
	v := f.raw(name, label, required)
	if v == "" {
		return ""
	}
	for _, o := range options {
		if o.Value == v {
			return v
		}
	}
	f.Fail(name, label+" is not a valid choice.")
	return ""
}

// ID reads a record ID, returning 0 when empty and optional.
func (f *Form) ID(name, label string, required bool) int64 {
	return f.Int(name, label, 1, math.MaxInt64, required)
}

// Bool reads a checkbox.
func (f *Form) Bool(name string) bool { return f.Get(name) == "on" }

// FormatFloat prints a number without needless zeros.
func FormatFloat(v float64) string {
	if v == 0 {
		v = 0 // a tiny negative number that was rounded is -0 and would print as "-0"
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// FormatDate formats a date for a date input; zero gives "".
func FormatDate(t time.Time) string { return formatInput(t, dateLayout) }

// FormatDateTime formats a time for a datetime-local input; zero gives "".
func FormatDateTime(t time.Time) string { return formatInput(t, dateTimeLayout) }

func formatInput(t time.Time, layout string) string {
	if t.IsZero() {
		return ""
	}
	return t.Local().Format(layout)
}

// Checked converts a bool to a checkbox form value.
func Checked(v bool) string {
	if v {
		return "on"
	}
	return ""
}

// IDString converts an ID to a form value; zero gives "".
func IDString(id int64) string {
	if id == 0 {
		return ""
	}
	return strconv.FormatInt(id, 10)
}
