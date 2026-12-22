// Package domain decides what the buffer accepts, what it sends, what it may
// delete, and keeps account of every record that did not arrive.
package domain

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
)

// Limits of one delivery to the buffer.
const (
	MaxBatch = 5000
	MaxData  = 64 << 10
	maxGaps  = 500 // open gaps listed for each stream; more are only counted
	mb       = 1 << 20
)

// Config holds the settings of the buffer.
type Config struct {
	store.Meta
	Name       string    `json:"name"`
	QuotaMB    int64     `json:"quota_mb"`
	WarnHours  int64     `json:"warn_hours"`
	ClockSec   int64     `json:"clock_sec"`
	StatDays   int64     `json:"stat_days"`
	AutoCreate bool      `json:"auto_create"`
	Port       int64     `json:"port"` // of the line protocol, 0 = off
	Alive      time.Time `json:"alive"`
}

func defaults() Config {
	return Config{Name: "EDGE-1", QuotaMB: 2048, WarnHours: 24, ClockSec: 120, StatDays: 90}
}

// What happens to a stream when the buffer is full.
const (
	DropOldest = "drop"   // make room by deleting its oldest records
	RefuseNew  = "refuse" // keep what is stored; the source must hold new records
)

// Stream is a sequence of records from one source.
type Stream struct {
	store.Meta
	Code        string `json:"code"`
	Name        string `json:"name"`
	Area        string `json:"area"`
	Priority    int64  `json:"priority"` // 1 is sent first and dropped last
	WhenFull    string `json:"when_full"`
	MaxAgeHours int64  `json:"max_age_hours"` // undelivered records older than this are given up, 0 = never
	KeepHours   int64  `json:"keep_hours"`    // delivered records stay this long for a replay
	SilenceMin  int64  `json:"silence_min"`   // warn after this time without records, 0 = never
	Active      bool   `json:"active"`

	Head       int64     `json:"head"`  // number of the next record
	First      int64     `json:"first"` // lowest number that may still be needed
	Run        string    `json:"run"`
	LastSeq    int64     `json:"last_seq"`
	LastAt     time.Time `json:"last_at"` // time given by the source with the last record
	ReceivedAt time.Time `json:"received_at"`
	Received   int64     `json:"received"`
	Duplicates int64     `json:"duplicates"`
	Missing    int64     `json:"missing"`     // numbers the source skipped and never sent
	ClockAhead float64   `json:"clock_ahead"` // seconds the source clock was ahead at the last record
}

// Label is the code with the name.
func (s Stream) Label() string { return strings.TrimSpace(s.Code + " " + s.Name) }

// PriorityText names the priority.
func (s Stream) PriorityText() string { return PriorityText(s.Priority) }

// PriorityText names a priority.
func PriorityText(p int64) string {
	switch p {
	case 1:
		return "High"
	case 3:
		return "Low"
	}
	return "Normal"
}

// Completeness is the share of the numbers used by the source that arrived.
func (s Stream) Completeness() float64 {
	if s.Received+s.Missing == 0 {
		return 100
	}
	return floor2(float64(s.Received) / float64(s.Received+s.Missing) * 100)
}

// floor2 never shows 100% when something is missing.
func floor2(v float64) float64 { return math.Floor(v*100) / 100 }

// Gap is a range of numbers that the source skipped.
type Gap struct {
	store.Meta
	StreamID int64     `json:"stream_id"`
	Run      string    `json:"run"`
	From     int64     `json:"from"`
	To       int64     `json:"to"`     // included
	Before   time.Time `json:"before"` // time of the last record before the gap
	After    time.Time `json:"after"`  // time of the first record after it
	Closed   bool      `json:"closed"` // all records arrived later
	Known    string    `json:"known"`  // explanation given by a person
	By       string    `json:"by"`
}

// Count is how many records are missing.
func (g Gap) Count() int64 {
	if g.Closed {
		return 0
	}
	return g.To - g.From + 1
}

// Ways to a destination.
const (
	ToHTTP   = "http"
	ToFolder = "folder"
	ToPull   = "pull"
)

// Destination is a system that receives buffered records.
type Destination struct {
	store.Meta
	Code       string    `json:"code"`
	Name       string    `json:"name"`
	Kind       string    `json:"kind"`
	URL        string    `json:"url"`
	Header     string    `json:"header"`
	Secret     string    `json:"secret"`
	Gzip       bool      `json:"gzip"`
	Batch      int64     `json:"batch"`    // records in one request
	MaxRate    int64     `json:"max_rate"` // records per second, 0 = as fast as possible
	TimeoutSec int64     `json:"timeout_sec"`
	RefuseMax  int64     `json:"refuse_max"` // refused records in a row before the receiver counts as faulty
	Active     bool      `json:"active"`
	Paused     bool      `json:"paused"`
	Reason     string    `json:"reason"`
	PausedAt   time.Time `json:"paused_at"`
}

// Label is the code with the name.
func (d Destination) Label() string { return strings.TrimSpace(d.Code + " " + d.Name) }

// KindText names the way of delivery.
func (d Destination) KindText() string {
	switch d.Kind {
	case ToHTTP:
		return "HTTP POST"
	case ToFolder:
		return "Files"
	}
	return "Fetched by the system"
}

// Route sends a stream to a destination. Start and Cursor are record numbers:
// everything from Start on belongs to this route, everything before Cursor is dealt with.
type Route struct {
	store.Meta
	StreamID      int64     `json:"stream_id"`
	DestinationID int64     `json:"destination_id"`
	Start         int64     `json:"start"`
	Cursor        int64     `json:"cursor"`
	LastAt        time.Time `json:"last_at"` // last successful delivery
}

// Causes of a loss.
const (
	LostFull    = "full"    // dropped to make room
	LostAge     = "age"     // older than the limit of the stream
	LostDamaged = "damaged" // unreadable on the disk or file missing
	LostSkipped = "skipped" // given up by a person
)

// CauseText names the cause of a loss.
func CauseText(cause string) string {
	switch cause {
	case LostFull:
		return "Buffer full"
	case LostAge:
		return "Too old"
	case LostDamaged:
		return "Damaged on disk"
	}
	return "Skipped by a person"
}

// Loss is a range of records that a destination will not get.
type Loss struct {
	store.Meta
	StreamID  int64     `json:"stream_id"`
	RouteID   int64     `json:"route_id"` // 0 = the stream had no destination
	From      int64     `json:"from"`
	To        int64     `json:"to"` // included
	Count     int64     `json:"count"`
	Recovered int64     `json:"recovered"` // sent after all by a replay
	FirstAt   time.Time `json:"first_at"`  // source time of the first and last lost record
	LastAt    time.Time `json:"last_at"`
	Cause     string    `json:"cause"`
	By        string    `json:"by"`
	Reason    string    `json:"reason"`
}

// CauseText names the cause.
func (l Loss) CauseText() string { return CauseText(l.Cause) }

// States of a refused record.
const (
	RejectOpen      = "open"
	RejectSent      = "sent"
	RejectDiscarded = "discarded"
	RejectReplayed  = "replayed" // part of a replay, so its fate is decided again
)

// Reject is a record that the receiver refused while it accepted others.
type Reject struct {
	store.Meta
	RouteID       int64           `json:"route_id"`
	StreamID      int64           `json:"stream_id"`
	DestinationID int64           `json:"destination_id"`
	N             int64           `json:"n"`
	Seq           int64           `json:"seq"`
	Run           string          `json:"run"`
	At            time.Time       `json:"at"`
	Received      time.Time       `json:"received"`
	Data          json.RawMessage `json:"data"`
	Answer        string          `json:"answer"`
	Status        string          `json:"status"`
	By            string          `json:"by"`
	Reason        string          `json:"reason"`
}

// Outage is a time in which a destination did not accept records, or in which
// the buffer itself was off (DestinationID 0).
type Outage struct {
	store.Meta
	DestinationID int64     `json:"destination_id"`
	From          time.Time `json:"from"`
	To            time.Time `json:"to"`
	Problem       string    `json:"problem"`
	Planned       bool      `json:"planned"`
	By            string    `json:"by"`
	Backlog       int64     `json:"backlog"` // waiting when the connection came back
	CaughtUp      time.Time `json:"caught_up"`
}

// Open reports whether the outage still lasts.
func (o Outage) Open() bool { return o.To.IsZero() }

// Length is the duration up to now or to the end.
func (o Outage) Length() time.Duration {
	if o.Open() {
		return time.Since(o.From)
	}
	return o.To.Sub(o.From)
}

// Recovery is the time from the end of the outage until nothing was waiting.
func (o Outage) Recovery() time.Duration {
	if o.CaughtUp.IsZero() || o.To.IsZero() {
		return 0
	}
	return o.CaughtUp.Sub(o.To)
}

// Hour counts traffic. Exactly one of StreamID and RouteID is set.
type Hour struct {
	store.Meta
	StreamID int64     `json:"stream_id"`
	RouteID  int64     `json:"route_id"`
	Hour     time.Time `json:"hour"`
	Records  int64     `json:"records"`
	Bytes    int64     `json:"bytes"`
	Millis   int64     `json:"millis"` // time spent sending
}

// Bytes is an amount of data. It prints in the unit that suits people.
type Bytes int64

func (b Bytes) String() string {
	switch {
	case b < 1<<10:
		return fmt.Sprintf("%d B", b)
	case b < mb:
		return fmt.Sprintf("%.1f KB", float64(b)/(1<<10))
	case b < 1<<30:
		return fmt.Sprintf("%.1f MB", float64(b)/mb)
	}
	return fmt.Sprintf("%.2f GB", float64(b)/(1<<30))
}

// Code turns input into the form used for codes.
func Code(s string) string { return strings.ToUpper(strings.TrimSpace(s)) }

// validCode allows what is safe in file names and in the line protocol.
func validCode(s string) bool {
	if s == "" || len(s) > 40 || strings.Trim(s, ".") == "" {
		return false
	}
	for _, r := range s {
		if !(r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._-", r)) {
			return false
		}
	}
	return s[0] != '.' && s[len(s)-1] != '.'
}
