package domain

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/audit"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
	"zenvosoft.com/edge-data-buffer-service/internal/spool"
)

// ImportFile loads a file that was carried here, for example from a machine
// without a network. The same file is refused the second time, because records
// without numbers would be stored twice.
func (s *Service) ImportFile(actor, name string, raw []byte, stream string, again bool) (Import, error) {
	sum := sha256.Sum256(raw)
	x := Import{Name: name, SHA: hex.EncodeToString(sum[:]), By: actor}
	groups, err := parseImport(raw, stream)
	if err != nil {
		return x, err
	}
	if err := s.db.View(func(tx *store.Tx) error {
		for _, g := range groups {
			if _, ok := s.streams.First(tx, func(x Stream) bool { return x.Code == g.stream && x.Active }); !ok {
				return fault.Invalid("stream", "There is no stream %s in use.", g.stream)
			}
		}
		if old, ok := s.imports.First(tx, func(o Import) bool { return o.SHA == x.SHA }); ok && !again {
			return fault.Invalid("again", "%s loaded the same file on %s. Tick the box if you want to load it again.", old.By, old.CreatedAt.Local().Format("2 Jan 2006 15:04"))
		}
		return nil
	}); err != nil {
		return x, err
	}
	for i, g := range groups {
		out, err := s.Ingest(g.stream, g.run, g.in)
		if err != nil {
			if i > 0 {
				return x, fault.Invalid("file", "%d records were stored, then this problem came up: %v", x.Records, err)
			}
			if _, known := fault.As(err); known {
				return x, err
			}
			return x, fault.Invalid("file", "%v", err)
		}
		x.Records += int64(out.Accepted)
		x.Duplicates += int64(out.Duplicates)
	}
	return x, s.db.Update(func(tx *store.Tx) error {
		if err := s.imports.Insert(tx, &x); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, "loaded a file", "import", x.ID, fmt.Sprintf("%s, %d new records, %d repeats", name, x.Records, x.Duplicates))
	})
}

// Imports lists the loaded files, newest first.
func (s *Service) Imports() ([]Import, error) {
	var out []Import
	err := s.db.View(func(tx *store.Tx) error { out = s.imports.List(tx, nil); return nil })
	slices.Reverse(out)
	return out, err
}

// Flow is the average inflow of a stream.
type Flow struct {
	Records float64 // per hour
	Bytes   float64
}

// Volume is the amount of data per hour.
func (f Flow) Volume() Bytes { return Bytes(f.Bytes) }

// inflow averages the last 24 hours, or the time since the first record if
// that is shorter, but at least one hour.
func (s *Service) inflow(tx *store.Tx, now time.Time) map[int64]Flow {
	from := now.UTC().Add(-24 * time.Hour).Truncate(time.Hour)
	first := map[int64]time.Time{}
	out := map[int64]Flow{}
	for _, h := range s.hours.List(tx, func(h Hour) bool { return h.StreamID > 0 && !h.Hour.Before(from) }) {
		if t, ok := first[h.StreamID]; !ok || h.Hour.Before(t) {
			first[h.StreamID] = h.Hour
		}
		f := out[h.StreamID]
		out[h.StreamID] = Flow{f.Records + float64(h.Records), f.Bytes + float64(h.Bytes)}
	}
	for id, f := range out {
		hours := max(now.Sub(first[id]).Hours(), 1)
		out[id] = Flow{f.Records / hours, f.Bytes / hours}
	}
	return out
}

// RouteRow is a route with its balance: Total = Delivered + Waiting + Lost + Refused.
type RouteRow struct {
	Route
	Stream      Stream
	Destination Destination
	Total       int64
	Waiting     int64
	Lost        int64
	Refused     int64 // open or discarded
	Oldest      time.Time
}

// Delivered is what the receiver has.
func (r RouteRow) Delivered() int64 { return r.Total - r.Waiting - r.Lost - r.Refused }

// Percent is the share of delivered records among those that no longer wait.
func (r RouteRow) Percent() float64 {
	if r.Total-r.Waiting <= 0 {
		return 100
	}
	return floor2(float64(r.Delivered()) / float64(r.Total-r.Waiting) * 100)
}

func (s *Service) routeRow(tx *store.Tx, r Route) RouteRow {
	x := RouteRow{Route: r}
	x.Stream, _ = s.streams.Get(tx, r.StreamID) // both always exist
	x.Destination, _ = s.destinations.Get(tx, r.DestinationID)
	x.Total, x.Waiting = x.Stream.Head-r.Start, x.Stream.Head-r.Cursor
	for _, l := range s.losses.List(tx, func(l Loss) bool { return l.RouteID == r.ID }) {
		x.Lost += l.Count
	}
	x.Refused = int64(s.rejects.Count(tx, func(j Reject) bool {
		return j.RouteID == r.ID && (j.Status == RejectOpen || j.Status == RejectDiscarded)
	}))
	if x.Waiting > 0 {
		if log, err := s.spool.Log(r.StreamID); err == nil {
			if recs, err := log.Read(r.Cursor, 1, 1); err == nil && len(recs) > 0 {
				x.Oldest = recs[0].Received
			}
		}
	}
	return x
}

// StreamRow is a stream with its state in the buffer.
type StreamRow struct {
	Stream
	Flow
	Routes    []RouteRow
	Waiting   int64 // records at least one destination still needs
	NeedBytes Bytes // their size
	Size      Bytes // everything on the disk, with records kept for a replay
	Damaged   int64 // unreadable lines found at the start
	OpenGaps  int
	Quiet     bool
	Off       bool // clock too far ahead
}

// Unrouted reports whether records arrive but go nowhere.
func (r StreamRow) Unrouted() bool { return len(r.Routes) == 0 }

func (s *Service) streamRow(tx *store.Tx, st Stream, f Flow, now time.Time) StreamRow {
	x := StreamRow{Stream: st, Flow: f}
	for _, r := range s.routesOf(tx, st.ID) {
		x.Routes = append(x.Routes, s.routeRow(tx, r))
	}
	floor := s.floor(tx, st)
	x.Waiting = st.Head - floor
	if log, err := s.spool.Log(st.ID); err == nil {
		x.Size, x.NeedBytes, x.Damaged = Bytes(log.Size()), Bytes(log.SizeFrom(floor)), log.Damaged()
	}
	x.OpenGaps = s.gaps.Count(tx, func(g Gap) bool { return g.StreamID == st.ID && !g.Closed && g.Known == "" })
	x.Quiet = st.Active && st.SilenceMin > 0 && !st.ReceivedAt.IsZero() && now.Sub(st.ReceivedAt) > time.Duration(st.SilenceMin)*time.Minute
	x.Off = st.ClockAhead > float64(s.config(tx).ClockSec)
	return x
}

// Streams lists streams by code. search looks in code, name and area.
func (s *Service) Streams(search string) ([]StreamRow, error) {
	search = strings.ToLower(strings.TrimSpace(search))
	var out []StreamRow
	now := time.Now()
	err := s.db.View(func(tx *store.Tx) error {
		flow := s.inflow(tx, now)
		for _, st := range s.streams.List(tx, func(x Stream) bool {
			return strings.Contains(strings.ToLower(x.Code+" "+x.Name+" "+x.Area), search)
		}) {
			out = append(out, s.streamRow(tx, st, flow[st.ID], now))
		}
		return nil
	})
	slices.SortFunc(out, func(a, b StreamRow) int { return cmp.Compare(a.Code, b.Code) })
	return out, err
}

// File is one file of the buffer.
type File struct {
	First, Last  int64
	Size         Bytes
	Since, Until time.Time // of arrival
}

// StreamView is everything on the page of a stream.
type StreamView struct {
	StreamRow
	Gaps    []Gap
	Losses  []LossRow
	Files   []File
	First   int64
	History []audit.Entry
}

// StreamByID loads the page of a stream.
func (s *Service) StreamByID(id int64) (StreamView, error) {
	var v StreamView
	now := time.Now()
	err := s.db.View(func(tx *store.Tx) error {
		st, err := s.streams.Get(tx, id)
		if err != nil {
			return err
		}
		v.StreamRow = s.streamRow(tx, st, s.inflow(tx, now)[id], now)
		v.Gaps = s.gaps.List(tx, func(g Gap) bool { return g.StreamID == id })
		slices.Reverse(v.Gaps)
		v.Losses = s.lossRows(tx, func(l Loss) bool { return l.StreamID == id })
		v.History = s.audit.For(tx, "stream", id)
		log, err := s.spool.Log(id)
		if err != nil {
			return err
		}
		v.First = log.First()
		for _, g := range log.Segments() {
			v.Files = append(v.Files, File{g.First, g.Last, Bytes(g.Size), g.Since, g.Until})
		}
		return nil
	})
	return v, err
}

// Records reads the buffer of a stream from number n, or from the first record
// received at or after since.
func (s *Service) Records(id, n int64, since time.Time, limit int) (Stream, int64, []spool.Record, error) {
	var st Stream
	var floor int64
	err := s.db.View(func(tx *store.Tx) error {
		var err error
		st, err = s.streams.Get(tx, id)
		floor = s.floor(tx, st)
		return err
	})
	if err != nil {
		return st, 0, nil, err
	}
	log, err := s.spool.Log(id)
	if err != nil {
		return st, 0, nil, err
	}
	if !since.IsZero() {
		if n, err = log.NumberAt(since); err != nil {
			return st, 0, nil, err
		}
	}
	recs, err := log.Read(max(n, log.First()), limit, batchBytes)
	return st, floor, recs, err
}

// WriteWaiting writes the records that wait on a route as NDJSON, so that they
// can be carried to the receiver, or to another buffer, on a storage medium.
func (s *Service) WriteWaiting(w io.Writer, id int64) error {
	var r Route
	var st Stream
	var name string
	if err := s.db.View(func(tx *store.Tx) error {
		var err error
		if r, err = s.routes.Get(tx, id); err != nil {
			return err
		}
		name = s.config(tx).Name
		st, err = s.streams.Get(tx, r.StreamID)
		return err
	}); err != nil {
		return err
	}
	log, err := s.spool.Log(st.ID)
	if err != nil {
		return err
	}
	out := json.NewEncoder(w)
	for n := r.Cursor; n < st.Head; {
		recs, err := log.Read(n, 1000, batchBytes)
		if err != nil || len(recs) == 0 {
			return err
		}
		for _, x := range recs {
			if x.N >= st.Head {
				return nil
			}
			if err := out.Encode(fileLine{name, st.Code, x}); err != nil {
				return err
			}
			n = x.N + 1
		}
	}
	return nil
}

// RouteByID returns a route with its balance.
func (s *Service) RouteByID(id int64) (RouteRow, error) {
	var x RouteRow
	err := s.db.View(func(tx *store.Tx) error {
		r, err := s.routes.Get(tx, id)
		if err == nil {
			x = s.routeRow(tx, r)
		}
		return err
	})
	return x, err
}

// DestinationRow is a destination with its state.
type DestinationRow struct {
	Destination
	Routes  []RouteRow
	Waiting int64
	Rejects int
	Outage  Outage // open one, ID 0 = none
	NextTry time.Time
	LastAt  time.Time
	Oldest  time.Time
}

// StatusKind is the colour of the state.
func (d DestinationRow) StatusKind() string {
	switch {
	case !d.Active:
		return "muted"
	case d.Paused:
		return "warn"
	case d.Outage.ID != 0:
		return "bad"
	case d.LastAt.IsZero():
		return "info"
	}
	return "good"
}

// StatusText names the state.
func (d DestinationRow) StatusText() string {
	switch {
	case !d.Active:
		return "Not in use"
	case d.Paused:
		return "Paused"
	case d.Outage.ID != 0:
		return "Not reachable"
	case d.LastAt.IsZero():
		return "Nothing sent yet"
	case d.Waiting > 0 && d.Kind == ToPull:
		return "Waiting to be fetched"
	case d.Waiting > 0:
		return "Sending"
	}
	return "Up to date"
}

func (s *Service) destinationRow(tx *store.Tx, d Destination) DestinationRow {
	x := DestinationRow{Destination: d, NextTry: s.nextTry(d.ID)}
	for _, r := range s.routes.List(tx, func(r Route) bool { return r.DestinationID == d.ID }) {
		row := s.routeRow(tx, r)
		x.Routes = append(x.Routes, row)
		x.Waiting += row.Waiting
		if row.LastAt.After(x.LastAt) {
			x.LastAt = row.LastAt
		}
		if !row.Oldest.IsZero() && (x.Oldest.IsZero() || row.Oldest.Before(x.Oldest)) {
			x.Oldest = row.Oldest
		}
	}
	slices.SortStableFunc(x.Routes, func(a, b RouteRow) int {
		return cmp.Or(cmp.Compare(a.Stream.Priority, b.Stream.Priority), cmp.Compare(a.Stream.Code, b.Stream.Code))
	})
	x.Rejects = s.rejects.Count(tx, func(j Reject) bool { return j.DestinationID == d.ID && j.Status == RejectOpen })
	x.Outage, _ = s.outages.First(tx, func(o Outage) bool { return o.DestinationID == d.ID && o.Open() })
	return x
}

// Destinations lists all destinations by code.
func (s *Service) Destinations() ([]DestinationRow, error) {
	var out []DestinationRow
	err := s.db.View(func(tx *store.Tx) error {
		for _, d := range s.destinations.List(tx, nil) {
			out = append(out, s.destinationRow(tx, d))
		}
		return nil
	})
	slices.SortFunc(out, func(a, b DestinationRow) int { return cmp.Compare(a.Code, b.Code) })
	return out, err
}

// DestinationView is everything on the page of a destination.
type DestinationView struct {
	DestinationRow
	Outages []OutageRow
	History []audit.Entry
}

// DestinationByID loads the page of a destination.
func (s *Service) DestinationByID(id int64) (DestinationView, error) {
	var v DestinationView
	err := s.db.View(func(tx *store.Tx) error {
		d, err := s.destinations.Get(tx, id)
		if err != nil {
			return err
		}
		v.DestinationRow = s.destinationRow(tx, d)
		v.Outages = s.outageRows(tx, func(o Outage) bool { return o.DestinationID == id })
		v.History = s.audit.For(tx, "destination", id)
		return nil
	})
	return v, err
}

// OutageRow is an outage with the code of its destination.
type OutageRow struct {
	Outage
	Code string
}

func (s *Service) outageRows(tx *store.Tx, keep func(Outage) bool) []OutageRow {
	var out []OutageRow
	for _, o := range s.outages.List(tx, keep) {
		row := OutageRow{Outage: o, Code: "This buffer"}
		if o.DestinationID > 0 {
			d, _ := s.destinations.Get(tx, o.DestinationID) // destinations are never deleted
			row.Code = d.Code
		}
		out = append(out, row)
	}
	slices.Reverse(out)
	return out
}

// LossRow is a loss with names.
type LossRow struct {
	Loss
	Stream      string
	Destination string
}

func (s *Service) lossRows(tx *store.Tx, keep func(Loss) bool) []LossRow {
	var out []LossRow
	for _, l := range s.losses.List(tx, keep) {
		st, _ := s.streams.Get(tx, l.StreamID) // streams are never deleted
		row := LossRow{Loss: l, Stream: st.Code, Destination: "none was set"}
		if l.RouteID > 0 {
			row.Destination = "removed"
			if r, err := s.routes.Get(tx, l.RouteID); err == nil {
				d, _ := s.destinations.Get(tx, r.DestinationID)
				row.Destination = d.Code
			}
		}
		out = append(out, row)
	}
	slices.Reverse(out)
	return out
}

// RejectRow is a refused record with names.
type RejectRow struct {
	Reject
	Stream      Stream
	Destination Destination
}

// Text shows the content of the record.
func (r RejectRow) Text() string { return string(r.Data) }

func (s *Service) rejectRow(tx *store.Tx, x Reject) RejectRow {
	row := RejectRow{Reject: x}
	row.Stream, _ = s.streams.Get(tx, x.StreamID) // both are never deleted
	row.Destination, _ = s.destinations.Get(tx, x.DestinationID)
	return row
}

// Rejects lists refused records, newest first.
func (s *Service) Rejects(status string) ([]RejectRow, error) {
	var out []RejectRow
	err := s.db.View(func(tx *store.Tx) error {
		for _, x := range s.rejects.List(tx, func(x Reject) bool { return status == "" || x.Status == status }) {
			out = append(out, s.rejectRow(tx, x))
		}
		return nil
	})
	slices.Reverse(out)
	return out, err
}

// RejectByID returns a refused record with its history.
func (s *Service) RejectByID(id int64) (RejectRow, []audit.Entry, error) {
	var row RejectRow
	var log []audit.Entry
	err := s.db.View(func(tx *store.Tx) error {
		x, err := s.rejects.Get(tx, id)
		if err != nil {
			return err
		}
		row, log = s.rejectRow(tx, x), s.audit.For(tx, "reject", id)
		return nil
	})
	return row, log, err
}

// ExplainGap notes why records are missing, so that the gap no longer asks for attention.
func (s *Service) ExplainGap(actor string, id int64, why string) (int64, error) {
	stream := int64(0)
	s.io.Lock()
	defer s.io.Unlock()
	err := s.db.Update(func(tx *store.Tx) error {
		g, err := s.gaps.Get(tx, id)
		if err != nil {
			return err
		}
		stream = g.StreamID
		if g.Closed {
			return fault.Invalid("", "These records have arrived meanwhile.")
		}
		g.Known, g.By = why, actor
		if err := s.gaps.Update(tx, &g); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, "explained a gap", "stream", stream, fmt.Sprintf("%d to %d: %s", g.From, g.To, why))
	})
	return stream, err
}

// Alarm is something a person should look at.
type Alarm struct {
	Kind string `json:"kind"` // bad or warn
	Text string `json:"text"`
	Link string `json:"-"`
}

// Overview is the state of the whole buffer.
type Overview struct {
	Config       Config
	Size         Bytes // used on the disk
	Need         Bytes // of that, not delivered yet
	Quota        Bytes
	Waiting      int64
	Inflow       Flow
	Runway       time.Duration // until the buffer is full if nothing is delivered from now on
	Streams      []StreamRow
	Destinations []DestinationRow
	Alarms       []Alarm
	Lost         int64 // in the last 24 hours
}

// Used is the filling level in percent, without records that may be deleted.
func (o Overview) Used() float64 {
	if o.Quota == 0 {
		return 0
	}
	return float64(o.Need) / float64(o.Quota) * 100
}

// Known reports whether there is enough traffic to estimate the runway.
func (o Overview) Known() bool { return o.Inflow.Bytes > 0 }

// Overview collects the state and the alarms.
func (s *Service) Overview() (Overview, error) {
	var o Overview
	now := time.Now()
	streams, err := s.Streams("")
	if err != nil {
		return o, err
	}
	if o.Destinations, err = s.Destinations(); err != nil {
		return o, err
	}
	err = s.db.View(func(tx *store.Tx) error {
		o.Config = s.config(tx)
		for _, l := range s.losses.List(tx, func(l Loss) bool { return l.Cause != LostSkipped && now.Sub(l.UpdatedAt) < 24*time.Hour }) {
			o.Lost += l.Count
		}
		return nil
	})
	if err != nil {
		return o, err
	}
	o.Size, o.Quota = Bytes(s.spool.Size()), Bytes(o.Config.QuotaMB*mb)
	alarm := func(kind, link, format string, args ...any) {
		o.Alarms = append(o.Alarms, Alarm{kind, fmt.Sprintf(format, args...), link})
	}
	for _, d := range o.Destinations {
		link := fmt.Sprintf("/destinations/%d", d.ID)
		o.Waiting += d.Waiting
		if d.Outage.ID != 0 && !d.Paused {
			alarm("bad", link, "%s has not accepted records since %s: %s", d.Code, d.Outage.From.Local().Format("2 Jan 15:04"), d.Outage.Problem)
		}
		if d.Paused {
			alarm("warn", link, "%s is paused since %s: %s", d.Code, d.PausedAt.Local().Format("2 Jan 15:04"), d.Reason)
		}
		if d.Kind == ToPull && !d.Paused && !d.Oldest.IsZero() && now.Sub(d.Oldest) > time.Hour {
			alarm("bad", link, "%s has not collected its records for %s", d.Code, now.Sub(d.Oldest).Round(time.Minute))
		}
		if d.Rejects > 0 {
			alarm("warn", "/rejects?status=open", "%s refused records that need a decision: %d", d.Code, d.Rejects)
		}
	}
	if o.Lost > 0 {
		alarm("bad", "/losses", "%d records were lost for a destination in the last 24 hours", o.Lost)
	}
	for _, st := range streams {
		o.Need += st.NeedBytes
		o.Inflow.Records += st.Records
		o.Inflow.Bytes += st.Bytes
		if !st.Active {
			continue
		}
		o.Streams = append(o.Streams, st)
		if st.Unrouted() {
			o.Waiting += st.Waiting
		}
		link := fmt.Sprintf("/streams/%d", st.ID)
		if st.Quiet {
			alarm("bad", link, "%s has sent nothing since %s", st.Code, st.ReceivedAt.Local().Format("2 Jan 15:04"))
		}
		if st.Unrouted() && st.Received > 0 {
			alarm("warn", link, "%s has no destination, so its records only collect here", st.Code)
		}
		if st.OpenGaps > 0 {
			alarm("warn", link, "%s has gaps in its numbers without an explanation: %d", st.Code, st.OpenGaps)
		}
		if st.Off {
			alarm("warn", link, "The clock of %s is %s ahead", st.Code, time.Duration(st.ClockAhead*float64(time.Second)).Round(time.Second))
		}
		if st.Damaged > 0 {
			alarm("bad", link, "%d lines in the files of %s are damaged. Check the disk.", st.Damaged, st.Code)
		}
	}
	if o.Inflow.Bytes > 0 {
		hours := max(0, float64(o.Quota-o.Need)) / o.Inflow.Bytes
		o.Runway = time.Duration(min(hours, 24*3650) * float64(time.Hour))
		if hours < float64(o.Config.WarnHours) {
			alarm("bad", "/planner", "The buffer has room for only %s without a connection", o.Runway.Round(time.Minute))
		}
	}
	slices.SortStableFunc(o.Alarms, func(a, b Alarm) int { return cmp.Compare(a.Kind, b.Kind) }) // bad before warn
	return o, nil
}
