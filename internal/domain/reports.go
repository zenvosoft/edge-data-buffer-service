package domain

import (
	"cmp"
	"slices"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
)

// PlanStream is what a stream adds during an outage.
type PlanStream struct {
	Stream  Stream
	Flow    Flow
	Records float64
	Bytes   float64
}

// Size is the space the records need.
func (p PlanStream) Size() Bytes { return Bytes(p.Bytes) }

// PlanDestination estimates the time to catch up after an outage.
type PlanDestination struct {
	Destination Destination
	Inflow      float64 // records per hour that this destination gets
	Rate        float64 // records per hour it accepts, 0 = never measured
	Limited     bool    // the rate is the limit in the settings, not a measurement
	Backlog     float64 // with what waits already
	CatchUp     time.Duration
	Never       bool // new records arrive as fast as the receiver accepts them
}

// Plan answers whether the buffer survives an outage of a given length.
type Plan struct {
	Hours        float64
	Streams      []PlanStream
	Destinations []PlanDestination
	Need         float64 // bytes at the end of the outage
	Quota        float64
	Advice       int64 // quota in MB with a quarter in reserve
}

// NeedSize is the space needed at the end of the outage.
func (p Plan) NeedSize() Bytes { return Bytes(p.Need) }

// QuotaSize is the space in the settings.
func (p Plan) QuotaSize() Bytes { return Bytes(p.Quota) }

// Fits reports whether nothing has to be dropped or refused.
func (p Plan) Fits() bool { return p.Need <= p.Quota }

// Planner estimates an outage of hours from the average traffic. With g the
// inflow, r the rate that the receiver accepts and w what waits already:
//
//	backlog = w + g x hours, time to catch up = backlog / (r - g)
func (s *Service) Planner(hours float64) (Plan, error) {
	p := Plan{Hours: hours}
	now := time.Now()
	err := s.db.View(func(tx *store.Tx) error {
		p.Quota = float64(s.config(tx).QuotaMB * mb)
		flow := s.inflow(tx, now)
		for _, st := range s.streams.List(tx, func(x Stream) bool { return x.Active }) {
			f := flow[st.ID]
			p.Streams = append(p.Streams, PlanStream{st, f, f.Records * hours, f.Bytes * hours})
			p.Need += f.Bytes*hours + float64(s.streamRow(tx, st, f, now).NeedBytes)
		}
		week := now.AddDate(0, 0, -7)
		for _, d := range s.destinations.List(tx, func(d Destination) bool { return d.Active }) {
			x := PlanDestination{Destination: d, Backlog: float64(s.waiting(tx, d.ID))}
			records, millis := int64(0), int64(0)
			for _, r := range s.routes.List(tx, func(r Route) bool { return r.DestinationID == d.ID }) {
				x.Inflow += flow[r.StreamID].Records
				for _, h := range s.hours.List(tx, func(h Hour) bool { return h.RouteID == r.ID && h.Millis > 0 && h.Hour.After(week) }) {
					records += h.Records
					millis += h.Millis
				}
			}
			if millis > 0 {
				x.Rate = float64(records) / float64(millis) * 3600 * 1000
			}
			if top := float64(d.MaxRate) * 3600; top > 0 && (x.Rate == 0 || x.Rate > top) {
				x.Rate, x.Limited = top, true
			}
			x.Backlog += x.Inflow * hours
			if x.Rate > 0 {
				if x.Rate <= x.Inflow {
					x.Never = true
				} else {
					x.CatchUp = time.Duration(min(x.Backlog/(x.Rate-x.Inflow), 24*3650) * float64(time.Hour))
				}
			}
			p.Destinations = append(p.Destinations, x)
		}
		return nil
	})
	p.Advice = int64(p.Need*1.25/mb) + 1
	slices.SortFunc(p.Streams, func(a, b PlanStream) int { return cmp.Compare(b.Bytes, a.Bytes) })
	return p, err
}

// StreamDay is the account of a stream for one day.
type StreamDay struct {
	Day     time.Time
	Stream  Stream
	Records int64
	Bytes   Bytes
	Missing int64 // never sent by the source
	Lost    int64 // for at least one destination
}

// Uptime is the availability of a destination in a period.
type Uptime struct {
	Destination Destination
	Outages     int // unplanned
	Down        time.Duration
	Longest     time.Duration
	Planned     time.Duration
	Period      time.Duration
	Recovery    time.Duration // longest time to catch up
	Records     int64         // delivered in the period
}

// Percent is the share of the time without unplanned outages.
func (u Uptime) Percent() float64 {
	if u.Period <= 0 {
		return 100
	}
	return floor2(float64(u.Period-u.Down) / float64(u.Period) * 100)
}

func midnight(t time.Time) time.Time {
	y, m, d := t.Local().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.Local)
}

// Report accounts for the time from from up to, but not including, to.
func (s *Service) Report(from, to time.Time) ([]StreamDay, []Uptime, error) {
	type key struct {
		day    time.Time
		stream int64
	}
	days := map[key]*StreamDay{}
	var up []Uptime
	now := time.Now()
	in := func(t time.Time) bool { return !t.Before(from) && t.Before(to) }
	err := s.db.View(func(tx *store.Tx) error {
		at := func(t time.Time, stream int64) *StreamDay {
			k := key{midnight(t), stream}
			if days[k] == nil {
				st, _ := s.streams.Get(tx, stream) // streams are never deleted
				days[k] = &StreamDay{Day: k.day, Stream: st}
			}
			return days[k]
		}
		sent := map[int64]int64{} // by destination
		target := map[int64]int64{}
		for _, r := range s.routes.List(tx, nil) {
			target[r.ID] = r.DestinationID
		}
		for _, h := range s.hours.List(tx, func(h Hour) bool { return in(h.Hour) }) {
			if h.StreamID == 0 {
				sent[target[h.RouteID]] += h.Records
				continue
			}
			d := at(h.Hour, h.StreamID)
			d.Records += h.Records
			d.Bytes += Bytes(h.Bytes)
		}
		for _, g := range s.gaps.List(tx, func(g Gap) bool { return !g.Closed && in(g.CreatedAt) }) {
			at(g.CreatedAt, g.StreamID).Missing += g.Count()
		}
		for _, l := range s.losses.List(tx, func(l Loss) bool { return l.Count > 0 && in(l.CreatedAt) }) {
			at(l.CreatedAt, l.StreamID).Lost += l.Count
		}
		for _, d := range s.destinations.List(tx, nil) {
			begin, end := from, to
			if d.CreatedAt.After(begin) {
				begin = d.CreatedAt
			}
			if now.Before(end) {
				end = now
			}
			if !end.After(begin) {
				continue
			}
			u := Uptime{Destination: d, Period: end.Sub(begin), Records: sent[d.ID]}
			for _, o := range s.outages.List(tx, func(o Outage) bool { return o.DestinationID == d.ID }) {
				a, b := o.From, o.To
				if a.Before(begin) {
					a = begin
				}
				if b.IsZero() || b.After(end) {
					b = end
				}
				if !b.After(a) {
					continue
				}
				u.Recovery = max(u.Recovery, o.Recovery())
				if o.Planned {
					u.Planned += b.Sub(a)
					continue
				}
				u.Outages++
				u.Down += b.Sub(a)
				u.Longest = max(u.Longest, b.Sub(a))
			}
			up = append(up, u)
		}
		return nil
	})
	out := make([]StreamDay, 0, len(days))
	for _, d := range days {
		out = append(out, *d)
	}
	slices.SortFunc(out, func(a, b StreamDay) int {
		return cmp.Or(b.Day.Compare(a.Day), cmp.Compare(a.Stream.Code, b.Stream.Code))
	})
	return out, up, err
}

// HourPoint is the traffic of all streams in one hour.
type HourPoint struct {
	Hour      time.Time
	Received  int64
	Delivered int64
}

// Traffic returns the last hours, oldest first.
func (s *Service) Traffic(hours int) ([]HourPoint, error) {
	start := time.Now().UTC().Truncate(time.Hour).Add(-time.Duration(hours-1) * time.Hour)
	out := make([]HourPoint, hours)
	for i := range out {
		out[i].Hour = start.Add(time.Duration(i) * time.Hour)
	}
	err := s.db.View(func(tx *store.Tx) error {
		for _, h := range s.hours.List(tx, func(h Hour) bool { return !h.Hour.Before(start) }) {
			i := int(h.Hour.Sub(start) / time.Hour)
			if i >= hours {
				continue
			}
			if h.StreamID > 0 {
				out[i].Received += h.Records
			} else {
				out[i].Delivered += h.Records
			}
		}
		return nil
	})
	return out, err
}

// Outages lists the interruptions, newest first.
func (s *Service) Outages() ([]OutageRow, error) {
	var out []OutageRow
	err := s.db.View(func(tx *store.Tx) error { out = s.outageRows(tx, nil); return nil })
	return out, err
}

// GapRow is a gap with the code of its stream.
type GapRow struct {
	Gap
	Stream string
}

// Losses lists what did not arrive: lost in the buffer, and never sent by the source.
func (s *Service) Losses() ([]LossRow, []GapRow, error) {
	var lost []LossRow
	var gaps []GapRow
	err := s.db.View(func(tx *store.Tx) error {
		lost = s.lossRows(tx, nil)
		for _, g := range s.gaps.List(tx, func(g Gap) bool { return !g.Closed }) {
			st, _ := s.streams.Get(tx, g.StreamID) // streams are never deleted
			gaps = append(gaps, GapRow{g, st.Code})
		}
		return nil
	})
	slices.Reverse(gaps)
	return lost, gaps, err
}
