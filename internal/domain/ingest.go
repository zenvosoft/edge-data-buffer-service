package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
	"zenvosoft.com/edge-data-buffer-service/internal/spool"
)

// ErrNoRoom tells a source to keep its records and send them again later.
var ErrNoRoom = errors.New("the buffer cannot store records now")

// In is one record as a source sends it. Seq 0 means that the source does not
// number its records; without At the time of arrival is used.
type In struct {
	Seq  int64           `json:"seq"`
	At   *time.Time      `json:"at"`
	Data json.RawMessage `json:"data"`
}

// Receipt is the answer to a source. The records it covers are on the disk.
type Receipt struct {
	Stream     string `json:"stream"`
	Accepted   int    `json:"accepted"`
	Duplicates int    `json:"duplicates"`
	Missing    int64  `json:"missing"`  // numbers skipped in this delivery
	LastSeq    int64  `json:"last_seq"` // highest number seen in this numbering period
}

// progress is the state of a stream while records are taken in.
type progress struct {
	st      Stream
	gaps    []Gap // open gaps; ID 0 = new
	touched map[int]bool
}

// take decides about one record: true if it is new. The same function runs when
// a source delivers and when the books are rebuilt from the files after a crash,
// so both give the same result.
func (p *progress) take(run string, seq int64, at *time.Time, now time.Time) (bool, error) {
	st := &p.st
	last := st.LastSeq
	if run != "" && run != st.Run {
		st.Run, last = run, 0
	}
	stamp := now
	if at != nil {
		stamp = *at
	}
	switch {
	case seq == 0:
	case last == 0 || seq == last+1:
		st.LastSeq = seq
	case seq > last+1:
		st.Missing += seq - last - 1
		p.miss(Gap{StreamID: st.ID, Run: st.Run, From: last + 1, To: seq - 1, Before: st.LastAt, After: stamp})
		st.LastSeq = seq
	default:
		if p.fill(seq) {
			st.Missing--
			st.Received++
			return true, nil // late, so it does not move the time of the last record
		}
		if at != nil && at.After(st.LastAt) {
			return false, fault.Invalid("seq", "Number %d was already used, but this record is newer than the last one (%d). If the source started its numbers again, send a new run name, or accept the new numbering on the page of %s.", seq, last, st.Code)
		}
		st.Duplicates++
		return false, nil
	}
	st.Received++
	st.LastAt, st.ReceivedAt = stamp, now
	st.ClockAhead = max(0, stamp.Sub(now).Seconds())
	return true, nil
}

// miss notes a gap. With very many open gaps the newest one is stretched: a
// record that arrives twice is better than a late one taken for a repeat.
func (p *progress) miss(g Gap) {
	at := len(p.gaps)
	if at >= maxGaps {
		for i := range p.gaps {
			if p.gaps[i].Run == g.Run && !p.gaps[i].Closed && (at == len(p.gaps) || p.gaps[i].To > p.gaps[at].To) {
				at = i
			}
		}
	}
	if at == len(p.gaps) {
		p.gaps = append(p.gaps, g)
	} else {
		p.gaps[at].To, p.gaps[at].After = g.To, g.After
	}
	p.touched[at] = true
}

// fill takes a late record out of its gap.
func (p *progress) fill(seq int64) bool {
	for i := range p.gaps {
		g := &p.gaps[i]
		if g.Closed || g.Run != p.st.Run || seq < g.From || seq > g.To {
			continue
		}
		p.touched[i] = true
		switch {
		case g.From == g.To:
			g.Closed = true
		case seq == g.From:
			g.From++
		case seq == g.To:
			g.To--
		default:
			rest := *g
			rest.Meta, rest.From = store.Meta{}, seq+1
			g.To = seq - 1
			p.gaps = append(p.gaps, rest)
			p.touched[len(p.gaps)-1] = true
		}
		return true
	}
	return false
}

func (s *Service) begin(tx *store.Tx, st Stream) *progress {
	return &progress{st: st, touched: map[int]bool{}, gaps: s.gaps.List(tx, func(g Gap) bool { return g.StreamID == st.ID && !g.Closed && g.Run == st.Run })}
}

// keep saves the progress of a stream.
func (s *Service) keep(tx *store.Tx, p *progress, records, size int64, now time.Time) error {
	if err := s.streams.Update(tx, &p.st); err != nil {
		return err
	}
	for i := range p.gaps {
		if !p.touched[i] {
			continue
		}
		var err error
		if p.gaps[i].ID == 0 {
			err = s.gaps.Insert(tx, &p.gaps[i])
		} else {
			err = s.gaps.Update(tx, &p.gaps[i])
		}
		if err != nil {
			return err
		}
	}
	if records == 0 {
		return nil
	}
	return s.count(tx, Hour{StreamID: p.st.ID, Records: records, Bytes: size}, now)
}

// count adds traffic to the hour of now.
func (s *Service) count(tx *store.Tx, h Hour, now time.Time) error {
	h.Hour = now.UTC().Truncate(time.Hour)
	if x, ok := s.hours.First(tx, func(x Hour) bool {
		return x.StreamID == h.StreamID && x.RouteID == h.RouteID && x.Hour.Equal(h.Hour)
	}); ok {
		x.Records += h.Records
		x.Bytes += h.Bytes
		x.Millis += h.Millis
		return s.hours.Update(tx, &x)
	}
	return s.hours.Insert(tx, &h)
}

// Ingest stores records of one stream. Either all new records are on the disk
// when it returns, or none is. Records that the buffer already has are skipped,
// so a source can repeat a delivery after a lost answer.
func (s *Service) Ingest(code, run string, in []In) (Receipt, error) {
	code = Code(code)
	out := Receipt{Stream: code}
	if len(in) == 0 || len(in) > MaxBatch {
		return out, fault.Invalid("records", "Send 1 to %d records.", MaxBatch)
	}
	if len(run) > 60 {
		return out, fault.Invalid("run", "The run name can have at most 60 characters.")
	}
	size := int64(0)
	for i := range in {
		r := &in[i]
		var small bytes.Buffer
		if len(r.Data) == 0 || json.Compact(&small, r.Data) != nil {
			return out, fault.Invalid("data", "Record %d has no valid JSON in data.", i+1)
		}
		if small.Len() > MaxData {
			return out, fault.Invalid("data", "Record %d is larger than %d KB.", i+1, MaxData>>10)
		}
		if r.Seq < 0 {
			return out, fault.Invalid("seq", "Record %d has a negative number.", i+1)
		}
		if r.At != nil && (r.At.Year() < 1990 || r.At.Year() > 2200) {
			return out, fault.Invalid("at", "Record %d has the impossible time %s.", i+1, r.At.Format(time.RFC3339))
		}
		r.Data = small.Bytes()
		size += int64(small.Len()) + 160
	}
	s.io.Lock()
	defer s.io.Unlock()
	st, err := s.streamFor(code)
	if err != nil {
		return out, err
	}
	log, err := s.spool.Log(st.ID)
	if err != nil {
		return out, noRoom(err)
	}
	if log.Next() != st.Head {
		if st, err = s.recover(st.ID); err != nil { // a commit failed after its records were written
			return out, err
		}
	}
	now := time.Now().UTC()
	var p *progress
	_ = s.db.View(func(tx *store.Tx) error { p = s.begin(tx, st); return nil })
	missing := st.Missing
	var recs []spool.Record
	for _, r := range in {
		fresh, err := p.take(run, r.Seq, r.At, now)
		if err != nil {
			return out, err
		}
		if !fresh {
			out.Duplicates++
			continue
		}
		at := now
		if r.At != nil {
			at = r.At.UTC()
		}
		recs = append(recs, spool.Record{Seq: r.Seq, Run: p.st.Run, At: at, Received: now, Data: r.Data})
	}
	if len(recs) > 0 {
		if err := s.makeRoom(st, size); err != nil {
			return out, err
		}
		before := log.Size()
		if err := log.Append(recs); err != nil {
			return out, noRoom(err)
		}
		size = log.Size() - before
		p.st.Head = log.Next()
	} else {
		size = 0
	}
	err = s.db.Update(func(tx *store.Tx) error {
		now, err := s.streams.Get(tx, st.ID)
		if err != nil {
			return err
		}
		// Settings and First may have changed since the records were checked.
		x := p.st
		p.st = now
		p.st.Head, p.st.Run, p.st.LastSeq, p.st.LastAt, p.st.ReceivedAt = x.Head, x.Run, x.LastSeq, x.LastAt, x.ReceivedAt
		p.st.Received, p.st.Duplicates, p.st.Missing, p.st.ClockAhead = x.Received, x.Duplicates, x.Missing, x.ClockAhead
		return s.keep(tx, p, int64(len(recs)), size, time.Now())
	})
	if err != nil {
		return out, err
	}
	out.Accepted, out.LastSeq, out.Missing = len(recs), p.st.LastSeq, max(0, p.st.Missing-missing)
	if len(recs) > 0 {
		s.poke()
	}
	return out, nil
}

func noRoom(err error) error { return fmt.Errorf("%w: %v", ErrNoRoom, err) }

// streamFor finds a stream in use, or adds it if the settings allow that.
func (s *Service) streamFor(code string) (Stream, error) {
	var st Stream
	var found, auto bool
	err := s.db.View(func(tx *store.Tx) error {
		st, found = s.streams.First(tx, func(x Stream) bool { return x.Code == code })
		auto = s.config(tx).AutoCreate
		return nil
	})
	if err != nil {
		return st, err
	}
	if found {
		if !st.Active {
			return st, fault.Invalid("stream", "Stream %s is not in use.", code)
		}
		return st, nil
	}
	if !auto {
		return st, fault.Invalid("stream", "There is no stream %q. Add it first, or allow unknown streams in the settings.", code)
	}
	id, err := s.SaveStream("unknown source", 0, Stream{Code: code, Name: "", Priority: 2, WhenFull: DropOldest, KeepHours: 24, Active: true})
	if err != nil {
		return st, err
	}
	err = s.db.View(func(tx *store.Tx) error { st, err = s.streams.Get(tx, id); return err })
	return st, err
}

// recoverAll compares the books of every stream with its files.
func (s *Service) recoverAll() error {
	var list []Stream
	if err := s.db.View(func(tx *store.Tx) error { list = s.streams.List(tx, nil); return nil }); err != nil {
		return err
	}
	for _, st := range list {
		if _, err := s.recover(st.ID); err != nil {
			return fmt.Errorf("read the buffer of %s: %w", st.Code, err)
		}
	}
	return nil
}

// recover enters records that are in the files but not in the books, which
// happens when the power fails between the two writes. It also notes records
// that the books know but the files have lost.
func (s *Service) recover(id int64) (Stream, error) {
	var st Stream
	log, err := s.spool.Log(id)
	if err != nil {
		return st, err
	}
	if err := s.db.View(func(tx *store.Tx) error { st, err = s.streams.Get(tx, id); return err }); err != nil {
		return st, err
	}
	for st.Head < log.Next() {
		recs, err := log.Read(st.Head, 5000, 8*mb)
		if err != nil {
			return st, err
		}
		if len(recs) == 0 {
			break
		}
		err = s.db.Update(func(tx *store.Tx) error {
			x, err := s.streams.Get(tx, id)
			if err != nil {
				return err
			}
			p := s.begin(tx, x)
			size := int64(0)
			for _, r := range recs {
				at := r.At
				if _, err := p.take(r.Run, r.Seq, &at, r.Received); err != nil {
					return err
				}
				size += int64(len(r.Data)) + 160
			}
			p.st.Head = recs[len(recs)-1].N + 1
			if err := s.keep(tx, p, int64(len(recs)), size, recs[0].Received); err != nil {
				return err
			}
			st = p.st
			return nil
		})
		if err != nil {
			return st, err
		}
		slog.Info("records found in the buffer files after a stop", "stream", st.Code, "records", len(recs))
	}
	if st.Head < log.Next() { // only damaged lines are left
		if err := s.db.Update(func(tx *store.Tx) error {
			x, err := s.streams.Get(tx, id)
			if err != nil {
				return err
			}
			x.Head = log.Next()
			st = x
			return s.streams.Update(tx, &st)
		}); err != nil {
			return st, err
		}
	}
	if err := log.SetNext(st.Head); err != nil {
		return st, err
	}
	return st, s.db.Update(func(tx *store.Tx) error {
		first := log.First()
		if err := s.giveUp(tx, st, first, LostDamaged, "", "The files with these records are not there."); err != nil {
			return err
		}
		x, err := s.streams.Get(tx, id)
		if err != nil || x.First >= first {
			st = x
			return err
		}
		x.First = first
		st = x
		return s.streams.Update(tx, &st)
	})
}

// Receive stores records that come from another buffer. Its record numbers
// have no gaps, so they show whether anything was lost on the way here.
func (s *Service) Receive(m Message) (Receipt, error) {
	if m.Buffer == "" {
		return Receipt{}, fault.Invalid("buffer", "The name of the sending buffer is missing.")
	}
	in := make([]In, len(m.Records))
	for i := range m.Records {
		r := &m.Records[i]
		in[i] = In{Seq: r.N, At: &r.At, Data: r.Data}
	}
	return s.Ingest(m.Stream, m.Buffer, in)
}
