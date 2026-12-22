package domain

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
)

func (s *Service) routesOf(tx *store.Tx, stream int64) []Route {
	return s.routes.List(tx, func(r Route) bool { return r.StreamID == stream })
}

// floor is the number below which no destination needs a record any more.
func (s *Service) floor(tx *store.Tx, st Stream) int64 {
	routes := s.routesOf(tx, st.ID)
	if len(routes) == 0 {
		return st.First // records wait for a destination to be added
	}
	n := st.Head
	for _, r := range routes {
		n = min(n, r.Cursor)
	}
	return n
}

// giveUp moves every route of a stream to number n and notes the records that
// were not delivered. It does not delete anything.
func (s *Service) giveUp(tx *store.Tx, st Stream, n int64, cause, by, reason string) error {
	routes := s.routesOf(tx, st.ID)
	for _, r := range routes {
		if r.Cursor >= n {
			continue
		}
		if err := s.lose(tx, st, r.ID, r.Cursor, n, cause, by, reason); err != nil {
			return err
		}
		r.Cursor = n
		if err := s.routes.Update(tx, &r); err != nil {
			return err
		}
	}
	if len(routes) == 0 && st.First < n {
		if err := s.lose(tx, st, 0, st.First, n, cause, by, reason); err != nil {
			return err
		}
	}
	x, err := s.streams.Get(tx, st.ID)
	if err != nil || len(routes) > 0 || x.First >= n {
		return err
	}
	x.First = n
	return s.streams.Update(tx, &x)
}

// lose notes that the records from number from up to, but not including, to
// will not reach a destination. Ranges that follow each other become one line.
func (s *Service) lose(tx *store.Tx, st Stream, route, from, to int64, cause, by, reason string) error {
	l := Loss{StreamID: st.ID, RouteID: route, From: from, To: to - 1, Count: to - from, Cause: cause, By: by, Reason: reason}
	if log, err := s.spool.Log(st.ID); err == nil {
		if recs, err := log.Read(from, 1, 1); err == nil && len(recs) > 0 && recs[0].N < to {
			l.FirstAt, l.LastAt = recs[0].At, recs[0].At
		}
		if recs, err := log.Read(to-1, 1, 1); err == nil && len(recs) > 0 && recs[0].N < to {
			l.LastAt = recs[0].At
		}
	}
	if x, ok := s.losses.First(tx, func(x Loss) bool {
		return x.StreamID == st.ID && x.RouteID == route && x.Cause == cause && x.By == by && x.Reason == reason && x.To == from-1 &&
			x.Recovered == 0 && time.Since(x.CreatedAt) < time.Hour
	}); ok {
		x.To, x.Count = l.To, x.Count+l.Count
		if !l.LastAt.IsZero() {
			x.LastAt = l.LastAt
		}
		return s.losses.Update(tx, &x)
	}
	return s.losses.Insert(tx, &l)
}

// makeRoom frees space for need more bytes. The caller holds s.io.
//
//  1. Delivered records that are kept for a replay go first, oldest first.
//  2. Then undelivered records of streams that allow it, lowest priority first,
//     but never records that are more important than the new ones.
//  3. If that is not enough, the new records are refused and the source keeps them.
func (s *Service) makeRoom(st Stream, need int64) error {
	var quota int64
	var list []Stream
	err := s.db.View(func(tx *store.Tx) error {
		quota = s.config(tx).QuotaMB * mb
		list = s.streams.List(tx, nil)
		return nil
	})
	if err != nil {
		return err
	}
	if s.spool.Size()+need <= quota {
		return nil
	}
	fits := func() bool { return s.spool.Size()+need <= quota }
	if err := s.release(list, func(time.Time) bool { return true }, fits); err != nil {
		return err
	}
	slices.SortStableFunc(list, func(a, b Stream) int { return cmp.Compare(b.Priority, a.Priority) })
	for _, x := range list {
		if x.WhenFull != DropOldest || x.Priority < st.Priority {
			continue
		}
		log, err := s.spool.Log(x.ID)
		if err != nil {
			return err
		}
		for !fits() {
			segs := log.Segments()
			if len(segs) == 0 {
				break
			}
			if err := s.dropTo(x, segs[0].Last+1, LostFull); err != nil {
				return err
			}
		}
	}
	if !fits() {
		return fmt.Errorf("%w: %s of %s are in use and nothing may be deleted", ErrNoRoom, Bytes(s.spool.Size()), Bytes(quota))
	}
	return nil
}

// dropTo writes the loss into the books and then deletes the files. In this
// order a crash in between costs nothing but some disk space.
func (s *Service) dropTo(st Stream, n int64, cause string) error {
	log, err := s.spool.Log(st.ID)
	if err != nil {
		return err
	}
	if err := s.db.Update(func(tx *store.Tx) error {
		x, err := s.streams.Get(tx, st.ID)
		if err != nil {
			return err
		}
		if err := s.giveUp(tx, x, n, cause, "", ""); err != nil {
			return err
		}
		return s.setFirst(tx, st.ID, n)
	}); err != nil {
		return err
	}
	_, err = log.Drop(n)
	return err
}

func (s *Service) setFirst(tx *store.Tx, id, n int64) error {
	x, err := s.streams.Get(tx, id)
	if err != nil || x.First >= n {
		return err
	}
	x.First = n
	return s.streams.Update(tx, &x)
}

// release deletes files whose records are all delivered, oldest first, while
// old accepts the time of the newest record in the file and enough is false.
func (s *Service) release(list []Stream, old func(until time.Time) bool, enough func() bool) error {
	type file struct {
		stream int64
		last   int64
		until  time.Time
	}
	var files []file
	for _, st := range list {
		log, err := s.spool.Log(st.ID)
		if err != nil {
			return err
		}
		var floor int64
		if err := s.db.View(func(tx *store.Tx) error {
			x, err := s.streams.Get(tx, st.ID)
			floor = s.floor(tx, x)
			return err
		}); err != nil {
			return err
		}
		for _, g := range log.Segments() {
			if g.Last < floor && old(g.Until) {
				files = append(files, file{st.ID, g.Last, g.Until})
			}
		}
	}
	slices.SortFunc(files, func(a, b file) int { return a.until.Compare(b.until) })
	for _, f := range files {
		if enough() {
			return nil
		}
		log, err := s.spool.Log(f.stream)
		if err != nil {
			return err
		}
		if err := s.db.Update(func(tx *store.Tx) error { return s.setFirst(tx, f.stream, f.last+1) }); err != nil {
			return err
		}
		if _, err := log.Drop(f.last + 1); err != nil {
			return err
		}
	}
	return nil
}

// Clean gives up records that are too old, deletes delivered records after
// their time, and removes old statistics.
func (s *Service) Clean(now time.Time) error {
	s.io.Lock()
	defer s.io.Unlock()
	var list []Stream
	var days int64
	err := s.db.View(func(tx *store.Tx) error {
		list, days = s.streams.List(tx, nil), s.config(tx).StatDays
		return nil
	})
	if err != nil {
		return err
	}
	var problems error
	for _, st := range list {
		log, err := s.spool.Log(st.ID)
		if err != nil {
			problems = errors.Join(problems, err)
			continue
		}
		if st.MaxAgeHours > 0 {
			n, err := log.NumberAt(now.Add(-time.Duration(st.MaxAgeHours) * time.Hour))
			if err == nil {
				err = s.db.Update(func(tx *store.Tx) error {
					x, err := s.streams.Get(tx, st.ID)
					if err != nil {
						return err
					}
					return s.giveUp(tx, x, n, LostAge, "", "")
				})
			}
			problems = errors.Join(problems, err)
		}
		keep := time.Duration(st.KeepHours) * time.Hour
		err = s.release([]Stream{st}, func(until time.Time) bool { return until.Before(now.Add(-keep)) }, func() bool { return false })
		problems = errors.Join(problems, err)
	}
	limit := now.AddDate(0, 0, -int(days))
	err = s.db.Update(func(tx *store.Tx) error {
		for _, h := range s.hours.List(tx, func(h Hour) bool { return h.Hour.Before(limit) }) {
			if err := s.hours.Delete(tx, h.ID); err != nil {
				return err
			}
		}
		return nil
	})
	return errors.Join(problems, err)
}

// AddRoute sends a stream to a destination: from now on, or with everything
// that is still in the buffer.
func (s *Service) AddRoute(actor string, destination, stream int64, all bool) error {
	s.io.Lock()
	defer s.io.Unlock()
	err := s.db.Update(func(tx *store.Tx) error {
		d, err := s.destinations.Get(tx, destination)
		if err != nil {
			return err
		}
		st, err := s.streams.Get(tx, stream)
		if err != nil {
			return fault.Invalid("stream_id", "Choose a stream.")
		}
		if !d.Active {
			return fault.Invalid("stream_id", "%s is not in use.", d.Code)
		}
		if _, dup := s.routes.First(tx, func(r Route) bool { return r.DestinationID == destination && r.StreamID == stream }); dup {
			return fault.Invalid("stream_id", "%s already goes to %s.", st.Code, d.Code)
		}
		r := Route{StreamID: stream, DestinationID: destination, Start: st.Head, Cursor: st.Head}
		if all {
			r.Start, r.Cursor = st.First, st.First
		}
		if err := s.routes.Insert(tx, &r); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, "added stream", "destination", destination, fmt.Sprintf("%s from record %d", st.Code, r.Start))
	})
	if err == nil {
		s.poke()
	}
	return err
}

// RemoveRoute ends the delivery of a stream to a destination.
func (s *Service) RemoveRoute(actor string, id int64) (int64, error) {
	s.io.Lock()
	defer s.io.Unlock()
	var destination int64
	err := s.db.Update(func(tx *store.Tx) error {
		r, err := s.routes.Get(tx, id)
		if err != nil {
			return err
		}
		destination = r.DestinationID
		st, err := s.streams.Get(tx, r.StreamID)
		if err != nil {
			return err
		}
		if n := st.Head - r.Cursor; n > 0 {
			return fault.Invalid("", "%d records of %s still wait. Deliver them, or skip them first.", n, st.Code)
		}
		if n := s.rejects.Count(tx, func(x Reject) bool { return x.RouteID == id && x.Status == RejectOpen }); n > 0 {
			return fault.Invalid("", "Decide on the %d refused records of %s first.", n, st.Code)
		}
		// Records that were delivered are not wanted by anybody else now.
		if len(s.routesOf(tx, st.ID)) == 1 {
			if err := s.setFirst(tx, st.ID, st.Head); err != nil {
				return err
			}
		}
		if err := s.routes.Delete(tx, id); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, "removed stream", "destination", destination, fmt.Sprintf("%s after record %d", st.Code, r.Cursor-1))
	})
	return destination, err
}

// Skip gives up waiting records received before until, or all when until is zero.
func (s *Service) Skip(actor string, id int64, until time.Time, reason string) (int64, error) {
	s.io.Lock()
	defer s.io.Unlock()
	count := int64(0)
	err := s.db.Update(func(tx *store.Tx) error {
		r, err := s.routes.Get(tx, id)
		if err != nil {
			return err
		}
		st, err := s.streams.Get(tx, r.StreamID)
		if err != nil {
			return err
		}
		to := st.Head
		if !until.IsZero() {
			log, err := s.spool.Log(st.ID)
			if err != nil {
				return err
			}
			if to, err = log.NumberAt(until); err != nil {
				return err
			}
		}
		count = to - r.Cursor
		if count <= 0 {
			return fault.Invalid("until", "No records of %s wait from before this time.", st.Code)
		}
		if err := s.lose(tx, st, r.ID, r.Cursor, to, LostSkipped, actor, reason); err != nil {
			return err
		}
		r.Cursor = to
		if err := s.routes.Update(tx, &r); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, "skipped records", "destination", r.DestinationID, fmt.Sprintf("%d of %s: %s", count, st.Code, reason))
	})
	return count, err
}

// Replay sends records again that were received at or after from, for example
// because the receiver was restored from an old backup.
func (s *Service) Replay(actor string, id int64, from time.Time, reason string) (int64, error) {
	s.io.Lock()
	defer s.io.Unlock()
	count := int64(0)
	err := s.db.Update(func(tx *store.Tx) error {
		r, err := s.routes.Get(tx, id)
		if err != nil {
			return err
		}
		st, err := s.streams.Get(tx, r.StreamID)
		if err != nil {
			return err
		}
		log, err := s.spool.Log(st.ID)
		if err != nil {
			return err
		}
		n, err := log.NumberAt(from)
		if err != nil {
			return err
		}
		n = max(n, st.First)
		count = r.Cursor - n
		if count <= 0 {
			return fault.Invalid("from", "The buffer holds no delivered records of %s from this time on.", st.Code)
		}
		// Records that were lost before are sent now, so they are lost no more.
		for _, l := range s.losses.List(tx, func(l Loss) bool { return l.RouteID == id && l.To >= n && l.Count > 0 }) {
			back := min(l.Count, l.To-max(l.From, n)+1)
			l.Count -= back
			l.Recovered += back
			l.To -= back
			if err := s.losses.Update(tx, &l); err != nil {
				return err
			}
		}
		for _, x := range s.rejects.List(tx, func(x Reject) bool {
			return x.RouteID == id && x.N >= n && (x.Status == RejectOpen || x.Status == RejectDiscarded)
		}) {
			x.Status, x.By, x.Reason = RejectReplayed, actor, reason
			if err := s.rejects.Update(tx, &x); err != nil {
				return err
			}
		}
		r.Cursor, r.Start = n, min(r.Start, n)
		if err := s.routes.Update(tx, &r); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, "started a replay", "destination", r.DestinationID, fmt.Sprintf("%d records of %s, from record %d: %s", count, st.Code, n, reason))
	})
	if err == nil {
		slog.Info("replay started", "route", id, "records", count)
		s.poke()
	}
	return count, err
}
