package domain

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
	"zenvosoft.com/edge-data-buffer-service/internal/spool"
)

const (
	firstWait  = 5 * time.Second // after the first failure; doubles up to longestWait
	longWait   = 5 * time.Minute
	batchBytes = 4 * mb
)

// flow is the delivery state of a destination that need not survive a restart.
type flow struct {
	run    sync.Mutex // held while something is sent
	busy   bool
	fails  int
	next   time.Time
	row    int64 // refused records without an accepted one in between
	served map[int64]int64
	turn   int64
}

func (s *Service) flowOf(id int64) *flow {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.flows[id] == nil {
		s.flows[id] = &flow{served: map[int64]int64{}}
	}
	return s.flows[id]
}

// retry forgets the waiting time of a destination.
func (s *Service) retry(id int64) {
	f := s.flowOf(id)
	s.mu.Lock()
	f.next, f.fails = time.Time{}, 0
	s.mu.Unlock()
	s.poke()
}

// NextTry is the time of the next attempt after a failure, or zero.
func (s *Service) nextTry(id int64) time.Time {
	f := s.flowOf(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	return f.next
}

// Message is what a receiver gets. Records are in the order in which they
// reached the buffer, and N grows by 1 for each record of a stream.
type Message struct {
	Buffer  string         `json:"buffer"`
	Stream  string         `json:"stream"`
	First   int64          `json:"first"`
	Last    int64          `json:"last"`
	Late    bool           `json:"late"` // a single record sent again by hand, out of order
	Records []spool.Record `json:"records"`
}

type job struct {
	route  Route
	stream Stream
}

// jobs lists the routes of a destination that have something to send.
func (s *Service) jobs(tx *store.Tx, destination int64) []job {
	var out []job
	for _, r := range s.routes.List(tx, func(r Route) bool { return r.DestinationID == destination }) {
		if st, err := s.streams.Get(tx, r.StreamID); err == nil && r.Cursor < st.Head {
			out = append(out, job{r, st})
		}
	}
	return out
}

func (s *Service) dispatch(ctx context.Context, now time.Time) {
	var due []int64
	_ = s.db.View(func(tx *store.Tx) error {
		for _, d := range s.destinations.List(tx, func(d Destination) bool { return d.Active && !d.Paused && d.Kind != ToPull }) {
			if len(s.jobs(tx, d.ID)) > 0 {
				due = append(due, d.ID)
			}
		}
		return nil
	})
	for _, id := range due {
		f := s.flowOf(id)
		s.mu.Lock()
		start := !f.busy && !now.Before(f.next)
		f.busy = f.busy || start
		s.mu.Unlock()
		if !start {
			continue
		}
		go func() {
			if _, err := s.Deliver(ctx, id, 500); err != nil {
				if _, known := fault.As(err); !known {
					slog.Error("delivery", "destination", id, "error", err)
				}
			}
			s.mu.Lock()
			f.busy = false
			s.mu.Unlock()
		}()
	}
}

// Deliver sends waiting records in at most batches requests. Streams with a
// higher priority go first; streams of the same priority take turns.
// It returns the number of records that were dealt with.
func (s *Service) Deliver(ctx context.Context, id int64, batches int) (int64, error) {
	f := s.flowOf(id)
	f.run.Lock()
	defer f.run.Unlock()
	total := int64(0)
	for range batches {
		if ctx.Err() != nil {
			return total, nil
		}
		var d Destination
		var name string
		var list []job
		err := s.db.View(func(tx *store.Tx) error {
			var err error
			d, err = s.destinations.Get(tx, id)
			name, list = s.config(tx).Name, s.jobs(tx, id)
			return err
		})
		switch {
		case err != nil:
			return total, err
		case !d.Active || d.Paused:
			return total, fault.Invalid("", "%s is paused or not in use.", d.Code)
		case d.Kind == ToPull:
			return total, fault.Invalid("", "%s fetches its records itself.", d.Code)
		case len(list) == 0:
			return total, nil
		}
		best := list[0]
		for _, j := range list[1:] {
			if j.stream.Priority < best.stream.Priority || (j.stream.Priority == best.stream.Priority && f.served[j.route.ID] < f.served[best.route.ID]) {
				best = j
			}
		}
		f.turn++
		f.served[best.route.ID] = f.turn
		began := time.Now()
		n, err := s.sendBatch(ctx, f, d, name, best)
		total += n
		if err != nil {
			if ctx.Err() != nil {
				return total, nil // the program stops; this is not an outage
			}
			if e := s.failed(f, d, err.Error()); e != nil {
				return total, e
			}
			return total, fault.Invalid("", "%s: %v", d.Code, err)
		}
		if d.MaxRate > 0 {
			rest := time.Duration(float64(n)/float64(d.MaxRate)*float64(time.Second)) - time.Since(began)
			select {
			case <-ctx.Done():
			case <-time.After(max(rest, 0)):
			}
		}
	}
	return total, nil
}

// sendBatch sends the next records of a route and moves its cursor over those
// that were accepted, refused one by one, or damaged on the disk.
func (s *Service) sendBatch(ctx context.Context, f *flow, d Destination, name string, j job) (int64, error) {
	log, err := s.spool.Log(j.stream.ID)
	if err != nil {
		return 0, err
	}
	recs, err := log.Read(j.route.Cursor, int(max(d.Batch, 1)), batchBytes)
	if err != nil {
		return 0, err
	}
	if len(recs) > 0 && recs[len(recs)-1].N >= j.stream.Head {
		// Written a moment ago, but not in the books yet.
		for len(recs) > 0 && recs[len(recs)-1].N >= j.stream.Head {
			recs = recs[:len(recs)-1]
		}
		if len(recs) == 0 {
			return 0, nil
		}
	}
	began := time.Now()
	through := j.stream.Head - 1 // nothing readable is left: all of it is damaged
	var rejects []Reject
	var problem error
	if len(recs) > 0 {
		through, rejects, problem = s.sendRange(ctx, f, d, name, j.stream, recs)
	}
	if through < j.route.Cursor {
		return 0, problem
	}
	took := time.Since(began)
	moved := through + 1 - j.route.Cursor
	err = s.db.Update(func(tx *store.Tx) error {
		r, err := s.routes.Get(tx, j.route.ID)
		if err != nil || r.Cursor != j.route.Cursor {
			return nil // a person changed the route meanwhile; what was sent may be sent again
		}
		sent, size := int64(0), int64(0)
		expect := r.Cursor
		for _, x := range recs {
			if x.N > through {
				break
			}
			if x.N > expect {
				if err := s.lose(tx, j.stream, r.ID, expect, x.N, LostDamaged, "", ""); err != nil {
					return err
				}
			}
			expect = x.N + 1
			sent++
			size += int64(len(x.Data))
		}
		if expect <= through {
			if err := s.lose(tx, j.stream, r.ID, expect, through+1, LostDamaged, "", ""); err != nil {
				return err
			}
		}
		for i := range rejects {
			rejects[i].RouteID, rejects[i].StreamID, rejects[i].DestinationID = r.ID, r.StreamID, d.ID
			if err := s.rejects.Insert(tx, &rejects[i]); err != nil {
				return err
			}
		}
		now := time.Now()
		r.Cursor = through + 1
		if sent > int64(len(rejects)) {
			r.LastAt = now.UTC()
		}
		if err := s.routes.Update(tx, &r); err != nil {
			return err
		}
		if n := sent - int64(len(rejects)); n > 0 {
			if err := s.count(tx, Hour{RouteID: r.ID, Records: n, Bytes: size, Millis: max(took.Milliseconds(), 1)}, now); err != nil {
				return err
			}
		}
		if problem != nil {
			return nil
		}
		return s.working(tx, d.ID, now.UTC())
	})
	if err != nil {
		return 0, err
	}
	if problem == nil {
		s.mu.Lock()
		f.fails, f.next = 0, time.Time{}
		s.mu.Unlock()
	}
	return moved, problem
}

// sendRange sends records and returns the last number that is dealt with. If
// the receiver refuses a batch, the batch is halved until the refused record is
// found, so that one bad record does not hold up the rest. If too many records
// in a row are refused, the fault is assumed to be at the receiver.
func (s *Service) sendRange(ctx context.Context, f *flow, d Destination, name string, st Stream, recs []spool.Record) (through int64, rejects []Reject, err error) {
	refused, err := s.send(ctx, d, Message{Buffer: name, Stream: st.Code, First: recs[0].N, Last: recs[len(recs)-1].N, Records: recs})
	if err == nil {
		f.row = 0
		return recs[len(recs)-1].N, nil, nil
	}
	if !refused {
		return recs[0].N - 1, nil, err
	}
	if len(recs) == 1 {
		if f.row >= d.RefuseMax {
			return recs[0].N - 1, nil, fmt.Errorf("more than %d records in a row were refused, so nothing more is set aside; the last answer was: %w", d.RefuseMax, err)
		}
		f.row++
		r := recs[0]
		return r.N, []Reject{{N: r.N, Seq: r.Seq, Run: r.Run, At: r.At, Received: r.Received, Data: r.Data, Answer: err.Error(), Status: RejectOpen}}, nil
	}
	half := len(recs) / 2
	through, rejects, err = s.sendRange(ctx, f, d, name, st, recs[:half])
	if err != nil {
		return through, rejects, err
	}
	next, more, err := s.sendRange(ctx, f, d, name, st, recs[half:])
	return next, append(rejects, more...), err
}

// send hands a message to the receiver. refused is true when the receiver says
// that the content is not acceptable. Everything else, such as a wrong
// password or a server that is down, concerns all records.
func (s *Service) send(ctx context.Context, d Destination, m Message) (refused bool, err error) {
	if d.Kind == ToFolder {
		return false, s.writeFile(d, m)
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return true, err
	}
	if d.Gzip {
		var small bytes.Buffer
		z := gzip.NewWriter(&small)
		_, _ = z.Write(raw) // a bytes.Buffer does not fail
		_ = z.Close()
		raw = small.Bytes()
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(max(d.TimeoutSec, 1))*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.URL, bytes.NewReader(raw))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", fmt.Sprintf("%s/%s/%d-%d", m.Buffer, m.Stream, m.First, m.Last))
	if d.Gzip {
		req.Header.Set("Content-Encoding", "gzip")
	}
	if d.Header != "" {
		req.Header.Set(d.Header, d.Secret)
	}
	res, err := s.http.Do(req)
	if err != nil {
		return false, err
	}
	defer res.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(res.Body, 300))
	switch res.StatusCode {
	case 200, 201, 202, 204:
		return false, nil
	case 400, 409, 413, 422:
		refused = true
	}
	return refused, fmt.Errorf("answered %s %s", res.Status, bytes.TrimSpace(answer))
}

// writeFile writes one file with one record per line. It gets its final name
// only when it is complete, so that an import never reads half a file.
func (s *Service) writeFile(d Destination, m Message) error {
	dir := filepath.Join(s.export, d.Code)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	name := filepath.Join(dir, fmt.Sprintf("%s-%012d-%012d.ndjson", m.Stream, m.First, m.Last))
	var out bytes.Buffer
	for _, r := range m.Records {
		raw, err := json.Marshal(fileLine{m.Buffer, m.Stream, r})
		if err != nil {
			return err
		}
		out.Write(append(raw, '\n'))
	}
	f, err := os.Create(name + ".tmp")
	if err != nil {
		return err
	}
	_, err = f.Write(out.Bytes())
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(name+".tmp", name)
}

// fileLine is one line of an exported file. The import page reads it back.
type fileLine struct {
	Buffer string `json:"buffer"`
	Stream string `json:"stream"`
	spool.Record
}

func (s *Service) waiting(tx *store.Tx, destination int64) int64 {
	n := int64(0)
	for _, j := range s.jobs(tx, destination) {
		n += j.stream.Head - j.route.Cursor
	}
	return n
}

func (s *Service) endOutage(tx *store.Tx, destination int64, now time.Time) error {
	o, ok := s.outages.First(tx, func(o Outage) bool { return o.DestinationID == destination && o.Open() })
	if !ok {
		return nil
	}
	o.To, o.Backlog = now, s.waiting(tx, destination)
	return s.outages.Update(tx, &o)
}

// working notes that a destination accepts records, and when it has caught up.
func (s *Service) working(tx *store.Tx, destination int64, now time.Time) error {
	if err := s.endOutage(tx, destination, now); err != nil {
		return err
	}
	if s.waiting(tx, destination) > 0 {
		return nil
	}
	for _, o := range s.outages.List(tx, func(o Outage) bool { return o.DestinationID == destination && !o.Open() && o.CaughtUp.IsZero() }) {
		o.CaughtUp = now
		if err := s.outages.Update(tx, &o); err != nil {
			return err
		}
	}
	return nil
}

// failed starts an outage, or renews its description, and sets the next attempt.
func (s *Service) failed(f *flow, d Destination, problem string) error {
	s.mu.Lock()
	f.fails++
	f.next = time.Now().Add(min(firstWait<<min(f.fails-1, 10), longWait))
	s.mu.Unlock()
	return s.db.Update(func(tx *store.Tx) error {
		o, ok := s.outages.First(tx, func(o Outage) bool { return o.DestinationID == d.ID && o.Open() })
		if !ok {
			return s.outages.Insert(tx, &Outage{DestinationID: d.ID, From: time.Now().UTC(), Problem: problem})
		}
		if o.Problem == problem || o.Planned {
			return nil
		}
		o.Problem = problem
		return s.outages.Update(tx, &o)
	})
}

// Try delivers now, without waiting for the next attempt, and reports the problem.
func (s *Service) Try(ctx context.Context, id int64) (int64, error) {
	n, err := s.Deliver(ctx, id, 20)
	if err == nil {
		s.retry(id)
	}
	return n, err
}

// Fetch gives waiting records to a system that collects them. They are given
// again until they are acknowledged.
func (s *Service) Fetch(destination, stream string, limit int) (Message, error) {
	var m Message
	r, st, name, err := s.puller(destination, stream)
	if err != nil {
		return m, err
	}
	log, err := s.spool.Log(st.ID)
	if err != nil {
		return m, err
	}
	m = Message{Buffer: name, Stream: st.Code, First: r.Cursor, Last: r.Cursor - 1, Records: []spool.Record{}}
	recs, err := log.Read(r.Cursor, limit, batchBytes)
	if err != nil {
		return m, err
	}
	for _, x := range recs {
		if x.N < st.Head {
			m.Records = append(m.Records, x)
			m.Last = x.N
		}
	}
	if len(m.Records) == 0 {
		m.Last = st.Head - 1 // only damaged records, which can be acknowledged too
	}
	return m, nil
}

func (s *Service) puller(destination, stream string) (Route, Stream, string, error) {
	var r Route
	var st Stream
	var name string
	err := s.db.View(func(tx *store.Tx) error {
		d, ok := s.destinations.First(tx, func(d Destination) bool { return d.Code == Code(destination) })
		if !ok {
			return fault.Invalid("destination", "There is no destination %q.", destination)
		}
		if d.Kind != ToPull {
			return fault.Invalid("destination", "%s gets its records by %s.", d.Code, d.KindText())
		}
		if d.Paused || !d.Active {
			return fault.Invalid("destination", "%s is paused or not in use.", d.Code)
		}
		name = s.config(tx).Name
		st, ok = s.streams.First(tx, func(x Stream) bool { return x.Code == Code(stream) })
		if ok {
			r, ok = s.routes.First(tx, func(r Route) bool { return r.StreamID == st.ID && r.DestinationID == d.ID })
		}
		if !ok {
			return fault.Invalid("stream", "Stream %q does not go to %s.", stream, d.Code)
		}
		return nil
	})
	return r, st, name, err
}

// Acknowledge confirms that a collecting system has stored everything up to
// and including record through. Repeating it does no harm.
func (s *Service) Acknowledge(destination, stream string, through int64) (int64, error) {
	r, st, _, err := s.puller(destination, stream)
	if err != nil {
		return 0, err
	}
	if through >= st.Head {
		return 0, fault.Invalid("through", "%s has no record %d yet.", st.Code, through)
	}
	if through < r.Cursor {
		return 0, nil
	}
	log, err := s.spool.Log(st.ID)
	if err != nil {
		return 0, err
	}
	done := int64(0)
	err = s.db.Update(func(tx *store.Tx) error {
		r, err := s.routes.Get(tx, r.ID)
		if err != nil || through < r.Cursor {
			return err
		}
		expect, size := r.Cursor, int64(0)
		for expect <= through {
			recs, err := log.Read(expect, 5000, batchBytes)
			if err != nil {
				return err
			}
			if len(recs) == 0 || recs[0].N > through {
				break
			}
			for _, x := range recs {
				if x.N > through {
					break
				}
				if x.N > expect {
					if err := s.lose(tx, st, r.ID, expect, x.N, LostDamaged, "", ""); err != nil {
						return err
					}
				}
				expect = x.N + 1
				done++
				size += int64(len(x.Data))
			}
		}
		if expect <= through {
			if err := s.lose(tx, st, r.ID, expect, through+1, LostDamaged, "", ""); err != nil {
				return err
			}
		}
		now := time.Now()
		r.Cursor, r.LastAt = through+1, now.UTC()
		if err := s.routes.Update(tx, &r); err != nil {
			return err
		}
		if done > 0 {
			if err := s.count(tx, Hour{RouteID: r.ID, Records: done, Bytes: size}, now); err != nil {
				return err
			}
		}
		return s.working(tx, r.DestinationID, now.UTC())
	})
	return done, err
}

// Decide sends a refused record again, or discards it for good.
func (s *Service) Decide(ctx context.Context, actor string, id int64, resend bool, reason string) error {
	var x Reject
	var d Destination
	var st Stream
	var name string
	err := s.db.View(func(tx *store.Tx) error {
		var err error
		if x, err = s.rejects.Get(tx, id); err != nil {
			return err
		}
		if x.Status != RejectOpen {
			return fault.Invalid("", "This record is already dealt with.")
		}
		if d, err = s.destinations.Get(tx, x.DestinationID); err != nil {
			return err
		}
		name = s.config(tx).Name
		st, err = s.streams.Get(tx, x.StreamID)
		return err
	})
	if err != nil {
		return err
	}
	answer := ""
	if resend {
		rec := spool.Record{N: x.N, Seq: x.Seq, Run: x.Run, At: x.At, Received: x.Received, Data: x.Data}
		if d.Paused || !d.Active {
			return fault.Invalid("", "%s is paused or not in use.", d.Code)
		}
		if d.Kind == ToPull {
			return fault.Invalid("", "%s fetches its records itself now. Replay from the time of this record instead.", d.Code)
		}
		if _, err := s.send(ctx, d, Message{Buffer: name, Stream: st.Code, First: x.N, Last: x.N, Late: true, Records: []spool.Record{rec}}); err != nil {
			answer = err.Error()
		}
	}
	err = s.db.Update(func(tx *store.Tx) error {
		x, err := s.rejects.Get(tx, id)
		if err != nil {
			return err
		}
		if x.Status != RejectOpen {
			return fault.Invalid("", "This record is already dealt with.")
		}
		action := "discarded"
		switch {
		case answer != "":
			action, x.Answer = "sent again without success", answer
		case resend:
			action, x.Status, x.By, x.Reason = "sent again", RejectSent, actor, reason
		default:
			x.Status, x.By, x.Reason = RejectDiscarded, actor, reason
		}
		if err := s.rejects.Update(tx, &x); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, action, "reject", id, reason)
	})
	if err == nil && answer != "" {
		return fault.Invalid("", "%s: %s", d.Code, answer)
	}
	return err
}
