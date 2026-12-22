package domain

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/audit"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
	"zenvosoft.com/edge-data-buffer-service/internal/spool"
)

var ctx = context.Background()

func start(t *testing.T, dir string) *Service {
	t.Helper()
	db, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	sp, err := spool.Open(filepath.Join(dir, "spool"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	s := New(db, audit.New(db), sp, filepath.Join(dir, "export"))
	if err := db.Load(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(); _ = sp.Close() })
	if err := s.recoverAll(); err != nil {
		t.Fatal(err)
	}
	return s
}

func must[T any](t *testing.T) func(v T, err error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func stream(t *testing.T, s *Service, code string, priority int64, full string) int64 {
	t.Helper()
	return must[int64](t)(s.SaveStream("me", 0, Stream{Code: code, Priority: priority, WhenFull: full, KeepHours: 24, Active: true}))
}

func seqs(from, to int64) []In {
	var out []In
	for n := from; n <= to; n++ {
		at := time.Date(2026, 3, 1, 6, 0, int(n), 0, time.UTC)
		out = append(out, In{Seq: n, At: &at, Data: json.RawMessage(fmt.Sprintf(`{"v":%d}`, n))})
	}
	return out
}

func TestNumbersOfTheSource(t *testing.T) {
	s := start(t, t.TempDir())
	id := stream(t, s, "press-1", 2, DropOldest)
	put := must[Receipt](t)
	put(s.Ingest("PRESS-1", "", seqs(1, 5)))
	if r := put(s.Ingest("PRESS-1", "", seqs(4, 6))); r.Accepted != 1 || r.Duplicates != 2 {
		t.Fatalf("%+v", r)
	}
	if r := put(s.Ingest("PRESS-1", "", seqs(10, 10))); r.Missing != 3 {
		t.Fatalf("%+v", r)
	}
	if r := put(s.Ingest("PRESS-1", "", seqs(8, 8))); r.Accepted != 1 {
		t.Fatalf("late record: %+v", r)
	}
	v := must[StreamView](t)(s.StreamByID(id))
	if v.Missing != 2 || v.OpenGaps != 2 || v.Received != 8 || v.Completeness() != 80 {
		t.Fatalf("missing %d, gaps %d, received %d, %v%%", v.Missing, v.OpenGaps, v.Received, v.Completeness())
	}
	// The source lost its memory: low numbers with new times must not be taken for repeats.
	now := time.Now()
	fresh := []In{{Seq: 1, At: &now, Data: json.RawMessage(`1`)}}
	if _, err := s.Ingest("PRESS-1", "", fresh); err == nil {
		t.Fatal("a restarted numbering was swallowed")
	}
	if r := put(s.Ingest("PRESS-1", "boot-2", fresh)); r.Accepted != 1 {
		t.Fatalf("%+v", r)
	}
	if err := s.Renumber("me", id, "new logger"); err != nil {
		t.Fatal(err)
	}
	if r := put(s.Ingest("PRESS-1", "", fresh)); r.Accepted != 1 {
		t.Fatalf("%+v", r)
	}
	if _, err := s.Ingest("NOBODY", "", fresh); err == nil {
		t.Fatal("unknown stream was accepted")
	}
}

func destination(t *testing.T, s *Service, d Destination) int64 {
	t.Helper()
	d.Active, d.TimeoutSec = true, 5
	if d.Batch == 0 {
		d.Batch = 100
	}
	if d.RefuseMax == 0 {
		d.RefuseMax = 5
	}
	return must[int64](t)(s.SaveDestination("me", 0, d))
}

func TestOutageOrderAndPoisonRecord(t *testing.T) {
	up := false
	got := map[string][]int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !up {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		var m Message
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &m)
		for _, x := range m.Records {
			if x.Seq == 37 && !m.Late {
				w.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
		}
		for _, x := range m.Records {
			got[m.Stream] = append(got[m.Stream], x.Seq)
		}
	}))
	defer srv.Close()
	s := start(t, t.TempDir())
	low, high := stream(t, s, "LOW", 3, DropOldest), stream(t, s, "HIGH", 1, RefuseNew)
	d := destination(t, s, Destination{Code: "MES", Kind: ToHTTP, URL: srv.URL})
	for _, id := range []int64{low, high} {
		if err := s.AddRoute("me", d, id, true); err != nil {
			t.Fatal(err)
		}
	}
	must[Receipt](t)(s.Ingest("LOW", "", seqs(1, 60)))
	must[Receipt](t)(s.Ingest("HIGH", "", seqs(1, 250)))
	if _, err := s.Deliver(ctx, d, 10); err == nil {
		t.Fatal("no problem reported")
	}
	v := must[DestinationView](t)(s.DestinationByID(d))
	if v.Waiting != 310 || v.Outage.ID == 0 || v.NextTry.IsZero() {
		t.Fatalf("waiting %d, outage %+v", v.Waiting, v.Outage)
	}
	up = true
	if n := must[int64](t)(s.Deliver(ctx, d, 1)); n != 100 || len(got["HIGH"]) != 99 || len(got["LOW"]) != 0 {
		t.Fatalf("first batch: %d, %v", n, got)
	}
	must[int64](t)(s.Deliver(ctx, d, 100))
	for code, want := range map[string]int{"HIGH": 249, "LOW": 59} {
		if len(got[code]) != want {
			t.Fatalf("%s got %d", code, len(got[code]))
		}
		for i := 1; i < want; i++ {
			if got[code][i] <= got[code][i-1] {
				t.Fatalf("%s is out of order", code)
			}
		}
	}
	v = must[DestinationView](t)(s.DestinationByID(d))
	if v.Waiting != 0 || v.Rejects != 2 || v.Outage.ID != 0 || v.Outages[0].Backlog != 210 || v.Outages[0].CaughtUp.IsZero() {
		t.Fatalf("after the outage: %+v", v)
	}
	if r := v.Routes[0]; r.Stream.Code != "HIGH" || r.Total != 250 || r.Delivered() != 249 || r.Refused != 1 || r.Percent() != 99.6 {
		t.Fatalf("balance %+v", r)
	}
	if err := s.Decide(ctx, "me", 1, true, "receiver repaired"); err != nil {
		t.Fatal(err)
	}
	if list := got["HIGH"]; list[len(list)-1] != 37 {
		t.Fatal("the refused record was not sent again")
	}
	// A receiver that refuses everything is a fault of the receiver.
	bad := destination(t, s, Destination{Code: "BAD", Kind: ToHTTP, URL: srv.URL, RefuseMax: 2, Batch: 1})
	if err := s.AddRoute("me", bad, low, false); err != nil {
		t.Fatal(err)
	}
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(400) })
	must[Receipt](t)(s.Ingest("LOW", "", seqs(61, 70)))
	if _, err := s.Deliver(ctx, bad, 100); err == nil || !strings.Contains(err.Error(), "in a row") {
		t.Fatalf("err = %v", err)
	}
	if v = must[DestinationView](t)(s.DestinationByID(bad)); v.Rejects != 2 || v.Waiting != 8 {
		t.Fatalf("rejects %d, waiting %d", v.Rejects, v.Waiting)
	}
}

func TestFullBufferKeepsWhatMatters(t *testing.T) {
	s := start(t, t.TempDir())
	if err := s.SaveConfig("me", Config{Name: "EDGE-9", QuotaMB: 1, WarnHours: 1, ClockSec: 60, StatDays: 30}); err != nil {
		t.Fatal(err)
	}
	stream(t, s, "ALARMS", 1, RefuseNew)
	low := stream(t, s, "VIBRATION", 3, DropOldest)
	d := destination(t, s, Destination{Code: "CLOUD", Kind: ToPull})
	for id := int64(1); id <= 2; id++ {
		if err := s.AddRoute("me", d, id, true); err != nil {
			t.Fatal(err)
		}
	}
	big := json.RawMessage(`"` + strings.Repeat("x", 9000) + `"`)
	for range 20 {
		if _, err := s.Ingest("ALARMS", "", []In{{Data: big}}); err != nil {
			t.Fatal(err)
		}
	}
	for range 200 {
		if _, err := s.Ingest("VIBRATION", "", []In{{Data: big}}); err != nil {
			t.Fatal(err)
		}
	}
	if s.spool.Size() > mb {
		t.Fatalf("size %d is above the quota", s.spool.Size())
	}
	v := must[StreamView](t)(s.StreamByID(low))
	r := v.Routes[0]
	if r.Lost == 0 || r.Lost+r.Waiting != 200 || len(v.Losses) != 1 || v.Losses[0].Cause != LostFull || v.Losses[0].From != 1 || v.Losses[0].Count != r.Lost {
		t.Fatalf("lost %d, waiting %d, %+v", r.Lost, r.Waiting, v.Losses)
	}
	if a := must[RouteRow](t)(s.RouteByID(1)); a.Lost != 0 || a.Waiting != 20 {
		t.Fatalf("alarms: %+v", a)
	}
	// Alarms push out vibration data until only alarms are left, then they are refused.
	var err error
	n := 20
	for err == nil {
		if _, err = s.Ingest("ALARMS", "", []In{{Data: big}}); err == nil {
			n++
		}
	}
	if !errors.Is(err, ErrNoRoom) || n < 100 {
		t.Fatalf("stopped after %d: %v", n, err)
	}
	if a := must[RouteRow](t)(s.RouteByID(1)); a.Lost != 0 || a.Waiting != int64(n) {
		t.Fatalf("alarms: %+v", a)
	}
	if v = must[StreamView](t)(s.StreamByID(low)); v.Waiting != 0 || v.Routes[0].Lost != 200 {
		t.Fatalf("vibration: waiting %d, lost %d", v.Waiting, v.Routes[0].Lost)
	}
}

func TestPullReplaySkipAndRemove(t *testing.T) {
	s := start(t, t.TempDir())
	id := stream(t, s, "OVEN", 2, DropOldest)
	d := destination(t, s, Destination{Code: "HIST", Kind: ToPull})
	begin := time.Now().Add(-time.Minute)
	if err := s.AddRoute("me", d, id, false); err != nil {
		t.Fatal(err)
	}
	must[Receipt](t)(s.Ingest("OVEN", "", seqs(1, 50)))
	m := must[Message](t)(s.Fetch("hist", "oven", 20))
	if len(m.Records) != 20 || m.First != 1 || m.Last != 20 {
		t.Fatalf("%d records, %d-%d", len(m.Records), m.First, m.Last)
	}
	if n := must[int64](t)(s.Acknowledge("HIST", "OVEN", 20)); n != 20 {
		t.Fatal(n)
	}
	if n := must[int64](t)(s.Acknowledge("HIST", "OVEN", 20)); n != 0 {
		t.Fatal("repeated confirmation counted again")
	}
	if _, err := s.Acknowledge("HIST", "OVEN", 51); err == nil {
		t.Fatal("confirmed a record that does not exist")
	}
	if n := must[int64](t)(s.Skip("me", 1, time.Time{}, "test data")); n != 30 {
		t.Fatal(n)
	}
	r := must[RouteRow](t)(s.RouteByID(1))
	if r.Lost != 30 || r.Delivered() != 20 || r.Waiting != 0 {
		t.Fatalf("%+v", r)
	}
	if n := must[int64](t)(s.Replay("me", 1, begin, "restored from backup")); n != 50 {
		t.Fatal(n)
	}
	r = must[RouteRow](t)(s.RouteByID(1))
	if r.Lost != 0 || r.Delivered() != 0 || r.Waiting != 50 {
		t.Fatalf("after replay: %+v", r)
	}
	if _, err := s.RemoveRoute("me", 1); err == nil {
		t.Fatal("removed a route with waiting records")
	}
	must[int64](t)(s.Acknowledge("HIST", "OVEN", 50))
	// Kept for a replay for 24 hours, then deleted.
	if err := s.Clean(time.Now()); err != nil || s.spool.Size() == 0 {
		t.Fatal("deleted too early", err)
	}
	if err := s.Clean(time.Now().Add(25 * time.Hour)); err != nil || s.spool.Size() != 0 {
		t.Fatal("not deleted", s.spool.Size(), err)
	}
	if _, err := s.Replay("me", 1, begin, "again"); err == nil {
		t.Fatal("replayed deleted records")
	}
	if _, err := s.RemoveRoute("me", 1); err != nil {
		t.Fatal(err)
	}
}

func TestAgeLimitAndRestart(t *testing.T) {
	dir := t.TempDir()
	s := start(t, dir)
	id := must[int64](t)(s.SaveStream("me", 0, Stream{Code: "TEMP", Priority: 2, WhenFull: DropOldest, MaxAgeHours: 10, Active: true}))
	d := destination(t, s, Destination{Code: "FILES", Kind: ToFolder, Batch: 30})
	if err := s.AddRoute("me", d, id, true); err != nil {
		t.Fatal(err)
	}
	must[Receipt](t)(s.Ingest("TEMP", "", seqs(1, 40)))
	if err := s.Clean(time.Now().Add(11 * time.Hour)); err != nil {
		t.Fatal(err)
	}
	if r := must[RouteRow](t)(s.RouteByID(1)); r.Lost != 40 || r.Waiting != 0 {
		t.Fatalf("%+v", r)
	}
	// Records reach the files, then the power fails before the books are written.
	log := must[*spool.Log](t)(s.spool.Log(id))
	at := time.Now().UTC()
	if err := log.Append([]spool.Record{{Seq: 41, At: at, Received: at, Data: json.RawMessage(`1`)}, {Seq: 44, At: at, Received: at, Data: json.RawMessage(`2`)}}); err != nil {
		t.Fatal(err)
	}
	_ = s.db.Close()
	_ = s.spool.Close()
	s = start(t, dir)
	v := must[StreamView](t)(s.StreamByID(id))
	if v.Head != 43 || v.LastSeq != 44 || v.Received != 42 || v.Missing != 2 || v.Waiting != 2 {
		t.Fatalf("after the restart: %+v", v.Stream)
	}
	if r := must[Receipt](t)(s.Ingest("TEMP", "", []In{{Seq: 44, At: &at, Data: json.RawMessage(`2`)}})); r.Duplicates != 1 {
		t.Fatal("the record was stored twice")
	}
	if n := must[int64](t)(s.Deliver(ctx, d, 10)); n != 2 {
		t.Fatal(n)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "export", "FILES", "TEMP-000000000041-000000000042.ndjson"))
	if err != nil || strings.Count(string(raw), "\n") != 2 || !strings.Contains(string(raw), `"seq":44`) {
		t.Fatalf("%s %v", raw, err)
	}
	// The buffer folder is lost, but the books are not: numbers are not used again.
	must[Receipt](t)(s.Ingest("TEMP", "", seqs(45, 46)))
	_ = s.db.Close()
	_ = s.spool.Close()
	if err := os.RemoveAll(filepath.Join(dir, "spool")); err != nil {
		t.Fatal(err)
	}
	s = start(t, dir)
	r := must[RouteRow](t)(s.RouteByID(1))
	if r.Stream.Head != 45 || r.Waiting != 0 || r.Lost != 42 {
		t.Fatalf("after losing the files: head %d, waiting %d, lost %d", r.Stream.Head, r.Waiting, r.Lost)
	}
}

func TestChainOfBuffers(t *testing.T) {
	site := start(t, t.TempDir())
	stream(t, site, "CELL", 2, DropOldest)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m Message
		_ = json.NewDecoder(r.Body).Decode(&m)
		if _, err := site.Receive(m); err != nil {
			http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		}
	}))
	defer srv.Close()
	edge := start(t, t.TempDir())
	id := stream(t, edge, "CELL", 2, DropOldest)
	d := destination(t, edge, Destination{Code: "SITE", Kind: ToHTTP, URL: srv.URL, Batch: 7})
	if err := edge.AddRoute("me", d, id, true); err != nil {
		t.Fatal(err)
	}
	must[Receipt](t)(edge.Ingest("CELL", "", seqs(1, 40)))
	must[int64](t)(edge.Deliver(ctx, d, 100))
	must[int64](t)(edge.Replay("me", 1, time.Now().Add(-time.Hour), "check")) // sent twice, stored once
	must[int64](t)(edge.Deliver(ctx, d, 100))
	v := must[StreamView](t)(site.StreamByID(1))
	if v.Received != 40 || v.Duplicates != 40 || v.Missing != 0 || v.Run != "EDGE-1" {
		t.Fatalf("%+v", v.Stream)
	}
}

func TestLinesAndImport(t *testing.T) {
	s := start(t, t.TempDir())
	id := stream(t, s, "SAW", 2, DropOldest)
	s.Check = func(secret string) bool { return secret == "good" }
	client, server := net.Pipe()
	go s.converse(server)
	defer client.Close()
	r := bufio.NewReader(client)
	say := func(text, want string) {
		t.Helper()
		go func() { _, _ = io.WriteString(client, text) }()
		for _, w := range strings.Split(want, "|") {
			if got, err := r.ReadString('\n'); err != nil || !strings.HasPrefix(got, w) {
				t.Fatalf("%q: got %q, want %q", text, got, w)
			}
		}
	}
	say("AUTH good\n", "OK")
	say("SAW 1 2026-03-01T06:00:00Z {\"rpm\":1200}\nSAW 2 - blade ok\n", "OK 1|OK 2")
	say("SAW 2 2026-03-01T06:00:00Z 5\n", "OK 2") // a repeat is fine
	say("SAW x - 5\n", "NO")
	say("SAW 3 - 1\nNONE 1 - 1\n", "OK 3|NO There is no stream")
	table := "time;seq;temp;code\n2026-03-01 06:00:00;5;21.5;007\n2026-03-01 06:01:00;6;;x\n"
	x := must[Import](t)(s.ImportFile("me", "a.csv", []byte(table), "saw", false))
	if x.Records != 2 {
		t.Fatalf("%+v", x)
	}
	if _, err := s.ImportFile("me", "b.csv", []byte(table), "saw", false); err == nil {
		t.Fatal("the same file was loaded twice")
	}
	_, _, recs, err := s.Records(id, 4, time.Time{}, 10)
	if err != nil || len(recs) != 2 || string(recs[0].Data) != `{"code":"007","temp":21.5}` || string(recs[1].Data) != `{"code":"x","temp":null}` {
		t.Fatalf("%+v %v", recs, err)
	}
}
