package spool

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

var start = time.Date(2026, 3, 1, 6, 0, 0, 0, time.UTC)

func batch(from, n int) []Record {
	out := make([]Record, n)
	for i := range out {
		t := start.Add(time.Duration(from+i) * time.Second)
		out[i] = Record{Seq: int64(from + i), At: t, Received: t, Data: json.RawMessage(fmt.Sprintf(`{"v":%d}`, from+i))}
	}
	return out
}

func open(t *testing.T, dir string, seg int64) (*Spool, *Log) {
	t.Helper()
	s, err := Open(dir, seg)
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.Log(1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, l
}

func TestAppendReadDropReopen(t *testing.T) {
	dir := t.TempDir()
	s, l := open(t, dir, 2000)
	for i := 0; i < 50; i++ {
		if err := l.Append(batch(i*10+1, 10)); err != nil {
			t.Fatal(err)
		}
	}
	if len(l.Segments()) < 10 {
		t.Fatalf("only %d segments", len(l.Segments()))
	}
	for _, from := range []int64{1, 63, 64, 65, 129, 500} {
		got, err := l.Read(from, 100, 1<<20)
		if err != nil || len(got) != int(min(100, 501-from)) || got[0].N != from || got[0].Seq != from {
			t.Fatalf("read from %d: %d records, %v", from, len(got), err)
		}
	}
	if got, _ := l.Read(1, 100, 300); len(got) != 2 {
		t.Fatalf("byte limit gave %d records", len(got))
	}
	if n, err := l.NumberAt(start.Add(200 * time.Second)); err != nil || n != 200 {
		t.Fatalf("NumberAt = %d, %v", n, err)
	}
	if n, _ := l.NumberAt(start.Add(time.Hour)); n != 501 {
		t.Fatalf("NumberAt after the end = %d", n)
	}
	before := l.Size()
	freed, err := l.Drop(250)
	if err != nil || freed == 0 || l.Size() != before-freed {
		t.Fatalf("drop: %d, %v", freed, err)
	}
	first := l.First()
	if first > 250 || first < 200 {
		t.Fatalf("first after drop = %d", first)
	}
	if l.SizeFrom(501) != 0 || l.SizeFrom(first) != l.Size() {
		t.Fatal("SizeFrom is wrong")
	}
	_ = s.Close()
	if err := l.Append(batch(501, 1)); err == nil {
		t.Fatal("append after close was accepted")
	}
	_, l = open(t, dir, 2000)
	if l.Next() != 501 || l.First() != first || l.Damaged() != 0 {
		t.Fatalf("after reopening: next %d, first %d, damaged %d", l.Next(), l.First(), l.Damaged())
	}
	if _, err := l.Drop(l.Next()); err != nil {
		t.Fatal(err)
	}
	if l.First() != 501 || l.Next() != 501 || l.Size() != 0 {
		t.Fatalf("empty buffer: first %d, next %d, size %d", l.First(), l.Next(), l.Size())
	}
	_, l = open(t, dir, 2000)
	if err := l.Append(batch(501, 1)); err != nil || l.Next() != 502 {
		t.Fatalf("numbering did not survive: %d, %v", l.Next(), err)
	}
}

func TestTornAndDamagedLines(t *testing.T) {
	dir := t.TempDir()
	s, l := open(t, dir, 1<<20)
	if err := l.Append(batch(1, 10)); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	names, _ := filepath.Glob(filepath.Join(dir, "*", "*.log"))
	raw, _ := os.ReadFile(names[0])
	raw = bytes.Replace(raw, []byte(`{"v":4}`), []byte(`{"v":5}`), 1) // one changed bit pattern
	raw = append(raw, []byte(`1234abcd {"n":11,"se`)...)              // power failed while writing
	if err := os.WriteFile(names[0], raw, 0o600); err != nil {
		t.Fatal(err)
	}
	_, l = open(t, dir, 1<<20)
	if l.Next() != 11 || l.Damaged() != 1 {
		t.Fatalf("next %d, damaged %d", l.Next(), l.Damaged())
	}
	if err := l.Append(batch(11, 1)); err != nil {
		t.Fatal(err)
	}
	got, err := l.Read(1, 100, 1<<20)
	if err != nil || len(got) != 10 || got[3].N != 5 || got[9].N != 11 {
		t.Fatalf("read %d records, %v", len(got), err)
	}
	if err := l.SetNext(20); err != nil || l.Next() != 20 {
		t.Fatal("SetNext failed")
	}
	if err := l.Append(batch(20, 1)); err != nil {
		t.Fatal(err)
	}
	if got, _ := l.Read(11, 100, 1<<20); len(got) != 2 || got[1].N != 20 {
		t.Fatalf("after SetNext: %+v", got)
	}
}
