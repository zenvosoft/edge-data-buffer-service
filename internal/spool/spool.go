// Package spool keeps machine records in append-only files until every receiver
// has them.
//
// Each stream has its own folder with segment files. A segment is a text file
// with one record per line: eight hexadecimal digits of CRC-32C, a space and
// the record as JSON. A person can read it in an emergency, and damage to one
// line does not affect the next one. Append returns only after the data has
// been flushed to the disk.
package spool

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	indexEvery = 64 // one index entry per so many records
	fileSuffix = ".log"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Record is one record of a machine. N counts the records of a stream in the
// buffer from 1 without gaps and is given by Append.
type Record struct {
	N        int64           `json:"n"`
	Seq      int64           `json:"seq,omitempty"` // number given by the source, 0 = none
	Run      string          `json:"run,omitempty"` // numbering period of the source
	At       time.Time       `json:"at"`            // time given by the source
	Received time.Time       `json:"received"`
	Data     json.RawMessage `json:"data"`
}

type mark struct {
	n        int64
	pos      int64
	received time.Time
}

type segment struct {
	path  string
	first int64
	last  int64 // first-1 while empty
	size  int64
	since time.Time // received time of the first record
	until time.Time // received time of the last record
	index []mark
	count int64
}

// Log is the buffer of one stream.
type Log struct {
	mu       sync.Mutex
	dir      string
	segBytes int64
	segs     []*segment
	active   *os.File
	next     int64
	damaged  int64
	broken   error
}

// Spool is the folder with all streams.
type Spool struct {
	mu       sync.Mutex
	dir      string
	segBytes int64
	logs     map[int64]*Log
}

// Open prepares the folder. A segment is closed when it reaches segBytes.
func Open(dir string, segBytes int64) (*Spool, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create buffer folder: %w", err)
	}
	return &Spool{dir: dir, segBytes: segBytes, logs: map[int64]*Log{}}, nil
}

// Log opens the buffer of a stream and reads it once to check every record.
func (s *Spool) Log(id int64) (*Log, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if l := s.logs[id]; l != nil {
		return l, nil
	}
	l, err := openLog(filepath.Join(s.dir, fmt.Sprintf("stream-%06d", id)), s.segBytes)
	if err != nil {
		return nil, err
	}
	s.logs[id] = l
	return l, nil
}

// Size is the disk space used by all streams that are open.
func (s *Spool) Size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := int64(0)
	for _, l := range s.logs {
		total += l.Size()
	}
	return total
}

// Close closes all files.
func (s *Spool) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	for _, l := range s.logs {
		l.mu.Lock()
		if l.active != nil {
			err = errors.Join(err, l.active.Close())
			l.active = nil
		}
		l.broken = errors.New("the buffer is closed")
		l.mu.Unlock()
	}
	return err
}

func openLog(dir string, segBytes int64) (*Log, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	l := &Log{dir: dir, segBytes: segBytes, next: 1}
	names, err := filepath.Glob(filepath.Join(dir, "*"+fileSuffix))
	if err != nil {
		return nil, err
	}
	sort.Strings(names) // the names have a fixed length
	for i, name := range names {
		first, err := strconv.ParseInt(strings.TrimSuffix(filepath.Base(name), fileSuffix), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%s is not a buffer file", name)
		}
		seg := &segment{path: name, first: first, last: first - 1}
		if err := l.scan(seg, i == len(names)-1); err != nil {
			return nil, err
		}
		l.segs = append(l.segs, seg)
		l.next = max(l.next, seg.last+1, first)
	}
	return l, nil
}

// scan reads a segment, builds its index and counts damaged lines. In the last
// segment, an unfinished line at the end is cut off: its sender never got an answer.
func (l *Log) scan(seg *segment, last bool) error {
	f, err := os.OpenFile(seg.path, os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<16)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if errors.Is(err, io.EOF) {
			if len(line) > 0 && last {
				return f.Truncate(seg.size)
			}
			if len(line) > 0 {
				l.damaged++
			}
			return nil
		}
		if rec, ok := decode(line); ok && rec.N > seg.last {
			seg.add(rec.N, seg.size, rec.Received)
		} else {
			l.damaged++
		}
		seg.size += int64(len(line))
	}
}

func (s *segment) add(n, pos int64, received time.Time) {
	if s.count%indexEvery == 0 {
		s.index = append(s.index, mark{n, pos, received})
	}
	if s.count == 0 {
		s.since = received
	}
	s.count++
	s.last, s.until = n, received
}

func encode(r Record) ([]byte, error) {
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	line := make([]byte, 0, len(raw)+10)
	line = fmt.Appendf(line, "%08x ", crc32.Checksum(raw, castagnoli))
	return append(append(line, raw...), '\n'), nil
}

func decode(line []byte) (Record, bool) {
	var r Record
	line = bytes.TrimSuffix(line, []byte("\n"))
	if len(line) < 10 || line[8] != ' ' {
		return r, false
	}
	sum, err := strconv.ParseUint(string(line[:8]), 16, 32)
	if err != nil || uint32(sum) != crc32.Checksum(line[9:], castagnoli) {
		return r, false
	}
	return r, json.Unmarshal(line[9:], &r) == nil
}

// Append numbers the records, writes them and waits until they are on the disk.
// After an error none of them is in the buffer.
func (l *Log) Append(recs []Record) error {
	if len(recs) == 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.broken != nil {
		return l.broken
	}
	if n := len(l.segs); n == 0 || l.segs[n-1].size >= l.segBytes {
		if err := l.roll(); err != nil {
			return err
		}
	}
	seg := l.segs[len(l.segs)-1]
	if l.active == nil {
		f, err := os.OpenFile(seg.path, os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		if _, err := f.Seek(seg.size, io.SeekStart); err != nil {
			f.Close()
			return err
		}
		l.active = f
	}
	var out []byte
	pos := make([]int64, len(recs))
	for i := range recs {
		recs[i].N = l.next + int64(i)
		line, err := encode(recs[i])
		if err != nil {
			return err
		}
		pos[i] = seg.size + int64(len(out))
		out = append(out, line...)
	}
	_, err := l.active.Write(out)
	if err == nil {
		err = l.active.Sync()
	}
	if err != nil {
		// Take back what may have been written, for example on a full disk.
		cut := l.active.Truncate(seg.size)
		if cut == nil {
			_, cut = l.active.Seek(seg.size, io.SeekStart)
		}
		if cut != nil {
			l.broken = fmt.Errorf("the buffer file %s cannot be repaired while running: %w", seg.path, cut)
		}
		return err
	}
	for i, r := range recs {
		seg.add(r.N, pos[i], r.Received)
	}
	seg.size += int64(len(out))
	l.next += int64(len(recs))
	return nil
}

// roll starts a new segment. The caller holds the lock.
func (l *Log) roll() error {
	if n := len(l.segs); n > 0 && l.segs[n-1].count == 0 && l.segs[n-1].size == 0 && l.segs[n-1].first == l.next {
		return nil // still unused
	}
	name := filepath.Join(l.dir, fmt.Sprintf("%016d%s", l.next, fileSuffix))
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if l.active != nil {
		_ = l.active.Close() // everything in it is already flushed
	}
	l.active = f
	l.segs = append(l.segs, &segment{path: name, first: l.next, last: l.next - 1})
	return nil
}

// Next is the number the next record gets.
func (l *Log) Next() int64 { l.mu.Lock(); defer l.mu.Unlock(); return l.next }

// SetNext moves the numbering forward, so that a number is never used twice
// even if files were lost.
func (l *Log) SetNext(n int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if n <= l.next {
		return nil
	}
	l.next = n
	return l.roll()
}

// First is the lowest number that is still in the files. It equals Next when
// the buffer is empty.
func (l *Log) First() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.segs {
		if s.count > 0 {
			return s.index[0].n
		}
	}
	return l.next
}

// Damaged is the number of lines that could not be read when the buffer was opened.
func (l *Log) Damaged() int64 { l.mu.Lock(); defer l.mu.Unlock(); return l.damaged }

// Size is the disk space in bytes.
func (l *Log) Size() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	total := int64(0)
	for _, s := range l.segs {
		total += s.size
	}
	return total
}

// SizeFrom is the space used by record n and all later ones, exact to one
// index step.
func (l *Log) SizeFrom(n int64) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	total := int64(0)
	for _, s := range l.segs {
		switch {
		case s.count == 0 || s.last < n:
		case s.first >= n:
			total += s.size
		default:
			total += s.size - s.index[s.find(n)].pos
		}
	}
	return total
}

// find returns the last index entry at or before n, or the first entry.
func (s *segment) find(n int64) int {
	i := sort.Search(len(s.index), func(i int) bool { return s.index[i].n > n })
	return max(i-1, 0)
}

// Read returns records from number n on, at most limit of them and about
// maxBytes. A number that is missing in the result was damaged on the disk.
func (l *Log) Read(n int64, limit int, maxBytes int64) ([]Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Record
	size := int64(0)
	err := l.each(n, func(r Record, length int64) bool {
		if len(out) > 0 && size+length > maxBytes {
			return false
		}
		out = append(out, r)
		size += length
		return len(out) < limit
	})
	return out, err
}

// each calls fn for the readable records from n on until fn returns false.
func (l *Log) each(n int64, fn func(r Record, length int64) bool) error {
	for _, s := range l.segs {
		if s.count == 0 || s.last < n {
			continue
		}
		more, err := s.each(n, fn)
		if err != nil || !more {
			return err
		}
	}
	return nil
}

func (s *segment) each(n int64, fn func(r Record, length int64) bool) (bool, error) {
	f, err := os.Open(s.path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	start := s.index[s.find(n)].pos
	r := bufio.NewReaderSize(io.NewSectionReader(f, start, s.size-start), 1<<16)
	for {
		line, err := r.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		rec, ok := decode(line)
		if ok && rec.N >= n && !fn(rec, int64(len(line))) {
			return false, nil
		}
	}
}

// NumberAt is the number of the first record received at or after t, or Next.
func (l *Log) NumberAt(t time.Time) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.segs {
		if s.count == 0 || s.until.Before(t) {
			continue
		}
		i := sort.Search(len(s.index), func(i int) bool { return !s.index[i].received.Before(t) })
		found := l.next
		_, err := s.each(s.index[max(i-1, 0)].n, func(r Record, _ int64) bool {
			if r.Received.Before(t) {
				return true
			}
			found = r.N
			return false
		})
		return found, err
	}
	return l.next, nil
}

// Segment describes a file of the buffer.
type Segment struct {
	First, Last int64
	Size        int64
	Since       time.Time
	Until       time.Time
}

// Segments lists the files with content, oldest first.
func (l *Log) Segments() []Segment {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Segment
	for _, s := range l.segs {
		if s.count > 0 {
			out = append(out, Segment{s.index[0].n, s.last, s.size, s.since, s.until})
		}
	}
	return out
}

// Drop deletes the files whose records are all below n, and returns the space
// that became free. The file in use is closed first if it qualifies.
func (l *Log) Drop(n int64) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	freed := int64(0)
	for len(l.segs) > 0 {
		s := l.segs[0]
		if s.last >= n || (len(l.segs) == 1 && s.size == 0) {
			break
		}
		if len(l.segs) == 1 {
			// Keep one empty file, so that the numbering survives a restart.
			if err := l.roll(); err != nil {
				return freed, err
			}
		}
		if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return freed, err
		}
		freed += s.size
		l.segs = l.segs[1:]
	}
	return freed, nil
}
