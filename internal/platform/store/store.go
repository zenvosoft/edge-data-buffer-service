// Package store is an embedded, durable, transactional record store.
//
// Rows live in memory for fast reads. Every committed transaction is written
// to an append-only journal and fsynced before Update returns, so committed
// data survives a crash. The journal is folded into a snapshot periodically.
//
// One process owns a data directory at a time.
package store

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

var (
	// ErrNotFound is returned when a record does not exist.
	ErrNotFound = errors.New("record not found")
	// ErrConflict is returned when a record changed since it was read.
	ErrConflict = errors.New("record was changed by someone else")

	errReadOnly = errors.New("store: write attempted in a read-only transaction")
	errNotReady = errors.New("store: database is not open")
)

const compactAfterBytes = 16 << 20

// Meta must be embedded by value in every stored record type.
type Meta struct {
	ID        int64     `json:"id"`
	Version   int64     `json:"version"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// GetMeta exposes the embedded metadata to the store.
func (m *Meta) GetMeta() *Meta { return m }

type op struct {
	Table  string          `json:"t"`
	ID     int64           `json:"id"`
	Data   json.RawMessage `json:"d,omitempty"`
	Delete bool            `json:"x,omitempty"`
}

type entry struct {
	Seq uint64    `json:"seq"`
	At  time.Time `json:"at"`
	Ops []op      `json:"ops"`
}

type tableDump struct {
	Next int64             `json:"next"`
	Rows []json.RawMessage `json:"rows"`
}

type snapshot struct {
	Seq    uint64               `json:"seq"`
	At     time.Time            `json:"at"`
	Tables map[string]tableDump `json:"tables"`
}

type table interface {
	apply(o op) error
	dump() (tableDump, error)
	restore(d tableDump) error
}

// DB is the database handle. It is safe for concurrent use.
type DB struct {
	mu      sync.RWMutex
	dir     string
	tables  map[string]table
	journal *os.File
	size    int64
	seq     uint64
	ready   bool
}

// Open prepares a database directory. Register tables with NewTable and then
// call Load before using it.
func Open(dir string) (*DB, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}
	return &DB{dir: dir, tables: make(map[string]table)}, nil
}

func (db *DB) snapshotPath() string { return filepath.Join(db.dir, "snapshot.json") }
func (db *DB) journalPath() string  { return filepath.Join(db.dir, "journal.jsonl") }

// Load reads the snapshot and replays the journal.
func (db *DB) Load() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.ready {
		return errors.New("store: already loaded")
	}

	raw, err := os.ReadFile(db.snapshotPath())
	switch {
	case err == nil:
		var snap snapshot
		if err := json.Unmarshal(raw, &snap); err != nil {
			return fmt.Errorf("read snapshot: %w", err)
		}
		for name, d := range snap.Tables {
			t, ok := db.tables[name]
			if !ok {
				return fmt.Errorf("snapshot contains unknown table %q", name)
			}
			if err := t.restore(d); err != nil {
				return fmt.Errorf("restore table %s: %w", name, err)
			}
		}
		db.seq = snap.Seq
	case !errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("open snapshot: %w", err)
	}

	f, err := os.OpenFile(db.journalPath(), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("open journal: %w", err)
	}
	size, err := db.replay(f)
	if err != nil {
		f.Close()
		return err
	}
	// Anything after size is a torn write from a crash; it was never committed.
	if err := f.Truncate(size); err != nil {
		f.Close()
		return fmt.Errorf("trim journal: %w", err)
	}
	if _, err := f.Seek(size, io.SeekStart); err != nil {
		f.Close()
		return fmt.Errorf("seek journal: %w", err)
	}
	db.journal, db.size, db.ready = f, size, true
	return nil
}

func (db *DB) replay(f *os.File) (int64, error) {
	r := bufio.NewReaderSize(f, 1<<20)
	var offset int64
	for {
		line, err := r.ReadBytes('\n')
		if errors.Is(err, io.EOF) {
			return offset, nil // an unterminated last line was never committed
		}
		if err != nil {
			return 0, fmt.Errorf("read journal: %w", err)
		}
		var e entry
		if err := json.Unmarshal(bytes.TrimSpace(line), &e); err != nil {
			return 0, fmt.Errorf("journal is damaged at byte %d: %w", offset, err)
		}
		offset += int64(len(line))
		if e.Seq <= db.seq {
			continue // already contained in the snapshot
		}
		for _, o := range e.Ops {
			t, ok := db.tables[o.Table]
			if !ok {
				return 0, fmt.Errorf("journal contains unknown table %q", o.Table)
			}
			if err := t.apply(o); err != nil {
				return 0, fmt.Errorf("replay %s/%d: %w", o.Table, o.ID, err)
			}
		}
		db.seq = e.Seq
	}
}

// Tx is a transaction. It is only valid inside View or Update.
type Tx struct {
	write bool
	ops   []op
	undo  []func()
}

// View runs fn with a consistent read-only view. Do not nest transactions.
func (db *DB) View(fn func(tx *Tx) error) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if !db.ready {
		return errNotReady
	}
	return fn(&Tx{})
}

// Update runs fn in a write transaction. If fn returns an error or panics,
// every change is rolled back. Do not nest transactions.
func (db *DB) Update(fn func(tx *Tx) error) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if !db.ready {
		return errNotReady
	}
	tx := &Tx{write: true}
	committed := false
	defer func() {
		if !committed {
			for i := len(tx.undo) - 1; i >= 0; i-- {
				tx.undo[i]()
			}
		}
	}()
	if err := fn(tx); err != nil {
		return err
	}
	if len(tx.ops) > 0 {
		if err := db.commit(tx.ops); err != nil {
			return err
		}
	}
	committed = true
	if db.size > compactAfterBytes {
		// The transaction is already durable, so a failed compaction is not
		// an error for the caller; it is retried on the next commit.
		_ = db.compact()
	}
	return nil
}

func (db *DB) commit(ops []op) error {
	line, err := json.Marshal(entry{Seq: db.seq + 1, At: time.Now().UTC(), Ops: ops})
	if err != nil {
		return fmt.Errorf("encode transaction: %w", err)
	}
	line = append(line, '\n')
	_, err = db.journal.Write(line)
	if err == nil {
		err = db.journal.Sync()
	}
	if err != nil {
		if terr := db.journal.Truncate(db.size); terr != nil {
			db.ready = false // the journal can no longer be trusted
		} else if _, serr := db.journal.Seek(db.size, io.SeekStart); serr != nil {
			db.ready = false
		}
		return fmt.Errorf("write journal: %w", err)
	}
	db.size += int64(len(line))
	db.seq++
	return nil
}

func (db *DB) snapshot() (snapshot, error) {
	s := snapshot{Seq: db.seq, At: time.Now().UTC(), Tables: make(map[string]tableDump, len(db.tables))}
	for name, t := range db.tables {
		d, err := t.dump()
		if err != nil {
			return s, fmt.Errorf("dump table %s: %w", name, err)
		}
		s.Tables[name] = d
	}
	return s, nil
}

func (db *DB) compact() error {
	s, err := db.snapshot()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	tmp := db.snapshotPath() + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, db.snapshotPath()); err != nil {
		return err
	}
	// A crash here is safe: replay skips entries already in the snapshot.
	if err := db.journal.Truncate(0); err != nil {
		return err
	}
	if _, err := db.journal.Seek(0, io.SeekStart); err != nil {
		db.ready = false
		return err
	}
	db.size = 0
	return nil
}

// Export writes a full backup. The output can be restored by saving it as
// snapshot.json in an empty data directory.
func (db *DB) Export(w io.Writer) error {
	db.mu.RLock()
	if !db.ready {
		db.mu.RUnlock()
		return errNotReady
	}
	s, err := db.snapshot()
	db.mu.RUnlock()
	if err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(s)
}

// Close compacts and closes the database.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.journal == nil {
		return nil
	}
	var err error
	if db.ready && db.size > 0 {
		err = db.compact()
	}
	db.ready = false
	if cerr := db.journal.Close(); err == nil {
		err = cerr
	}
	db.journal = nil
	return err
}

// Row constrains a table to struct types that embed Meta.
type Row[T any] interface {
	*T
	GetMeta() *Meta
}

// Table is a typed collection. Declare fields as *store.Table[Item, *Item]
// and create them with store.NewTable[Item](db, "items").
//
// Returned values are copies, but slices and maps inside them share memory
// with the store: replace such fields, never modify their elements in place.
type Table[T any, P Row[T]] struct {
	name string
	rows map[int64]T
	next int64
}

// NewTable registers a table. Call it before DB.Load.
func NewTable[T any, P Row[T]](db *DB, name string) *Table[T, P] {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.ready {
		panic("store: NewTable called after Load: " + name)
	}
	if _, dup := db.tables[name]; dup {
		panic("store: duplicate table " + name)
	}
	t := &Table[T, P]{name: name, rows: make(map[int64]T), next: 1}
	db.tables[name] = t
	return t
}

// Get returns one record, or ErrNotFound.
func (t *Table[T, P]) Get(tx *Tx, id int64) (T, error) {
	_ = tx.write // a nil transaction is a programming error
	v, ok := t.rows[id]
	if !ok {
		return v, ErrNotFound
	}
	return v, nil
}

// List returns records accepted by keep, ordered by ID. A nil keep returns all.
func (t *Table[T, P]) List(tx *Tx, keep func(T) bool) []T {
	_ = tx.write
	out := make([]T, 0)
	for _, v := range t.rows {
		if keep == nil || keep(v) {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return P(&out[i]).GetMeta().ID < P(&out[j]).GetMeta().ID
	})
	return out
}

// First returns the lowest-ID record accepted by keep.
func (t *Table[T, P]) First(tx *Tx, keep func(T) bool) (T, bool) {
	_ = tx.write
	var best T
	found := false
	for _, v := range t.rows {
		if keep != nil && !keep(v) {
			continue
		}
		if !found || P(&v).GetMeta().ID < P(&best).GetMeta().ID {
			best, found = v, true
		}
	}
	return best, found
}

// Count returns how many records keep accepts. A nil keep counts all.
func (t *Table[T, P]) Count(tx *Tx, keep func(T) bool) int {
	_ = tx.write
	if keep == nil {
		return len(t.rows)
	}
	n := 0
	for _, v := range t.rows {
		if keep(v) {
			n++
		}
	}
	return n
}

// Insert stores a new record and fills in its ID, version and timestamps.
func (t *Table[T, P]) Insert(tx *Tx, v *T) error {
	if !tx.write {
		return errReadOnly
	}
	now := time.Now().UTC()
	m := P(v).GetMeta()
	*m = Meta{ID: t.next, Version: 1, CreatedAt: now, UpdatedAt: now}
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encode %s: %w", t.name, err)
	}
	id, prev := m.ID, t.next
	t.rows[id] = *v
	t.next++
	tx.undo = append(tx.undo, func() {
		delete(t.rows, id)
		t.next = prev
	})
	tx.ops = append(tx.ops, op{Table: t.name, ID: id, Data: raw})
	return nil
}

// Update replaces a record. It fails with ErrConflict when v.Version is not
// the stored version.
func (t *Table[T, P]) Update(tx *Tx, v *T) error {
	if !tx.write {
		return errReadOnly
	}
	m := P(v).GetMeta()
	old, ok := t.rows[m.ID]
	if !ok {
		return ErrNotFound
	}
	om := P(&old).GetMeta()
	if om.Version != m.Version {
		return ErrConflict
	}
	m.CreatedAt = om.CreatedAt
	m.UpdatedAt = time.Now().UTC()
	m.Version++
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encode %s: %w", t.name, err)
	}
	id := m.ID
	t.rows[id] = *v
	tx.undo = append(tx.undo, func() { t.rows[id] = old })
	tx.ops = append(tx.ops, op{Table: t.name, ID: id, Data: raw})
	return nil
}

// Delete removes a record.
func (t *Table[T, P]) Delete(tx *Tx, id int64) error {
	if !tx.write {
		return errReadOnly
	}
	old, ok := t.rows[id]
	if !ok {
		return ErrNotFound
	}
	delete(t.rows, id)
	tx.undo = append(tx.undo, func() { t.rows[id] = old })
	tx.ops = append(tx.ops, op{Table: t.name, ID: id, Delete: true})
	return nil
}

func (t *Table[T, P]) apply(o op) error {
	if o.Delete {
		delete(t.rows, o.ID)
		return nil
	}
	var v T
	if err := json.Unmarshal(o.Data, &v); err != nil {
		return err
	}
	t.rows[o.ID] = v
	if o.ID >= t.next {
		t.next = o.ID + 1
	}
	return nil
}

func (t *Table[T, P]) dump() (tableDump, error) {
	d := tableDump{Next: t.next, Rows: make([]json.RawMessage, 0, len(t.rows))}
	for _, v := range t.rows {
		raw, err := json.Marshal(&v)
		if err != nil {
			return d, err
		}
		d.Rows = append(d.Rows, raw)
	}
	return d, nil
}

func (t *Table[T, P]) restore(d tableDump) error {
	for _, raw := range d.Rows {
		var v T
		if err := json.Unmarshal(raw, &v); err != nil {
			return err
		}
		t.rows[P(&v).GetMeta().ID] = v
	}
	if d.Next > t.next {
		t.next = d.Next
	}
	return nil
}
