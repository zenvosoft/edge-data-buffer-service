// Package audit keeps a history of who changed what.
package audit

import "zenvosoft.com/edge-data-buffer-service/internal/platform/store"

// Entry is one recorded action.
type Entry struct {
	store.Meta
	Actor    string `json:"actor"`
	Action   string `json:"action"`
	Entity   string `json:"entity"`
	EntityID int64  `json:"entity_id"`
	Detail   string `json:"detail"`
}

// Log is the audit trail.
type Log struct {
	entries *store.Table[Entry, *Entry]
}

// New registers the audit table.
func New(db *store.DB) *Log {
	return &Log{entries: store.NewTable[Entry](db, "audit")}
}

// Add records an action in the same transaction as the change it describes.
func (l *Log) Add(tx *store.Tx, actor, action, entity string, id int64, detail string) error {
	return l.entries.Insert(tx, &Entry{Actor: actor, Action: action, Entity: entity, EntityID: id, Detail: detail})
}

// For returns the history of one record, newest first.
func (l *Log) For(tx *store.Tx, entity string, id int64) []Entry {
	return reverse(l.entries.List(tx, func(e Entry) bool {
		return e.Entity == entity && e.EntityID == id
	}))
}

// All returns the whole trail, newest first.
func (l *Log) All(tx *store.Tx) []Entry {
	return reverse(l.entries.List(tx, nil))
}

func reverse(in []Entry) []Entry {
	for i, j := 0, len(in)-1; i < j; i, j = i+1, j-1 {
		in[i], in[j] = in[j], in[i]
	}
	return in
}
