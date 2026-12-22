package domain

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/audit"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
	"zenvosoft.com/edge-data-buffer-service/internal/spool"
)

// Service is the entry point to the buffer.
type Service struct {
	Host  string                   // address for the line protocol
	Check func(secret string) bool // tells whether an API token may send records

	db           *store.DB
	audit        *audit.Log
	spool        *spool.Spool
	export       string
	http         *http.Client
	configs      *store.Table[Config, *Config]
	streams      *store.Table[Stream, *Stream]
	gaps         *store.Table[Gap, *Gap]
	destinations *store.Table[Destination, *Destination]
	routes       *store.Table[Route, *Route]
	losses       *store.Table[Loss, *Loss]
	rejects      *store.Table[Reject, *Reject]
	outages      *store.Table[Outage, *Outage]
	hours        *store.Table[Hour, *Hour]
	imports      *store.Table[Import, *Import]

	io    sync.Mutex // held while records are added or deleted; taken before a transaction
	mu    sync.Mutex // guards the fields below
	flows map[int64]*flow
	lines *listener
	wake  chan struct{}
}

// New registers the tables. Buffer files are kept in sp, files for folder
// destinations are written below export.
func New(db *store.DB, log *audit.Log, sp *spool.Spool, export string) *Service {
	return &Service{
		db: db, audit: log, spool: sp, export: export,
		http: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse // a redirect would turn the POST into a GET
		}},
		configs:      store.NewTable[Config](db, "config"),
		streams:      store.NewTable[Stream](db, "streams"),
		gaps:         store.NewTable[Gap](db, "gaps"),
		destinations: store.NewTable[Destination](db, "destinations"),
		routes:       store.NewTable[Route](db, "routes"),
		losses:       store.NewTable[Loss](db, "losses"),
		rejects:      store.NewTable[Reject](db, "rejects"),
		outages:      store.NewTable[Outage](db, "outages"),
		hours:        store.NewTable[Hour](db, "hours"),
		imports:      store.NewTable[Import](db, "imports"),
		flows:        map[int64]*flow{},
		wake:         make(chan struct{}, 1),
	}
}

// Start opens the buffer files, brings the books in line with them and starts
// the delivery.
func (s *Service) Start(ctx context.Context) error {
	if err := s.recoverAll(); err != nil {
		return err
	}
	cfg, err := s.Config()
	if err != nil {
		return err
	}
	if !cfg.Alive.IsZero() && time.Since(cfg.Alive) > 3*time.Minute {
		if err := s.db.Update(func(tx *store.Tx) error {
			return s.outages.Insert(tx, &Outage{From: cfg.Alive, To: time.Now().UTC(), CaughtUp: time.Now().UTC(), Problem: "The buffer service was not running."})
		}); err != nil {
			return err
		}
	}
	if err := s.alive(); err != nil {
		return err
	}
	s.listen(cfg.Port) // a port in use must not stop the buffer; the settings page shows the problem
	go s.loop(ctx)
	return nil
}

func (s *Service) loop(ctx context.Context) {
	tick, slow := time.NewTicker(time.Second), time.NewTicker(30*time.Second)
	defer tick.Stop()
	defer slow.Stop()
	for {
		select {
		case <-ctx.Done():
			s.listen(0)
			return
		case <-tick.C:
		case <-s.wake:
		case <-slow.C:
			if err := s.Clean(time.Now()); err != nil {
				slog.Error("clean the buffer", "error", err)
			}
			if err := s.alive(); err != nil {
				slog.Error("note that the buffer is running", "error", err)
			}
		}
		s.dispatch(ctx, time.Now())
	}
}

func (s *Service) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Service) config(tx *store.Tx) Config {
	if c, ok := s.configs.First(tx, nil); ok {
		return c
	}
	return defaults()
}

// Config returns the settings.
func (s *Service) Config() (Config, error) {
	var c Config
	err := s.db.View(func(tx *store.Tx) error { c = s.config(tx); return nil })
	return c, err
}

func (s *Service) putConfig(tx *store.Tx, c *Config) error {
	if c.ID == 0 {
		return s.configs.Insert(tx, c)
	}
	return s.configs.Update(tx, c)
}

func (s *Service) alive() error {
	return s.db.Update(func(tx *store.Tx) error {
		c := s.config(tx)
		c.Alive = time.Now().UTC()
		return s.putConfig(tx, &c)
	})
}

// SaveConfig changes the settings.
func (s *Service) SaveConfig(actor string, in Config) error {
	in.Name = Code(in.Name)
	if !validCode(in.Name) {
		return fault.Invalid("name", "Use letters, digits, dot, dash and underscore for the name.")
	}
	err := s.db.Update(func(tx *store.Tx) error {
		c := s.config(tx)
		if c.Name != in.Name && s.streams.Count(tx, func(x Stream) bool { return x.Received > 0 }) > 0 {
			return fault.Invalid("name", "The name cannot change any more: receivers know the records by it.")
		}
		detail := fmt.Sprintf("%s, %d MB, line port %d", in.Name, in.QuotaMB, in.Port)
		c.Name, c.QuotaMB, c.WarnHours, c.ClockSec, c.StatDays = in.Name, in.QuotaMB, in.WarnHours, in.ClockSec, in.StatDays
		c.AutoCreate, c.Port = in.AutoCreate, in.Port
		if err := s.putConfig(tx, &c); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, "changed settings", "config", c.ID, detail)
	})
	if err != nil {
		return err
	}
	if problem := s.listen(in.Port); problem != "" {
		return fault.Invalid("port", "Saved, but the line port cannot be opened: %s", problem)
	}
	return nil
}

func checkStream(in *Stream) error {
	in.Code = Code(in.Code)
	switch {
	case !validCode(in.Code):
		return fault.Invalid("code", "Use letters, digits, dot, dash and underscore for the code.")
	case in.Priority < 1 || in.Priority > 3:
		return fault.Invalid("priority", "Choose a priority.")
	case in.WhenFull != DropOldest && in.WhenFull != RefuseNew:
		return fault.Invalid("when_full", "Choose what happens when the buffer is full.")
	}
	return nil
}

// SaveStream adds a stream when id is zero and changes it otherwise.
func (s *Service) SaveStream(actor string, id int64, in Stream) (int64, error) {
	if err := checkStream(&in); err != nil {
		return 0, err
	}
	err := s.db.Update(func(tx *store.Tx) error {
		if _, dup := s.streams.First(tx, func(x Stream) bool { return x.ID != id && x.Code == in.Code }); dup {
			return fault.Invalid("code", "%s already exists.", in.Code)
		}
		if id == 0 {
			in.Head, in.First = 1, 1
			if err := s.streams.Insert(tx, &in); err != nil {
				return err
			}
			id = in.ID
			return s.audit.Add(tx, actor, "added", "stream", id, in.Label())
		}
		x, err := s.streams.Get(tx, id)
		if err != nil {
			return err
		}
		if x.Code != in.Code && x.Received > 0 {
			return fault.Invalid("code", "The code cannot change after records arrived: receivers know the stream by it.")
		}
		x.Code, x.Name, x.Area, x.Priority, x.WhenFull = in.Code, in.Name, in.Area, in.Priority, in.WhenFull
		x.MaxAgeHours, x.KeepHours, x.SilenceMin, x.Active = in.MaxAgeHours, in.KeepHours, in.SilenceMin, in.Active
		if err := s.streams.Update(tx, &x); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, "changed", "stream", id, fmt.Sprintf("%s, priority %s, when full %s, give up after %d h, keep %d h, in use %t", x.Label(), x.PriorityText(), x.WhenFull, x.MaxAgeHours, x.KeepHours, x.Active))
	})
	return id, err
}

// Renumber accepts that a source starts its numbers again, for example after
// its memory was cleared.
func (s *Service) Renumber(actor string, id int64, reason string) error {
	s.io.Lock()
	defer s.io.Unlock()
	return s.db.Update(func(tx *store.Tx) error {
		x, err := s.streams.Get(tx, id)
		if err != nil {
			return err
		}
		if x.LastSeq == 0 {
			return fault.Invalid("", "%s has no numbers yet, so it accepts any first number.", x.Code)
		}
		old := x.LastSeq
		// A run of its own keeps old gaps apart from the new numbers.
		x.LastSeq, x.Run = 0, fmt.Sprintf("restart-%d", x.Head)
		if err := s.streams.Update(tx, &x); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, "accepted new numbering", "stream", id, fmt.Sprintf("after %d: %s", old, reason))
	})
}

// SaveDestination adds a destination when id is zero and changes it otherwise.
// An empty secret keeps the stored one unless the address or header changes.
func (s *Service) SaveDestination(actor string, id int64, in Destination) (int64, error) {
	in.Code = Code(in.Code)
	if !validCode(in.Code) {
		return 0, fault.Invalid("code", "Use letters, digits, dot, dash and underscore for the code.")
	}
	switch in.Kind {
	case ToHTTP:
		u, err := url.Parse(in.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
			return 0, fault.Invalid("url", "Enter a full address that starts with http:// or https://, without a password in it.")
		}
		if in.Header != "" && (strings.ContainsAny(in.Header, " :\r\n\t") || strings.ContainsAny(in.Secret, "\r\n")) {
			return 0, fault.Invalid("header", "Enter the header name only, such as Authorization.")
		}
	case ToFolder, ToPull:
		in.URL, in.Header, in.Secret, in.Gzip = "", "", "", false
	default:
		return 0, fault.Invalid("kind", "Choose a way.")
	}
	err := s.db.Update(func(tx *store.Tx) error {
		if _, dup := s.destinations.First(tx, func(x Destination) bool { return x.ID != id && x.Code == in.Code }); dup {
			return fault.Invalid("code", "%s already exists.", in.Code)
		}
		if id == 0 {
			if err := s.destinations.Insert(tx, &in); err != nil {
				return err
			}
			id = in.ID
			return s.audit.Add(tx, actor, "added", "destination", id, in.Label()+", "+in.KindText())
		}
		x, err := s.destinations.Get(tx, id)
		if err != nil {
			return err
		}
		if x.Code != in.Code && s.routes.Count(tx, func(r Route) bool { return r.DestinationID == id }) > 0 {
			return fault.Invalid("code", "The code cannot change while streams go to this destination.")
		}
		if x.Active && !in.Active && s.routes.Count(tx, func(r Route) bool { return r.DestinationID == id }) > 0 {
			return fault.Invalid("active", "Streams still go to %s. Pause it, or remove its streams first.", x.Code)
		}
		if in.Secret == "" && in.Header != "" {
			if in.URL != x.URL || in.Header != x.Header {
				// Never send a stored password to another server.
				if x.Secret != "" {
					return fault.Invalid("secret", "Enter the header value again, because the address or header changed.")
				}
			}
			in.Secret = x.Secret
		}
		x.Code, x.Name, x.Kind, x.URL, x.Header, x.Secret, x.Gzip = in.Code, in.Name, in.Kind, in.URL, in.Header, in.Secret, in.Gzip
		x.Batch, x.MaxRate, x.TimeoutSec, x.RefuseMax, x.Active = in.Batch, in.MaxRate, in.TimeoutSec, in.RefuseMax, in.Active
		if err := s.destinations.Update(tx, &x); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, "changed", "destination", id, x.Label()+", "+x.KindText()+" "+x.URL)
	})
	if err == nil {
		s.retry(id)
	}
	return id, err
}

// Pause stops the delivery to a destination, for example for maintenance.
// Records keep waiting. Resume starts it again.
func (s *Service) Pause(actor string, id int64, pause bool, reason string) error {
	now := time.Now().UTC()
	err := s.db.Update(func(tx *store.Tx) error {
		d, err := s.destinations.Get(tx, id)
		if err != nil {
			return err
		}
		if d.Paused == pause {
			return fault.Invalid("", "%s is already in that state.", d.Code)
		}
		if err := s.endOutage(tx, id, now); err != nil {
			return err
		}
		action := "resumed"
		d.Paused, d.Reason, d.PausedAt = pause, "", time.Time{}
		if pause {
			action, d.Reason, d.PausedAt = "paused", reason, now
			if err := s.outages.Insert(tx, &Outage{DestinationID: id, From: now, Planned: true, Problem: reason, By: actor}); err != nil {
				return err
			}
		}
		if err := s.destinations.Update(tx, &d); err != nil {
			return err
		}
		return s.audit.Add(tx, actor, action, "destination", id, reason)
	})
	if err == nil {
		s.retry(id)
	}
	return err
}
