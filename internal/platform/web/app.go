// Package web is the HTTP layer: routing, sessions, rendering and the server.
package web

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/audit"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/auth"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
)

const (
	maxBody     = 10 << 20
	csrfMissing = "Your form expired. Go back, reload the page and try again."
)

// NavItem is a link in the side menu, shown to users with at least Role.
type NavItem struct {
	Label string
	Path  string
	Role  string
}

// Config describes an application.
type Config struct {
	Name      string
	Tagline   string
	Accent    string            // CSS colour such as "#0f766e"
	Port      int               // default port; ADDR overrides it
	RoleNames map[string]string // optional display names by role key
	Nav       []NavItem
	Templates fs.FS // contains templates/*.html
	Static    fs.FS // contains static/*; served under /assets/
}

// App is a running application.
type App struct {
	DB    *store.DB
	Audit *audit.Log
	Auth  *auth.Service
	Log   *slog.Logger

	cfg     Config
	mux     *http.ServeMux
	pages   map[string]*template.Template
	starts  []func(ctx context.Context) error
	secure  bool
	tlsCert string
	tlsKey  string
}

// Handler serves one request. Returned errors become error responses.
type Handler func(c *Ctx) error

// New opens storage and builds the application. Register tables and routes,
// then call Run.
func New(cfg Config) (*App, error) {
	db, err := store.Open(env("DATA_DIR", "data"))
	if err != nil {
		return nil, err
	}
	a := &App{
		DB:      db,
		Log:     slog.New(slog.NewTextHandler(os.Stdout, nil)),
		cfg:     cfg,
		mux:     http.NewServeMux(),
		tlsCert: os.Getenv("TLS_CERT"),
		tlsKey:  os.Getenv("TLS_KEY"),
	}
	if (a.tlsCert == "") != (a.tlsKey == "") {
		return nil, errors.New("set both TLS_CERT and TLS_KEY, or neither")
	}
	a.secure = a.tlsCert != "" || os.Getenv("COOKIE_SECURE") == "true"
	a.Audit = audit.New(db)
	a.Auth = auth.New(db, a.Audit, cfg.RoleNames)
	if err := a.loadTemplates(cfg.Templates); err != nil {
		return nil, err
	}
	if err := a.staticRoutes(); err != nil {
		return nil, err
	}
	a.systemRoutes()
	return a, nil
}

// cookieName is different for each application, because browsers share
// cookies between ports of the same host.
func (a *App) cookieName() string { return "session_" + strconv.Itoa(a.cfg.Port) }

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func (a *App) staticRoutes() error {
	kit, err := fs.Sub(kitStatic, "static")
	if err != nil {
		return err
	}
	own, err := fs.Sub(a.cfg.Static, "static")
	if err != nil {
		return err
	}
	a.mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServerFS(kit)))
	a.mux.Handle("GET /assets/", http.StripPrefix("/assets/", http.FileServerFS(own)))
	return nil
}

// OnStart registers work to run after the data is loaded and before requests
// are served. Long-running work must start its own goroutine and stop when
// ctx is cancelled.
func (a *App) OnStart(fn func(ctx context.Context) error) { a.starts = append(a.starts, fn) }

// Public registers a page that needs no sign-in, e.g. "GET /status".
func (a *App) Public(pattern string, h Handler) {
	a.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		c := a.context(w, r)
		if !c.readBody() {
			return
		}
		if isWrite(r) && c.session != nil && !c.validCSRF() {
			c.fail(http.StatusForbidden, csrfMissing)
			return
		}
		c.handle(h)
	})
}

// Page registers a browser page for users holding at least role.
func (a *App) Page(pattern, role string, h Handler) {
	a.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		c := a.context(w, r)
		if c.session == nil {
			target := "/login"
			if r.Method == http.MethodGet && r.URL.Path != "/dashboard" {
				target += "?next=" + url.QueryEscape(r.URL.RequestURI())
			}
			http.Redirect(w, r, target, http.StatusSeeOther)
			return
		}
		if !c.User.Can(role) {
			c.fail(http.StatusForbidden, "You do not have permission to do this.")
			return
		}
		if !c.readBody() {
			return
		}
		if isWrite(r) && !c.validCSRF() {
			c.fail(http.StatusForbidden, csrfMissing)
			return
		}
		c.handle(h)
	})
}

// API registers a JSON endpoint authenticated with "Authorization: Bearer".
func (a *App) API(pattern, role string, h Handler) {
	a.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		c := &Ctx{W: w, R: r, App: a, api: true}
		secret, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if ok {
			c.User, ok = a.Auth.AuthenticateToken(strings.TrimSpace(secret))
		}
		if !ok {
			w.Header().Set("WWW-Authenticate", "Bearer")
			c.fail(http.StatusUnauthorized, "A valid API token is required.")
			return
		}
		if !c.User.Can(role) {
			c.fail(http.StatusForbidden, "This token does not have permission.")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		c.handle(h)
	})
}

func isWrite(r *http.Request) bool {
	return r.Method != http.MethodGet && r.Method != http.MethodHead
}

// Ctx carries one request.
type Ctx struct {
	W    http.ResponseWriter
	R    *http.Request
	App  *App
	User auth.User

	session *auth.Session
	token   string
	api     bool
}

func (a *App) context(w http.ResponseWriter, r *http.Request) *Ctx {
	c := &Ctx{W: w, R: r, App: a}
	if ck, err := r.Cookie(a.cookieName()); err == nil {
		if s, u, ok := a.Auth.Authenticate(ck.Value); ok {
			c.session, c.User, c.token = s, u, ck.Value
		}
	}
	return c
}

func (c *Ctx) readBody() bool {
	if !isWrite(c.R) {
		return true
	}
	c.R.Body = http.MaxBytesReader(c.W, c.R.Body, maxBody)
	var err error
	if strings.HasPrefix(c.R.Header.Get("Content-Type"), "multipart/form-data") {
		err = c.R.ParseMultipartForm(maxBody)
	} else {
		err = c.R.ParseForm()
	}
	if err != nil {
		c.fail(http.StatusBadRequest, "The form could not be read or is too large.")
		return false
	}
	return true
}

func (c *Ctx) validCSRF() bool {
	got := c.R.PostForm.Get("csrf")
	return got != "" && got == c.session.CSRF
}

func (c *Ctx) handle(h Handler) {
	err := h(c)
	if err == nil {
		return
	}
	if f, ok := fault.As(err); ok {
		if f.Kind == fault.KindDenied {
			c.fail(http.StatusForbidden, f.Message)
			return
		}
		if back := c.referer(); !c.api && c.session != nil && isWrite(c.R) && back != "" {
			_ = c.Redirect(back, "error", f.Message)
			return
		}
		c.fail(http.StatusUnprocessableEntity, f.Message)
		return
	}
	switch {
	case errors.Is(err, store.ErrNotFound):
		c.fail(http.StatusNotFound, "That record does not exist.")
	case errors.Is(err, store.ErrConflict):
		c.fail(http.StatusConflict, "Someone else changed this record. Go back, reload and try again.")
	default:
		c.App.Log.Error("request failed", "method", c.R.Method, "path", c.R.URL.Path, "error", err)
		c.fail(http.StatusInternalServerError, "Something went wrong. The error has been logged.")
	}
}

// referer returns the local page the request came from, or "".
func (c *Ctx) referer() string {
	u, err := url.Parse(c.R.Referer())
	if err != nil || u.Host != c.R.Host {
		return ""
	}
	return safePath(u.RequestURI())
}

// safePath accepts only paths on this site.
func safePath(p string) string {
	if !strings.HasPrefix(p, "/") || strings.HasPrefix(p, "//") || strings.ContainsAny(p, "\\\r\n") {
		return ""
	}
	return p
}

func (c *Ctx) fail(status int, message string) {
	if c.api {
		_ = c.JSON(status, map[string]string{"error": message})
		return
	}
	if err := c.render(status, "error", http.StatusText(status), message); err != nil {
		c.App.Log.Error("render error page", "error", err)
		http.Error(c.W, message, status)
	}
}

// Render writes a page from templates/NAME.html. Page data is .D.
func (c *Ctx) Render(name, title string, data any) error {
	return c.render(http.StatusOK, name, title, data)
}

// RenderInvalid is Render for a form that failed validation.
func (c *Ctx) RenderInvalid(name, title string, data any) error {
	return c.render(http.StatusUnprocessableEntity, name, title, data)
}

func (c *Ctx) render(status int, name, title string, data any) error {
	t, ok := c.App.pages[name]
	if !ok {
		return fmt.Errorf("unknown page %q", name)
	}
	v := View{
		App: c.App.cfg.Name, Tagline: c.App.cfg.Tagline, Accent: template.CSS(c.App.cfg.Accent),
		Title: title, Path: c.R.URL.Path, D: data,
	}
	if c.session != nil {
		v.SignedIn, v.User, v.CSRF = true, c.User, c.session.CSRF
		// A background refresh must not use up a message meant for the user.
		if c.R.Header.Get("X-Refresh") == "" {
			v.FlashKind, v.FlashText = c.session.TakeFlash()
		}
		for _, n := range c.App.cfg.Nav {
			if c.User.Can(n.Role) {
				v.Nav = append(v.Nav, n)
			}
		}
	}
	var buf bytes.Buffer
	if err := t.ExecuteTemplate(&buf, "layout", v); err != nil {
		return fmt.Errorf("render %s: %w", name, err)
	}
	c.W.Header().Set("Content-Type", "text/html; charset=utf-8")
	c.W.Header().Set("Cache-Control", "no-store")
	c.W.WriteHeader(status)
	_, _ = buf.WriteTo(c.W)
	return nil
}

// Redirect sends the browser to a local path with a message. kind is "ok" or
// "error"; an empty text shows no message.
func (c *Ctx) Redirect(path, kind, text string) error {
	if c.session != nil && text != "" {
		c.session.SetFlash(kind, text)
	}
	http.Redirect(c.W, c.R, path, http.StatusSeeOther)
	return nil
}

// JSON writes a JSON response.
func (c *Ctx) JSON(status int, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	c.W.Header().Set("Content-Type", "application/json")
	c.W.Header().Set("Cache-Control", "no-store")
	c.W.WriteHeader(status)
	_, _ = c.W.Write(append(raw, '\n'))
	return nil
}

// ReadJSON decodes the request body strictly.
func (c *Ctx) ReadJSON(dst any) error {
	d := json.NewDecoder(c.R.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return fault.Invalid("", "Invalid JSON: %v", err)
	}
	return nil
}

// CSV sends a spreadsheet download. Cells that spreadsheets would treat as
// formulas are neutralised.
func (c *Ctx) CSV(filename string, header []string, rows [][]string) error {
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	if err := w.Write(header); err != nil {
		return err
	}
	for _, row := range rows {
		safe := make([]string, len(row))
		for i, cell := range row {
			if cell != "" && strings.ContainsRune("=+-@\t\r", rune(cell[0])) {
				if _, err := strconv.ParseFloat(cell, 64); err != nil {
					cell = "'" + cell
				}
			}
			safe[i] = cell
		}
		if err := w.Write(safe); err != nil {
			return err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return err
	}
	c.W.Header().Set("Content-Type", "text/csv; charset=utf-8")
	c.W.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", filename))
	_, _ = buf.WriteTo(c.W)
	return nil
}

// Form returns the submitted form.
func (c *Ctx) Form() *Form { return &Form{Values: c.R.PostForm, Errors: map[string]string{}} }

// Upload reads an uploaded text file, e.g. a CSV import.
func (c *Ctx) Upload(name string) ([]byte, error) {
	f, _, err := c.R.FormFile(name)
	if err != nil {
		return nil, fault.Invalid(name, "Choose a file to upload.")
	}
	defer f.Close()
	return io.ReadAll(f)
}

// PathID reads the {id} path value.
func (c *Ctx) PathID() (int64, error) {
	id, err := strconv.ParseInt(c.R.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		return 0, store.ErrNotFound
	}
	return id, nil
}

// Query returns a trimmed query parameter.
func (c *Ctx) Query(name string) string { return strings.TrimSpace(c.R.URL.Query().Get(name)) }

// Actor is the name recorded in the audit trail.
func (c *Ctx) Actor() string { return c.User.Username }

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (a *App) root() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		h := sw.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "same-origin")
		h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'")
		if a.tlsCert != "" {
			h.Set("Strict-Transport-Security", "max-age=31536000")
		}
		defer func() {
			if p := recover(); p != nil {
				a.Log.Error("panic", "path", r.URL.Path, "value", p, "stack", string(debug.Stack()))
				if sw.status == 0 {
					http.Error(sw, "Something went wrong.", http.StatusInternalServerError)
				}
			}
			a.Log.Info("request", "method", r.Method, "path", r.URL.Path, "status", sw.status, "took", time.Since(start))
		}()
		if isWrite(r) && crossSite(r) {
			http.Error(sw, "Cross-site request refused.", http.StatusForbidden)
			return
		}
		a.mux.ServeHTTP(sw, r)
	})
}

// crossSite detects browser requests started by another website.
func crossSite(r *http.Request) bool {
	switch r.Header.Get("Sec-Fetch-Site") {
	case "same-origin", "none":
		return false
	case "":
		origin := r.Header.Get("Origin")
		if origin == "" {
			return false // not a browser
		}
		u, err := url.Parse(origin)
		return err != nil || u.Host != r.Host
	}
	return true
}

// Run loads the data and serves until interrupted.
func (a *App) Run() error {
	addr := env("ADDR", "127.0.0.1:"+strconv.Itoa(a.cfg.Port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	defer ln.Close()
	if err := a.DB.Load(); err != nil {
		return fmt.Errorf("load data: %w", err)
	}
	defer func() {
		if err := a.DB.Close(); err != nil {
			a.Log.Error("close database", "error", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	for _, fn := range a.starts {
		if err := fn(ctx); err != nil {
			return fmt.Errorf("start: %w", err)
		}
	}

	srv := &http.Server{
		Handler:           a.root(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	scheme := "http"
	if a.tlsCert != "" {
		scheme = "https"
	}
	a.Log.Info(a.cfg.Name+" is running", "url", scheme+"://"+ln.Addr().String())
	if a.Auth.NeedsSetup() {
		fmt.Printf("\nFirst run: open %s://%s/setup and enter setup code %s\n\n", scheme, ln.Addr(), a.Auth.SetupCode())
	}

	failed := make(chan error, 1)
	go func() {
		if a.tlsCert != "" {
			failed <- srv.ServeTLS(ln, a.tlsCert, a.tlsKey)
			return
		}
		failed <- srv.Serve(ln)
	}()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	a.Log.Info("shutting down")
	shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}
