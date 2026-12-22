package web

import (
	"embed"
	"fmt"
	"html"
	"html/template"
	"io/fs"
	"math"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/auth"
)

//go:embed templates/*.html
var kitTemplates embed.FS

//go:embed static/*
var kitStatic embed.FS

// View is the data every template receives. Page data is in D.
type View struct {
	App       string
	Tagline   string
	Accent    template.CSS
	Title     string
	Path      string
	Nav       []NavItem
	User      auth.User
	SignedIn  bool
	CSRF      string
	FlashKind string
	FlashText string
	D         any
}

// Point is one bar in a bar chart.
type Point struct {
	Label string
	Value float64
	Text  string // shown instead of the number when set
}

// Pager describes the current page of a list.
type Pager struct {
	Page, Pages, Total int
	path               string
	query              url.Values
}

// Paginate cuts items to the page requested in ?page=.
func Paginate[T any](c *Ctx, items []T, perPage int) ([]T, Pager) {
	p := Pager{Total: len(items), Pages: (len(items) + perPage - 1) / perPage, path: c.R.URL.Path, query: c.R.URL.Query()}
	if p.Pages < 1 {
		p.Pages = 1
	}
	p.Page, _ = strconv.Atoi(c.R.URL.Query().Get("page"))
	p.Page = min(max(p.Page, 1), p.Pages)
	start := (p.Page - 1) * perPage
	end := min(start+perPage, len(items))
	return items[start:end], p
}

func (p Pager) link(page int) string {
	q := url.Values{}
	for k, v := range p.query {
		q[k] = v
	}
	q.Set("page", strconv.Itoa(page))
	return p.path + "?" + q.Encode()
}

func (a *App) funcs() template.FuncMap {
	esc := html.EscapeString
	return template.FuncMap{
		"csrf": func(v View) template.HTML {
			return template.HTML(`<input type="hidden" name="csrf" value="` + esc(v.CSRF) + `">`)
		},
		"can":      func(v View, role string) bool { return v.SignedIn && v.User.Can(role) },
		"rolename": func(key string) string { return a.Auth.RoleName(key) },
		"active": func(v View, item string) bool {
			return v.Path == item || strings.HasPrefix(v.Path, item+"/")
		},
		"date":     func(t time.Time) string { return show(t, "2 Jan 2006") },
		"datetime": func(t time.Time) string { return show(t, "2 Jan 2006 15:04") },
		"clock":    func(t time.Time) string { return show(t, "15:04:05") },
		"ago": func(t time.Time) string {
			if t.IsZero() {
				return "never"
			}
			return Duration(time.Since(t)) + " ago"
		},
		"dur":  Duration,
		"num":  func(v float64) string { return FormatFloat(math.Round(v*100) / 100) },
		"pct":  func(v float64) string { return FormatFloat(math.Round(v*10)/10) + "%" },
		"join": strings.Join,
		"input": func(f *Form, name, label, kind string, attrs ...string) template.HTML {
			return field(f, name, label, fmt.Sprintf(`<input id="f-%s" name="%s" type="%s" value="%s"%s>`,
				esc(name), esc(name), esc(kind), esc(inputValue(f, name, kind)), attributes(attrs)))
		},
		"textarea": func(f *Form, name, label string, attrs ...string) template.HTML {
			return field(f, name, label, fmt.Sprintf(`<textarea id="f-%s" name="%s" rows="4"%s>%s</textarea>`,
				esc(name), esc(name), attributes(attrs), "\n"+esc(f.Values.Get(name))))
		},
		"choose": func(f *Form, name, label string, options []Option, attrs ...string) template.HTML {
			var b strings.Builder
			empty := "–"
			for _, a := range attrs {
				if a == "required" {
					empty = "Choose…"
				}
			}
			fmt.Fprintf(&b, `<select id="f-%s" name="%s"%s><option value="">%s</option>`, esc(name), esc(name), attributes(attrs), empty)
			for _, o := range options {
				selected := ""
				if o.Value == f.Values.Get(name) {
					selected = " selected"
				}
				fmt.Fprintf(&b, `<option value="%s"%s>%s</option>`, esc(o.Value), selected, esc(o.Label))
			}
			b.WriteString(`</select>`)
			return field(f, name, label, b.String())
		},
		"checkbox": func(f *Form, name, label string) template.HTML {
			checked := ""
			if f.Bool(name) {
				checked = " checked"
			}
			return template.HTML(fmt.Sprintf(`<label class="check"><input type="checkbox" name="%s" value="on"%s> %s</label>`,
				esc(name), checked, esc(label)))
		},
		"formerror": func(f *Form) template.HTML {
			if f.OK() {
				return ""
			}
			// List every message, so an error on a field that the page does not
			// show is still visible.
			msgs := make([]string, 0, len(f.Errors))
			for _, m := range f.Errors {
				msgs = append(msgs, m)
			}
			sort.Strings(msgs)
			return template.HTML(`<p class="flash error" role="alert">` + esc(strings.Join(msgs, " ")) + `</p>`)
		},
		"badge": func(kind, text string) template.HTML {
			return template.HTML(`<span class="badge ` + esc(kind) + `">` + esc(text) + `</span>`)
		},
		"bars": barChart,
		"pager": func(p Pager) template.HTML {
			if p.Pages <= 1 {
				return ""
			}
			var b strings.Builder
			b.WriteString(`<nav class="pager" aria-label="Pages">`)
			if p.Page > 1 {
				b.WriteString(`<a class="button ghost" href="` + esc(p.link(p.Page-1)) + `">Previous</a>`)
			}
			fmt.Fprintf(&b, `<span>Page %d of %d (%d records)</span>`, p.Page, p.Pages, p.Total)
			if p.Page < p.Pages {
				b.WriteString(`<a class="button ghost" href="` + esc(p.link(p.Page+1)) + `">Next</a>`)
			}
			b.WriteString(`</nav>`)
			return template.HTML(b.String())
		},
	}
}

func show(t time.Time, layout string) string {
	if t.IsZero() {
		return "–"
	}
	return t.Local().Format(layout)
}

// Duration prints a duration such as "2h 5m".
func Duration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm %ds", int(d.Minutes()), int(d.Seconds())%60)
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh %dm", int(d.Hours()), int(d.Minutes())%60)
	}
	return fmt.Sprintf("%dd %dh", int(d.Hours())/24, int(d.Hours())%24)
}

// inputValue never echoes a password back into the page.
func inputValue(f *Form, name, kind string) string {
	if kind == "password" {
		return ""
	}
	return f.Values.Get(name)
}

// attributes turns "required" or "min=0" into HTML attributes.
func attributes(attrs []string) string {
	var b strings.Builder
	for _, a := range attrs {
		k, v, has := strings.Cut(a, "=")
		b.WriteString(" " + html.EscapeString(k))
		if has {
			b.WriteString(`="` + html.EscapeString(v) + `"`)
		}
	}
	return b.String()
}

func field(f *Form, name, label, control string) template.HTML {
	n := html.EscapeString(name)
	out := `<div class="field"><label for="f-` + n + `">` + html.EscapeString(label) + `</label>` + control
	if msg := f.Errors[name]; msg != "" {
		out += `<span class="field-error">` + html.EscapeString(msg) + `</span>`
	}
	return template.HTML(out + `</div>`)
}

func barChart(points []Point) template.HTML {
	if len(points) == 0 {
		return `<p class="empty">No data yet.</p>`
	}
	top := 0.0
	for _, p := range points {
		top = max(top, p.Value)
	}
	var b strings.Builder
	b.WriteString(`<div class="bars">`)
	for _, p := range points {
		width := 0.0
		if top > 0 && p.Value > 0 {
			width = p.Value / top * 100
		}
		text := p.Text
		if text == "" {
			text = FormatFloat(math.Round(p.Value*100) / 100)
		}
		fmt.Fprintf(&b, `<div class="bar"><span class="bar-label">%s</span><span class="bar-track"><span class="bar-fill" style="width:%.1f%%"></span></span><span class="bar-value">%s</span></div>`,
			html.EscapeString(p.Label), width, html.EscapeString(text))
	}
	b.WriteString(`</div>`)
	return template.HTML(b.String())
}

// loadTemplates builds one template set per page: layout + partials + page.
func (a *App) loadTemplates(app fs.FS) error {
	base, err := template.New("base").Funcs(a.funcs()).ParseFS(kitTemplates, "templates/_*.html")
	if err != nil {
		return fmt.Errorf("parse layout: %w", err)
	}
	partials, err := fs.Glob(app, "templates/_*.html")
	if err != nil {
		return err
	}
	if len(partials) > 0 {
		if base, err = base.ParseFS(app, partials...); err != nil {
			return fmt.Errorf("parse partials: %w", err)
		}
	}
	a.pages = make(map[string]*template.Template)
	for _, src := range []fs.FS{kitTemplates, app} {
		files, err := fs.Glob(src, "templates/*.html")
		if err != nil {
			return err
		}
		for _, file := range files {
			name := strings.TrimSuffix(path.Base(file), ".html")
			if strings.HasPrefix(name, "_") {
				continue
			}
			if _, dup := a.pages[name]; dup && name != "home" {
				return fmt.Errorf("%s would replace a built-in page; rename it", file)
			}
			t, err := base.Clone()
			if err != nil {
				return err
			}
			if t, err = t.ParseFS(src, file); err != nil {
				return fmt.Errorf("parse %s: %w", file, err)
			}
			if t.Lookup("content") == nil {
				return fmt.Errorf("%s does not define \"content\"", file)
			}
			a.pages[name] = t
		}
	}
	return nil
}
