// Package handlers connects the web pages and the API to the domain.
package handlers

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/domain"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/auth"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/web"
)

type server struct{ svc *domain.Service }

// Register adds every route of the application.
func Register(app *web.App, svc *domain.Service) {
	s := &server{svc: svc}

	app.Page("GET /dashboard", auth.Viewer, s.dashboard)

	app.Page("GET /streams", auth.Viewer, s.streamList)
	app.Page("GET /streams/new", auth.Supervisor, s.streamNew)
	app.Page("POST /streams/new", auth.Supervisor, s.streamSave)
	app.Page("GET /streams/{id}", auth.Viewer, s.streamView)
	app.Page("GET /streams/{id}/edit", auth.Supervisor, s.streamEdit)
	app.Page("POST /streams/{id}/edit", auth.Supervisor, s.streamSave)
	app.Page("POST /streams/{id}/renumber", auth.Operator, s.streamRenumber)
	app.Page("GET /streams/{id}/records", auth.Viewer, s.streamRecords)
	app.Page("POST /gaps/{id}/explain", auth.Operator, s.gapExplain)

	app.Page("GET /destinations", auth.Viewer, s.destinationList)
	app.Page("GET /destinations/new", auth.Supervisor, s.destinationNew)
	app.Page("POST /destinations/new", auth.Supervisor, s.destinationSave)
	app.Page("GET /destinations/{id}", auth.Viewer, s.destinationView)
	app.Page("GET /destinations/{id}/edit", auth.Supervisor, s.destinationEdit)
	app.Page("POST /destinations/{id}/edit", auth.Supervisor, s.destinationSave)
	app.Page("POST /destinations/{id}/pause", auth.Operator, s.destinationPause)
	app.Page("POST /destinations/{id}/resume", auth.Operator, s.destinationResume)
	app.Page("POST /destinations/{id}/try", auth.Operator, s.destinationTry)
	app.Page("POST /destinations/{id}/streams", auth.Supervisor, s.routeAdd)

	app.Page("GET /routes/{id}", auth.Viewer, s.routeView)
	app.Page("GET /routes/{id}/waiting.ndjson", auth.Operator, s.routeExport)
	app.Page("POST /routes/{id}/replay", auth.Supervisor, s.routeReplay)
	app.Page("POST /routes/{id}/skip", auth.Supervisor, s.routeSkip)
	app.Page("POST /routes/{id}/delete", auth.Supervisor, s.routeRemove)

	app.Page("GET /rejects", auth.Viewer, s.rejectList)
	app.Page("GET /rejects/{id}", auth.Viewer, s.rejectView)
	app.Page("POST /rejects/{id}/decide", auth.Supervisor, s.rejectDecide)

	app.Page("GET /losses", auth.Viewer, s.lossList)
	app.Page("GET /losses/export.csv", auth.Viewer, s.lossExport)
	app.Page("GET /outages", auth.Viewer, s.outageList)
	app.Page("GET /outages/export.csv", auth.Viewer, s.outageExport)
	app.Page("GET /planner", auth.Viewer, s.planner)
	app.Page("GET /import", auth.Operator, s.importForm)
	app.Page("POST /import", auth.Operator, s.importFile)
	app.Page("GET /reports", auth.Viewer, s.reports)
	app.Page("GET /reports/export.csv", auth.Viewer, s.reportExport)
	app.Page("GET /settings", auth.Supervisor, s.settingsForm)
	app.Page("POST /settings", auth.Supervisor, s.settingsSave)

	app.API("POST /api/v1/ingest", auth.Operator, s.apiIngest)
	app.API("POST /api/v1/receive", auth.Operator, s.apiReceive)
	app.API("GET /api/v1/position", auth.Viewer, s.apiPosition)
	app.API("GET /api/v1/records", auth.Operator, s.apiRecords)
	app.API("POST /api/v1/ack", auth.Operator, s.apiAck)
	app.API("GET /api/v1/status", auth.Viewer, s.apiStatus)
}

// recordForm is the data of an add or edit page.
type recordForm struct {
	F      *web.Form
	Title  string
	Action string
	Back   string
}

func formFault(f *web.Form) error {
	if f.OK() {
		return nil
	}
	msgs := make([]string, 0, len(f.Errors))
	for _, m := range f.Errors {
		msgs = append(msgs, m)
	}
	sort.Strings(msgs)
	return fault.Invalid("", "%s", strings.Join(msgs, " "))
}

// optionalID reads the {id} of a page that is used for adding, too.
func optionalID(c *web.Ctx) (int64, error) {
	if c.R.PathValue("id") == "" {
		return 0, nil
	}
	return c.PathID()
}

func queryInt(c *web.Ctx, name string) int64 {
	n, _ := strconv.ParseInt(c.Query(name), 10, 64) // anything else means 0
	return n
}

func path(format string, id int64) string { return fmt.Sprintf(format, id) }

func whole(n int64) string { return strconv.FormatInt(n, 10) }

func stamp(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

func filled(c *web.Ctx, names ...string) *web.Form {
	v := map[string]string{}
	for _, n := range names {
		v[n] = c.Query(n)
	}
	return web.NewForm(v)
}

type hourBar struct {
	Hour                time.Time
	Received, Delivered int64
	In, Out             int64 // height in percent
}

type dashboardPage struct {
	domain.Overview
	Hours []hourBar
	Top   int64
}

func (s *server) dashboard(c *web.Ctx) error {
	o, err := s.svc.Overview()
	if err != nil {
		return err
	}
	d := dashboardPage{Overview: o}
	points, err := s.svc.Traffic(24)
	if err != nil {
		return err
	}
	for _, p := range points {
		d.Top = max(d.Top, p.Received, p.Delivered)
	}
	for _, p := range points {
		b := hourBar{Hour: p.Hour, Received: p.Received, Delivered: p.Delivered}
		if d.Top > 0 {
			b.In, b.Out = p.Received*100/d.Top, p.Delivered*100/d.Top
		}
		d.Hours = append(d.Hours, b)
	}
	return c.Render("dashboard", "Dashboard", d)
}

type lossPage struct {
	Losses []domain.LossRow
	Gaps   []domain.GapRow
	Pager  web.Pager
}

func (s *server) lossList(c *web.Ctx) error {
	lost, gaps, err := s.svc.Losses()
	if err != nil {
		return err
	}
	d := lossPage{Gaps: gaps[:min(len(gaps), 100)]}
	d.Losses, d.Pager = web.Paginate(c, lost, 50)
	return c.Render("losses", "Missing records", d)
}

func (s *server) lossExport(c *web.Ctx) error {
	lost, gaps, err := s.svc.Losses()
	if err != nil {
		return err
	}
	var rows [][]string
	for _, l := range lost {
		rows = append(rows, []string{"lost in the buffer", l.Stream, l.Destination, "", whole(l.From), whole(l.To), whole(l.Count), whole(l.Recovered), stamp(l.FirstAt), stamp(l.LastAt), l.CauseText(), l.By, l.Reason})
	}
	for _, g := range gaps {
		rows = append(rows, []string{"not sent by the source", g.Stream, "", g.Run, whole(g.From), whole(g.To), whole(g.Count()), "0", stamp(g.Before), stamp(g.After), "Gap in the numbers", g.By, g.Known})
	}
	return c.CSV("missing-records.csv", []string{"kind", "stream", "destination", "numbering", "from", "to", "count", "recovered", "first_at", "last_at", "cause", "by", "reason"}, rows)
}

type outagePage struct {
	Rows  []domain.OutageRow
	Pager web.Pager
}

func (s *server) outageList(c *web.Ctx) error {
	rows, err := s.svc.Outages()
	if err != nil {
		return err
	}
	var d outagePage
	d.Rows, d.Pager = web.Paginate(c, rows, 50)
	return c.Render("outages", "Outages", d)
}

func (s *server) outageExport(c *web.Ctx) error {
	list, err := s.svc.Outages()
	if err != nil {
		return err
	}
	var rows [][]string
	for _, o := range list {
		kind := "outage"
		if o.Planned {
			kind = "planned"
		}
		rows = append(rows, []string{o.Code, kind, stamp(o.From), stamp(o.To), whole(int64(o.Length().Seconds())), whole(o.Backlog), stamp(o.CaughtUp), o.By, o.Problem})
	}
	return c.CSV("outages.csv", []string{"destination", "kind", "from", "to", "seconds", "backlog", "caught_up", "by", "problem"}, rows)
}

type plannerPage struct {
	F *web.Form
	domain.Plan
}

func (s *server) planner(c *web.Ctx) error {
	f := filled(c, "hours")
	if f.Get("hours") == "" {
		f.Values.Set("hours", "72")
	}
	hours := f.Float("hours", "Hours", 0.1, 8760, true)
	if !f.OK() {
		return c.RenderInvalid("planner", "Outage planner", plannerPage{F: f})
	}
	p, err := s.svc.Planner(hours)
	if err != nil {
		return err
	}
	return c.Render("planner", "Outage planner", plannerPage{f, p})
}

type reportPage struct {
	F      *web.Form
	Days   []domain.StreamDay
	Up     []domain.Uptime
	Pager  web.Pager
	Export string
}

// period reads from and to, both included; the default is the last 7 days.
func period(c *web.Ctx) (f *web.Form, from, to time.Time) {
	f = filled(c, "from", "to")
	from, to = f.Date("from", "From", false), f.Date("to", "To", false)
	if to.IsZero() {
		y, m, d := time.Now().Date()
		to = time.Date(y, m, d, 0, 0, 0, 0, time.Local)
	}
	if from.IsZero() {
		from = to.AddDate(0, 0, -6)
	}
	if to.Before(from) {
		f.Fail("to", "The end date is before the start date.")
	}
	f.Values.Set("from", web.FormatDate(from))
	f.Values.Set("to", web.FormatDate(to))
	return f, from, to.AddDate(0, 0, 1)
}

func (s *server) reports(c *web.Ctx) error {
	f, from, to := period(c)
	d := reportPage{F: f, Export: "/reports/export.csv?" + c.R.URL.RawQuery}
	days, up, err := s.svc.Report(from, to)
	if err != nil {
		return err
	}
	d.Up = up
	d.Days, d.Pager = web.Paginate(c, days, 50)
	return c.Render("reports", "Reports", d)
}

func (s *server) reportExport(c *web.Ctx) error {
	_, from, to := period(c)
	days, _, err := s.svc.Report(from, to)
	if err != nil {
		return err
	}
	rows := make([][]string, 0, len(days))
	for _, r := range days {
		rows = append(rows, []string{web.FormatDate(r.Day), r.Stream.Code, whole(r.Records), whole(int64(r.Bytes)), whole(r.Missing), whole(r.Lost)})
	}
	return c.CSV("stream-days.csv", []string{"day", "stream", "records", "bytes", "missing_from_source", "lost_in_buffer"}, rows)
}

type settingsPage struct {
	F     *web.Form
	Lines string
}

func (s *server) settingsForm(c *web.Ctx) error {
	x, err := s.svc.Config()
	if err != nil {
		return err
	}
	f := web.NewForm(map[string]string{
		"name": x.Name, "quota_mb": whole(x.QuotaMB), "warn_hours": whole(x.WarnHours), "clock_sec": whole(x.ClockSec),
		"stat_days": whole(x.StatDays), "auto_create": web.Checked(x.AutoCreate), "port": whole(x.Port),
	})
	return c.Render("settings", "Settings", settingsPage{f, s.svc.LineStatus()})
}

func (s *server) settingsSave(c *web.Ctx) error {
	f := c.Form()
	in := domain.Config{
		Name: f.Text("name", "Name", 40, true), QuotaMB: f.Int("quota_mb", "Space for records", 16, 4<<20, true),
		WarnHours: f.Int("warn_hours", "Warning time", 0, 8760, true), ClockSec: f.Int("clock_sec", "Clock tolerance", 1, 86400, true),
		StatDays: f.Int("stat_days", "Days of statistics", 7, 1100, true), AutoCreate: f.Bool("auto_create"), Port: f.Int("port", "Line port", 0, 65535, false),
	}
	if f.OK() {
		err := s.svc.SaveConfig(c.Actor(), in)
		if err == nil {
			return c.Redirect("/settings", "ok", "Settings saved.")
		}
		if !f.Absorb(err) {
			return err
		}
	}
	return c.RenderInvalid("settings", "Settings", settingsPage{f, s.svc.LineStatus()})
}
