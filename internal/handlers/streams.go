package handlers

import (
	"fmt"
	"io"
	"net/http"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/domain"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/web"
	"zenvosoft.com/edge-data-buffer-service/internal/spool"
)

type streamPage struct {
	F     *web.Form
	Rows  []domain.StreamRow
	Pager web.Pager
}

func (s *server) streamList(c *web.Ctx) error {
	rows, err := s.svc.Streams(c.Query("q"))
	if err != nil {
		return err
	}
	d := streamPage{F: filled(c, "q")}
	d.Rows, d.Pager = web.Paginate(c, rows, 50)
	return c.Render("streams", "Streams", d)
}

func (s *server) streamView(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	v, err := s.svc.StreamByID(id)
	if err != nil {
		return err
	}
	return c.Render("stream", v.Code, v)
}

type streamForm struct {
	recordForm
	Priorities []web.Option
	Full       []web.Option
}

var (
	priorities = []web.Option{{Value: "1", Label: "High: sent first, dropped last"}, {Value: "2", Label: "Normal"}, {Value: "3", Label: "Low: sent last, dropped first"}}
	fullRules  = []web.Option{{Value: domain.DropOldest, Label: "Delete its oldest records"}, {Value: domain.RefuseNew, Label: "Keep them; the source must hold new records"}}
)

func streamData(f *web.Form, id int64) streamForm {
	d := streamForm{recordForm{f, "Add stream", "/streams/new", "/streams"}, priorities, fullRules}
	if id != 0 {
		d.Title, d.Action, d.Back = "Edit stream", path("/streams/%d/edit", id), path("/streams/%d", id)
	}
	return d
}

func (s *server) streamNew(c *web.Ctx) error {
	d := streamData(web.NewForm(map[string]string{"priority": "2", "when_full": domain.DropOldest, "max_age_hours": "0", "keep_hours": "24", "silence_min": "0", "active": "on"}), 0)
	return c.Render("stream_form", d.Title, d)
}

func (s *server) streamEdit(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	x, err := s.svc.StreamByID(id)
	if err != nil {
		return err
	}
	d := streamData(web.NewForm(map[string]string{
		"code": x.Code, "name": x.Name, "area": x.Area, "priority": whole(x.Priority), "when_full": x.WhenFull,
		"max_age_hours": whole(x.MaxAgeHours), "keep_hours": whole(x.KeepHours), "silence_min": whole(x.SilenceMin), "active": web.Checked(x.Active),
	}), id)
	return c.Render("stream_form", d.Title, d)
}

func (s *server) streamSave(c *web.Ctx) error {
	id, err := optionalID(c)
	if err != nil {
		return err
	}
	f := c.Form()
	in := domain.Stream{
		Code: f.Text("code", "Code", 40, true), Name: f.Text("name", "Name", 100, false), Area: f.Text("area", "Area", 60, false),
		Priority: f.Int("priority", "Priority", 1, 3, true), WhenFull: f.Choice("when_full", "When the buffer is full", fullRules, true),
		MaxAgeHours: f.Int("max_age_hours", "Hours until records are given up", 0, 87600, false), KeepHours: f.Int("keep_hours", "Hours for a replay", 0, 8760, false),
		SilenceMin: f.Int("silence_min", "Minutes of silence", 0, 100000, false), Active: f.Bool("active"),
	}
	if f.OK() {
		saved, err := s.svc.SaveStream(c.Actor(), id, in)
		if err == nil {
			return c.Redirect(path("/streams/%d", saved), "ok", "Stream saved.")
		}
		if !f.Absorb(err) {
			return err
		}
	}
	d := streamData(f, id)
	return c.RenderInvalid("stream_form", d.Title, d)
}

func (s *server) streamRenumber(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	f := c.Form()
	reason := f.Text("reason", "Reason", 300, true)
	if err := formFault(f); err != nil {
		return err
	}
	if err := s.svc.Renumber(c.Actor(), id, reason); err != nil {
		return err
	}
	return c.Redirect(path("/streams/%d", id), "ok", "The next number starts a new count.")
}

func (s *server) gapExplain(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	f := c.Form()
	why := f.Text("why", "Explanation", 300, true)
	if err := formFault(f); err != nil {
		return err
	}
	stream, err := s.svc.ExplainGap(c.Actor(), id, why)
	if err != nil {
		return err
	}
	return c.Redirect(path("/streams/%d", stream), "ok", "Explanation saved.")
}

type recordRow struct {
	spool.Record
	Done bool
}

// Text shows the content of the record.
func (r recordRow) Text() string { return string(r.Data) }

type recordsPage struct {
	F      *web.Form
	Stream domain.Stream
	Rows   []recordRow
	Newer  int64 // first number of the next page, 0 = none
	Older  int64
}

func (s *server) streamRecords(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	const size = 50
	f := filled(c, "since", "n")
	since := f.DateTime("since", "Received since", false)
	from := queryInt(c, "n")
	st, floor, recs, err := s.svc.Records(id, from, since, size+1)
	if err != nil {
		return err
	}
	if from == 0 && since.IsZero() { // the newest records are the most interesting ones
		if st, floor, recs, err = s.svc.Records(id, st.Head-size, since, size+1); err != nil {
			return err
		}
	}
	d := recordsPage{F: f, Stream: st}
	if len(recs) > size {
		d.Newer, recs = recs[size].N, recs[:size]
	}
	for _, r := range recs {
		d.Rows = append(d.Rows, recordRow{r, r.N < floor})
	}
	if len(recs) > 0 && recs[0].N > st.First {
		d.Older = max(recs[0].N-size, 1)
	}
	return c.Render("records", "Records of "+st.Code, d)
}

type importPage struct {
	F       *web.Form
	Streams []web.Option
	Rows    []domain.Import
	Pager   web.Pager
}

func (s *server) importData(c *web.Ctx, f *web.Form) (importPage, error) {
	d := importPage{F: f}
	list, err := s.svc.Streams("")
	if err != nil {
		return d, err
	}
	for _, x := range list {
		if x.Active {
			d.Streams = append(d.Streams, web.Option{Value: x.Code, Label: x.Label()})
		}
	}
	rows, err := s.svc.Imports()
	d.Rows, d.Pager = web.Paginate(c, rows, 25)
	return d, err
}

func (s *server) importForm(c *web.Ctx) error {
	d, err := s.importData(c, web.NewForm(map[string]string{"stream": c.Query("stream")}))
	if err != nil {
		return err
	}
	return c.Render("import", "Load a file", d)
}

func (s *server) importFile(c *web.Ctx) error {
	f := c.Form()
	name, raw := "pasted text", []byte(f.Values.Get("text"))
	file, head, err := c.R.FormFile("file")
	if err == nil {
		defer file.Close()
		if head.Size > 0 {
			name = head.Filename
			if raw, err = io.ReadAll(file); err != nil {
				return err
			}
		}
	}
	d, err := s.importData(c, f)
	if err != nil {
		return err
	}
	stream := f.Choice("stream", "Stream", d.Streams, false)
	if len(raw) == 0 {
		f.Fail("file", "Choose a file or paste its content.")
	}
	if f.OK() {
		x, err := s.svc.ImportFile(c.Actor(), name, raw, stream, f.Bool("again"))
		if err == nil {
			return c.Redirect("/import", "ok", fmt.Sprintf("%d new records stored. %d were here already.", x.Records, x.Duplicates))
		}
		if !f.Absorb(err) {
			return err
		}
	}
	return c.RenderInvalid("import", "Load a file", d)
}

type replayForm struct {
	F *web.Form
	domain.RouteRow
}

func (s *server) routeView(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	x, err := s.svc.RouteByID(id)
	if err != nil {
		return err
	}
	f := web.NewForm(map[string]string{"from": web.FormatDateTime(time.Now().Add(-24 * time.Hour))})
	return c.Render("route", x.Stream.Code+" to "+x.Destination.Code, replayForm{f, x})
}

func (s *server) routeExport(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	x, err := s.svc.RouteByID(id)
	if err != nil {
		return err
	}
	name := fmt.Sprintf("%s-%s-from-%d.ndjson", x.Stream.Code, x.Destination.Code, x.Cursor)
	c.W.Header().Set("Content-Type", "application/x-ndjson")
	c.W.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", name))
	_ = http.NewResponseController(c.W).SetWriteDeadline(time.Time{}) // a long outage makes a long file
	return s.svc.WriteWaiting(c.W, id)
}

func (s *server) routeReplay(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	f := c.Form()
	from, reason := f.DateTime("from", "Received since", true), f.Text("reason", "Reason", 300, true)
	if err := formFault(f); err != nil {
		return err
	}
	n, err := s.svc.Replay(c.Actor(), id, from, reason)
	if err != nil {
		return err
	}
	return c.Redirect(path("/routes/%d", id), "ok", fmt.Sprintf("%d records will be sent again.", n))
}

func (s *server) routeSkip(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	f := c.Form()
	until, reason := f.DateTime("until", "Received before", false), f.Text("reason", "Reason", 300, true)
	if err := formFault(f); err != nil {
		return err
	}
	n, err := s.svc.Skip(c.Actor(), id, until, reason)
	if err != nil {
		return err
	}
	return c.Redirect(path("/routes/%d", id), "ok", fmt.Sprintf("%d records skipped. They are listed under missing records.", n))
}

func (s *server) routeRemove(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	destination, err := s.svc.RemoveRoute(c.Actor(), id)
	if err != nil {
		return err
	}
	return c.Redirect(path("/destinations/%d", destination), "ok", "Stream removed from this destination.")
}
