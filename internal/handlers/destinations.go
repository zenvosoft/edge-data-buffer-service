package handlers

import (
	"compress/gzip"
	"errors"
	"fmt"
	"net/http"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/domain"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/audit"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/web"
)

func (s *server) destinationList(c *web.Ctx) error {
	rows, err := s.svc.Destinations()
	if err != nil {
		return err
	}
	return c.Render("destinations", "Destinations", rows)
}

type destinationPage struct {
	domain.DestinationView
	F       *web.Form
	Streams []web.Option // that do not go here yet
}

func (s *server) destinationView(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	v, err := s.svc.DestinationByID(id)
	if err != nil {
		return err
	}
	d := destinationPage{DestinationView: v, F: web.NewForm(map[string]string{"all": "on"})}
	d.Outages = d.Outages[:min(len(d.Outages), 10)]
	here := map[int64]bool{}
	for _, r := range v.Routes {
		here[r.StreamID] = true
	}
	list, err := s.svc.Streams("")
	if err != nil {
		return err
	}
	for _, x := range list {
		if x.Active && !here[x.ID] {
			d.Streams = append(d.Streams, web.Option{Value: web.IDString(x.ID), Label: x.Label()})
		}
	}
	return c.Render("destination", v.Code, d)
}

var ways = []web.Option{
	{Value: domain.ToHTTP, Label: "HTTP POST with JSON"},
	{Value: domain.ToFolder, Label: "Files in the export folder"},
	{Value: domain.ToPull, Label: "The system fetches them through the API"},
}

type destinationForm struct {
	recordForm
	Ways []web.Option
	Kept bool // a header value is stored
}

func destinationData(f *web.Form, id int64) destinationForm {
	d := destinationForm{recordForm: recordForm{f, "Add destination", "/destinations/new", "/destinations"}, Ways: ways}
	if id != 0 {
		d.Title, d.Action, d.Back = "Edit destination", path("/destinations/%d/edit", id), path("/destinations/%d", id)
	}
	return d
}

func (s *server) destinationNew(c *web.Ctx) error {
	d := destinationData(web.NewForm(map[string]string{"active": "on", "kind": domain.ToHTTP, "batch": "500", "max_rate": "0", "timeout_sec": "30", "refuse_max": "10"}), 0)
	return c.Render("destination_form", d.Title, d)
}

func (s *server) destinationEdit(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	x, err := s.svc.DestinationByID(id)
	if err != nil {
		return err
	}
	d := destinationData(web.NewForm(map[string]string{
		"code": x.Code, "name": x.Name, "kind": x.Kind, "url": x.URL, "header": x.Header, "gzip": web.Checked(x.Gzip), "batch": whole(x.Batch),
		"max_rate": whole(x.MaxRate), "timeout_sec": whole(x.TimeoutSec), "refuse_max": whole(x.RefuseMax), "active": web.Checked(x.Active),
	}), id)
	d.Kept = x.Secret != ""
	return c.Render("destination_form", d.Title, d)
}

func (s *server) destinationSave(c *web.Ctx) error {
	id, err := optionalID(c)
	if err != nil {
		return err
	}
	f := c.Form()
	in := domain.Destination{
		Code: f.Text("code", "Code", 40, true), Name: f.Text("name", "Name", 100, false), Kind: f.Choice("kind", "Way", ways, true),
		URL: f.Text("url", "Address", 500, false), Header: f.Text("header", "Header name", 60, false), Secret: f.Text("secret", "Header value", 2000, false),
		Gzip: f.Bool("gzip"), Batch: f.Int("batch", "Records per request", 1, 5000, true), MaxRate: f.Int("max_rate", "Records per second", 0, 1000000, false),
		TimeoutSec: f.Int("timeout_sec", "Timeout", 1, 300, true), RefuseMax: f.Int("refuse_max", "Refused records in a row", 0, 1000, false), Active: f.Bool("active"),
	}
	if f.OK() {
		saved, err := s.svc.SaveDestination(c.Actor(), id, in)
		if err == nil {
			return c.Redirect(path("/destinations/%d", saved), "ok", "Destination saved.")
		}
		if !f.Absorb(err) {
			return err
		}
	}
	d := destinationData(f, id)
	return c.RenderInvalid("destination_form", d.Title, d)
}

func (s *server) destinationPause(c *web.Ctx) error  { return s.pause(c, true) }
func (s *server) destinationResume(c *web.Ctx) error { return s.pause(c, false) }

func (s *server) pause(c *web.Ctx, on bool) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	f := c.Form()
	reason := f.Text("reason", "Reason", 200, on)
	if err := formFault(f); err != nil {
		return err
	}
	if err := s.svc.Pause(c.Actor(), id, on, reason); err != nil {
		return err
	}
	text := "Delivery goes on."
	if on {
		text = "Delivery is paused. Records keep arriving and wait."
	}
	return c.Redirect(path("/destinations/%d", id), "ok", text)
}

func (s *server) destinationTry(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	n, err := s.svc.Try(c.R.Context(), id)
	if err != nil {
		return err
	}
	return c.Redirect(path("/destinations/%d", id), "ok", fmt.Sprintf("%d records sent now.", n))
}

func (s *server) routeAdd(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	f := c.Form()
	stream, all := f.ID("stream_id", "Stream", true), f.Bool("all")
	if err := formFault(f); err != nil {
		return err
	}
	if err := s.svc.AddRoute(c.Actor(), id, stream, all); err != nil {
		return err
	}
	return c.Redirect(path("/destinations/%d", id), "ok", "Stream added.")
}

var rejectStates = []web.Option{
	{Value: domain.RejectOpen, Label: "Needs a decision"}, {Value: domain.RejectSent, Label: "Sent again"},
	{Value: domain.RejectDiscarded, Label: "Discarded"}, {Value: domain.RejectReplayed, Label: "Part of a replay"},
}

type rejectPage struct {
	F      *web.Form
	States []web.Option
	Rows   []domain.RejectRow
	Pager  web.Pager
}

func (s *server) rejectList(c *web.Ctx) error {
	rows, err := s.svc.Rejects(c.Query("status"))
	if err != nil {
		return err
	}
	d := rejectPage{F: filled(c, "status"), States: rejectStates}
	d.Rows, d.Pager = web.Paginate(c, rows, 50)
	return c.Render("rejects", "Refused records", d)
}

type rejectDetail struct {
	domain.RejectRow
	History []audit.Entry
}

func (s *server) rejectView(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	x, log, err := s.svc.RejectByID(id)
	if err != nil {
		return err
	}
	return c.Render("reject", "Refused record", rejectDetail{x, log})
}

func (s *server) rejectDecide(c *web.Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	f := c.Form()
	what := f.Choice("what", "Decision", []web.Option{{Value: "resend"}, {Value: "discard"}}, true)
	reason := f.Text("reason", "Reason", 300, true)
	if err := formFault(f); err != nil {
		return err
	}
	if err := s.svc.Decide(c.R.Context(), c.Actor(), id, what == "resend", reason); err != nil {
		return err
	}
	return c.Redirect(path("/rejects/%d", id), "ok", "Decision recorded.")
}

// stored answers a source. 503 means: keep the records and send them again.
func stored(c *web.Ctx, r domain.Receipt, err error) error {
	if errors.Is(err, domain.ErrNoRoom) {
		c.W.Header().Set("Retry-After", "60")
		return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	}
	if err != nil {
		return err
	}
	return c.JSON(http.StatusOK, r)
}

func (s *server) apiIngest(c *web.Ctx) error {
	var in struct {
		Stream  string      `json:"stream"`
		Run     string      `json:"run"`
		Records []domain.In `json:"records"`
	}
	if err := c.ReadJSON(&in); err != nil {
		return err
	}
	r, err := s.svc.Ingest(in.Stream, in.Run, in.Records)
	return stored(c, r, err)
}

func (s *server) apiReceive(c *web.Ctx) error {
	var m domain.Message
	if c.R.Header.Get("Content-Encoding") == "gzip" {
		z, err := gzip.NewReader(c.R.Body)
		if err != nil {
			return fault.Invalid("", "The body is not valid gzip.")
		}
		c.R.Body = http.MaxBytesReader(c.W, z, 64<<20)
	}
	if err := c.ReadJSON(&m); err != nil {
		return err
	}
	r, err := s.svc.Receive(m)
	return stored(c, r, err)
}

// apiPosition tells a source after a restart where to go on.
func (s *server) apiPosition(c *web.Ctx) error {
	list, err := s.svc.Streams("")
	if err != nil {
		return err
	}
	for _, x := range list {
		if x.Code == domain.Code(c.Query("stream")) {
			return c.JSON(http.StatusOK, map[string]any{"stream": x.Code, "run": x.Run, "last_seq": x.LastSeq, "received": x.Received, "missing": x.Missing})
		}
	}
	return fault.Invalid("stream", "There is no stream %q.", c.Query("stream"))
}

func (s *server) apiRecords(c *web.Ctx) error {
	limit := int64(500)
	if c.Query("limit") != "" {
		if limit = queryInt(c, "limit"); limit < 1 || limit > 5000 {
			return fault.Invalid("limit", "limit must be between 1 and 5000.")
		}
	}
	m, err := s.svc.Fetch(c.Query("destination"), c.Query("stream"), int(limit))
	if err != nil {
		return err
	}
	return c.JSON(http.StatusOK, m)
}

func (s *server) apiAck(c *web.Ctx) error {
	var in struct {
		Destination string `json:"destination"`
		Stream      string `json:"stream"`
		Through     int64  `json:"through"`
	}
	if err := c.ReadJSON(&in); err != nil {
		return err
	}
	n, err := s.svc.Acknowledge(in.Destination, in.Stream, in.Through)
	if err != nil {
		return err
	}
	return c.JSON(http.StatusOK, map[string]int64{"acknowledged": n})
}

func (s *server) apiStatus(c *web.Ctx) error {
	o, err := s.svc.Overview()
	if err != nil {
		return err
	}
	type target struct {
		Code    string    `json:"code"`
		Status  string    `json:"status"`
		Waiting int64     `json:"waiting"`
		LastAt  time.Time `json:"last_delivery"`
	}
	list := []target{}
	for _, d := range o.Destinations {
		list = append(list, target{d.Code, d.StatusText(), d.Waiting, d.LastAt})
	}
	alarms := o.Alarms
	if alarms == nil {
		alarms = []domain.Alarm{}
	}
	out := map[string]any{"buffer": o.Config.Name, "waiting": o.Waiting, "bytes_used": o.Size, "bytes_needed": o.Need, "bytes_quota": o.Quota, "destinations": list, "alarms": alarms}
	if o.Known() {
		out["hours_until_full"] = float64(int(o.Runway.Hours()*10)) / 10
	}
	return c.JSON(http.StatusOK, out)
}
