// Command edge-data-buffer-service keeps machine records on disk until every
// receiving system has them.
package main

import (
	"log"
	"net"
	"os"
	"path/filepath"

	"zenvosoft.com/edge-data-buffer-service/internal/domain"
	"zenvosoft.com/edge-data-buffer-service/internal/handlers"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/auth"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/web"
	"zenvosoft.com/edge-data-buffer-service/internal/spool"
	"zenvosoft.com/edge-data-buffer-service/ui"
)

const segmentBytes = 4 << 20

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	app, err := web.New(web.Config{
		Name:      "Edge Data Buffer",
		Tagline:   "Keeps machine records on disk while the network is down, sends them in order when it is back, and accounts for every one.",
		Accent:    "#0e7490",
		Port:      8043,
		RoleNames: map[string]string{auth.Operator: "Technician", auth.Supervisor: "Automation engineer"},
		Nav: []web.NavItem{
			{Label: "Dashboard", Path: "/dashboard", Role: auth.Viewer},
			{Label: "Streams", Path: "/streams", Role: auth.Viewer},
			{Label: "Destinations", Path: "/destinations", Role: auth.Viewer},
			{Label: "Refused records", Path: "/rejects", Role: auth.Viewer},
			{Label: "Missing records", Path: "/losses", Role: auth.Viewer},
			{Label: "Outages", Path: "/outages", Role: auth.Viewer},
			{Label: "Outage planner", Path: "/planner", Role: auth.Viewer},
			{Label: "Load a file", Path: "/import", Role: auth.Operator},
			{Label: "Reports", Path: "/reports", Role: auth.Viewer},
			{Label: "Settings", Path: "/settings", Role: auth.Supervisor},
		},
		Templates: ui.Templates,
		Static:    ui.Static,
	})
	if err != nil {
		return err
	}
	data := env("DATA_DIR", "data")
	sp, err := spool.Open(env("SPOOL_DIR", filepath.Join(data, "spool")), segmentBytes)
	if err != nil {
		return err
	}
	defer sp.Close()
	svc := domain.New(app.DB, app.Audit, sp, env("EXPORT_DIR", filepath.Join(data, "export")))
	if host, _, err := net.SplitHostPort(os.Getenv("ADDR")); err == nil {
		svc.Host = host // as reachable as the web pages, no more
	}
	svc.Check = func(secret string) bool {
		u, ok := app.Auth.AuthenticateToken(secret)
		return ok && u.Can(auth.Operator)
	}
	handlers.Register(app, svc)
	app.OnStart(svc.Start)
	return app.Run()
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
