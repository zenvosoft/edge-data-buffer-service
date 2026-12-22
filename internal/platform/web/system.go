package web

import (
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/audit"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/auth"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
)

// systemRoutes registers the pages every application has: home, setup,
// sign-in, account, users, API tokens, audit trail and backup.
func (a *App) systemRoutes() {
	a.Public("/", func(c *Ctx) error {
		c.fail(http.StatusNotFound, "This page does not exist.")
		return nil
	})
	a.Public("GET /{$}", a.home)
	a.Public("GET /healthz", func(c *Ctx) error {
		if err := a.DB.View(func(*store.Tx) error { return nil }); err != nil {
			return c.JSON(http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
		}
		return c.JSON(http.StatusOK, map[string]string{"status": "ok"})
	})
	a.Public("GET /setup", a.setupForm)
	a.Public("POST /setup", a.setup)
	a.Public("GET /login", a.loginForm)
	a.Public("POST /login", a.login)
	a.Page("POST /logout", auth.Viewer, a.logout)

	a.Page("GET /account", auth.Viewer, func(c *Ctx) error {
		return c.Render("account", "Your account", NewForm(nil))
	})
	a.Page("POST /account", auth.Viewer, a.changePassword)

	a.Page("GET /admin/users", auth.Admin, a.userList)
	a.Page("GET /admin/users/new", auth.Admin, func(c *Ctx) error {
		return c.Render("user_new", "Add user", a.userData(NewForm(nil), auth.User{}))
	})
	a.Page("POST /admin/users/new", auth.Admin, a.userCreate)
	a.Page("GET /admin/users/{id}", auth.Admin, a.userEdit)
	a.Page("POST /admin/users/{id}", auth.Admin, a.userUpdate)
	a.Page("POST /admin/users/{id}/password", auth.Admin, a.userPassword)

	a.Page("GET /admin/tokens", auth.Admin, func(c *Ctx) error { return a.tokenPage(c, NewForm(nil), "") })
	a.Page("POST /admin/tokens", auth.Admin, a.tokenCreate)
	a.Page("POST /admin/tokens/{id}/revoke", auth.Admin, a.tokenRevoke)

	a.Page("GET /admin/audit", auth.Admin, a.auditTrail)
	a.Page("GET /admin/backup", auth.Admin, a.backup)
}

func (a *App) home(c *Ctx) error {
	if a.Auth.NeedsSetup() {
		return c.Redirect("/setup", "", "")
	}
	if c.session != nil {
		return c.Redirect("/dashboard", "", "")
	}
	return c.Render("home", a.cfg.Name, nil)
}

func (a *App) setupForm(c *Ctx) error {
	if !a.Auth.NeedsSetup() {
		return c.Redirect("/login", "", "")
	}
	return c.Render("setup", "First-time setup", NewForm(nil))
}

func (a *App) setup(c *Ctx) error {
	if !a.Auth.NeedsSetup() {
		return c.Redirect("/login", "", "")
	}
	f := c.Form()
	code := f.Text("code", "Setup code", 60, true)
	username := f.Text("username", "Username", 40, true)
	name := f.Text("name", "Your name", 100, true)
	password := f.Values.Get("password")
	if password != f.Values.Get("confirm") {
		f.Fail("confirm", "The passwords do not match.")
	}
	if f.OK() {
		err := a.Auth.CreateFirstAdmin(code, username, name, password)
		if err == nil {
			return c.Redirect("/login", "", "")
		}
		if !f.Absorb(err) {
			return err
		}
	}
	return c.RenderInvalid("setup", "First-time setup", f)
}

func (a *App) loginForm(c *Ctx) error {
	if a.Auth.NeedsSetup() {
		return c.Redirect("/setup", "", "")
	}
	if c.session != nil {
		return c.Redirect("/dashboard", "", "")
	}
	return c.Render("login", "Sign in", NewForm(map[string]string{"next": safePath(c.Query("next"))}))
}

func (a *App) login(c *Ctx) error {
	f := c.Form()
	ip, _, err := net.SplitHostPort(c.R.RemoteAddr)
	if err != nil {
		ip = c.R.RemoteAddr
	}
	token, err := a.Auth.Login(f.Get("username"), f.Values.Get("password"), ip)
	if errors.Is(err, auth.ErrBadLogin) || errors.Is(err, auth.ErrLocked) {
		msg := err.Error()
		f.Fail("", strings.ToUpper(msg[:1])+msg[1:]+".")
		return c.RenderInvalid("login", "Sign in", f)
	}
	if err != nil {
		return err
	}
	http.SetCookie(c.W, &http.Cookie{Name: a.cookieName(), Value: token, Path: "/", HttpOnly: true, Secure: a.secure, SameSite: http.SameSiteLaxMode})
	next := safePath(f.Get("next"))
	if next == "" {
		next = "/dashboard"
	}
	return c.Redirect(next, "", "")
}

func (a *App) logout(c *Ctx) error {
	a.Auth.Logout(c.token)
	http.SetCookie(c.W, &http.Cookie{Name: a.cookieName(), Path: "/", MaxAge: -1, HttpOnly: true, Secure: a.secure, SameSite: http.SameSiteLaxMode})
	http.Redirect(c.W, c.R, "/login", http.StatusSeeOther)
	return nil
}

func (a *App) changePassword(c *Ctx) error {
	f := c.Form()
	next := f.Values.Get("password")
	if next != f.Values.Get("confirm") {
		f.Fail("confirm", "The passwords do not match.")
	}
	if f.OK() {
		err := a.Auth.ChangePassword(c.User, f.Values.Get("current"), next, c.token)
		if err == nil {
			return c.Redirect("/account", "ok", "Password changed.")
		}
		if !f.Absorb(err) {
			return err
		}
	}
	return c.RenderInvalid("account", "Your account", f)
}

type userPage struct {
	F     *Form
	User  auth.User
	Roles []Option
}

func (a *App) userData(f *Form, u auth.User) userPage {
	p := userPage{F: f, User: u}
	for _, r := range a.Auth.Roles() {
		p.Roles = append(p.Roles, Option{Value: r.Key, Label: r.Name})
	}
	return p
}

func (a *App) userList(c *Ctx) error {
	users, err := a.Auth.Users()
	if err != nil {
		return err
	}
	return c.Render("users", "Users", users)
}

func (a *App) userCreate(c *Ctx) error {
	f := c.Form()
	username := f.Text("username", "Username", 40, true)
	name := f.Text("name", "Name", 100, true)
	role := f.Text("role", "Role", 20, true)
	if f.OK() {
		err := a.Auth.CreateUser(c.Actor(), username, name, role, f.Values.Get("password"))
		if err == nil {
			return c.Redirect("/admin/users", "ok", "User added.")
		}
		if !f.Absorb(err) {
			return err
		}
	}
	return c.RenderInvalid("user_new", "Add user", a.userData(f, auth.User{}))
}

func (a *App) userEdit(c *Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	u, err := a.Auth.User(id)
	if err != nil {
		return err
	}
	f := NewForm(map[string]string{"name": u.Name, "role": u.Role, "active": Checked(u.Active)})
	return c.Render("user_edit", "Edit user", a.userData(f, u))
}

func (a *App) userUpdate(c *Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	u, err := a.Auth.User(id)
	if err != nil {
		return err
	}
	f := c.Form()
	name := f.Text("name", "Name", 100, true)
	role := f.Text("role", "Role", 20, true)
	if f.OK() {
		err := a.Auth.UpdateUser(c.Actor(), id, name, role, f.Bool("active"))
		if err == nil {
			return c.Redirect("/admin/users", "ok", "User saved.")
		}
		if !f.Absorb(err) {
			return err
		}
	}
	return c.RenderInvalid("user_edit", "Edit user", a.userData(f, u))
}

func (a *App) userPassword(c *Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	if err := a.Auth.SetPassword(c.Actor(), id, c.Form().Values.Get("password")); err != nil {
		return err
	}
	return c.Redirect("/admin/users", "ok", "Password reset. The user has been signed out.")
}

type tokenPageData struct {
	F      *Form
	Tokens []auth.Token
	Roles  []Option
	Secret string
}

func (a *App) tokenPage(c *Ctx, f *Form, secret string) error {
	tokens, err := a.Auth.Tokens()
	if err != nil {
		return err
	}
	d := tokenPageData{F: f, Tokens: tokens, Secret: secret}
	for _, r := range a.Auth.Roles() {
		if r.Key != auth.Admin {
			d.Roles = append(d.Roles, Option{Value: r.Key, Label: r.Name})
		}
	}
	if !f.OK() {
		return c.RenderInvalid("tokens", "API tokens", d)
	}
	return c.Render("tokens", "API tokens", d)
}

func (a *App) tokenCreate(c *Ctx) error {
	f := c.Form()
	name := f.Text("name", "Name", 60, true)
	role := f.Text("role", "Role", 20, true)
	if !f.OK() {
		return a.tokenPage(c, f, "")
	}
	secret, err := a.Auth.CreateToken(c.Actor(), name, role)
	if err != nil {
		if f.Absorb(err) {
			return a.tokenPage(c, f, "")
		}
		return err
	}
	return a.tokenPage(c, NewForm(nil), secret)
}

func (a *App) tokenRevoke(c *Ctx) error {
	id, err := c.PathID()
	if err != nil {
		return err
	}
	if err := a.Auth.RevokeToken(c.Actor(), id); err != nil {
		return err
	}
	return c.Redirect("/admin/tokens", "ok", "Token revoked.")
}

type auditPage struct {
	Entries []audit.Entry
	Pager   Pager
	Q       string
}

func (a *App) auditTrail(c *Ctx) error {
	q := strings.ToLower(c.Query("q"))
	var all []audit.Entry
	if err := a.DB.View(func(tx *store.Tx) error {
		all = a.Audit.All(tx)
		return nil
	}); err != nil {
		return err
	}
	hits := make([]audit.Entry, 0, len(all))
	for _, e := range all {
		if q == "" || strings.Contains(strings.ToLower(e.Actor+" "+e.Action+" "+e.Entity+" "+e.Detail), q) {
			hits = append(hits, e)
		}
	}
	d := auditPage{Q: c.Query("q")}
	d.Entries, d.Pager = Paginate(c, hits, 50)
	return c.Render("audit", "Audit trail", d)
}

func (a *App) backup(c *Ctx) error {
	c.W.Header().Set("Content-Type", "application/json")
	c.W.Header().Set("Content-Disposition", `attachment; filename="backup-`+time.Now().Format("20060102-1504")+`.json"`)
	return a.DB.Export(c.W)
}
