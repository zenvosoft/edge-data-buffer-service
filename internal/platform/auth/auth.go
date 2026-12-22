// Package auth manages users, passwords, sessions and API tokens.
package auth

import (
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/audit"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
)

// Role keys, from least to most powerful. Each role includes the ones below.
const (
	Viewer     = "viewer"
	Operator   = "operator"
	Supervisor = "supervisor"
	Admin      = "admin"
)

// Role is an access level with a display name.
type Role struct {
	Key  string
	Name string
}

var ranks = map[string]int{Viewer: 1, Operator: 2, Supervisor: 3, Admin: 4}

const (
	hashIterations = 600_000
	sessionLife    = 12 * time.Hour
	maxFailures    = 5
	lockoutPeriod  = 5 * time.Minute
	minPassword    = 10
	maxPassword    = 200
)

// ErrBadLogin deliberately does not say which part was wrong.
var ErrBadLogin = errors.New("wrong username or password")

// ErrLocked means too many failed attempts.
var ErrLocked = errors.New("too many failed attempts; try again in a few minutes")

// User is a person who can sign in. Never send a User as JSON to a client.
type User struct {
	store.Meta
	Username string `json:"username"`
	Name     string `json:"name"`
	Role     string `json:"role"`
	Salt     []byte `json:"salt"`
	Hash     []byte `json:"hash"`
	Active   bool   `json:"active"`
}

// Can reports whether the user holds at least the given role.
func (u User) Can(role string) bool {
	need, ok := ranks[role]
	return ok && u.Active && ranks[u.Role] >= need
}

// Token is an API credential for machines and integrations.
type Token struct {
	store.Meta
	Name    string `json:"name"`
	Role    string `json:"role"`
	Digest  string `json:"digest"`
	Revoked bool   `json:"revoked"`
}

// Session is a signed-in browser.
type Session struct {
	UserID  int64
	CSRF    string
	expires time.Time

	mu        sync.Mutex
	flashKind string
	flashText string
}

// SetFlash stores a one-time message.
func (s *Session) SetFlash(kind, text string) {
	s.mu.Lock()
	s.flashKind, s.flashText = kind, text
	s.mu.Unlock()
}

// TakeFlash returns and clears the message.
func (s *Session) TakeFlash() (kind, text string) {
	s.mu.Lock()
	kind, text = s.flashKind, s.flashText
	s.flashKind, s.flashText = "", ""
	s.mu.Unlock()
	return kind, text
}

type attempt struct {
	failures int
	last     time.Time
}

// Service provides authentication.
type Service struct {
	db     *store.DB
	log    *audit.Log
	users  *store.Table[User, *User]
	tokens *store.Table[Token, *Token]
	roles  []Role

	setupCode string
	dummySalt []byte

	mu       sync.Mutex
	sessions map[string]*Session
	attempts map[string]attempt
}

// New registers the auth tables. names overrides role display names.
func New(db *store.DB, log *audit.Log, names map[string]string) *Service {
	roles := []Role{{Viewer, "Viewer"}, {Operator, "Operator"}, {Supervisor, "Supervisor"}, {Admin, "Administrator"}}
	for i := range roles {
		if n := names[roles[i].Key]; n != "" {
			roles[i].Name = n
		}
	}
	return &Service{
		db:        db,
		log:       log,
		users:     store.NewTable[User](db, "users"),
		tokens:    store.NewTable[Token](db, "api_tokens"),
		roles:     roles,
		setupCode: rand.Text(),
		dummySalt: []byte(rand.Text()),
		sessions:  make(map[string]*Session),
		attempts:  make(map[string]attempt),
	}
}

// Roles lists the roles, least powerful first.
func (s *Service) Roles() []Role { return s.roles }

// RoleName returns a role's display name.
func (s *Service) RoleName(key string) string {
	for _, r := range s.roles {
		if r.Key == key {
			return r.Name
		}
	}
	return key
}

// SetupCode is the one-time code required to create the first administrator.
func (s *Service) SetupCode() string { return s.setupCode }

// NeedsSetup reports whether no users exist yet.
func (s *Service) NeedsSetup() bool {
	need := false
	_ = s.db.View(func(tx *store.Tx) error {
		need = s.users.Count(tx, nil) == 0
		return nil
	})
	return need
}

func hashPassword(password string, salt []byte) ([]byte, error) {
	return pbkdf2.Key(sha256.New, password, salt, hashIterations, 32)
}

func newCredential(password string) (salt, hash []byte, err error) {
	if len(password) < minPassword {
		return nil, nil, fault.Invalid("password", "Use at least %d characters.", minPassword)
	}
	if len(password) > maxPassword {
		return nil, nil, fault.Invalid("password", "Use at most %d characters.", maxPassword)
	}
	salt = make([]byte, 16)
	if _, err = rand.Read(salt); err != nil {
		return nil, nil, err
	}
	hash, err = hashPassword(password, salt)
	return salt, hash, err
}

var usernameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{1,39}$`)

func normalize(username string) string { return strings.ToLower(strings.TrimSpace(username)) }

func (s *Service) insertUser(tx *store.Tx, u *User) error {
	if !usernameRE.MatchString(u.Username) {
		return fault.Invalid("username", "Use 2 to 40 letters, digits, dots, dashes or underscores.")
	}
	if u.Name == "" {
		return fault.Invalid("name", "Enter a name.")
	}
	if ranks[u.Role] == 0 {
		return fault.Invalid("role", "Choose a role.")
	}
	if _, taken := s.users.First(tx, func(x User) bool { return x.Username == u.Username }); taken {
		return fault.Invalid("username", "That username is already taken.")
	}
	return s.users.Insert(tx, u)
}

// CreateFirstAdmin completes first-run setup.
func (s *Service) CreateFirstAdmin(code, username, name, password string) error {
	if subtle.ConstantTimeCompare([]byte(strings.TrimSpace(code)), []byte(s.setupCode)) != 1 {
		return fault.Invalid("code", "That is not the setup code shown in the server log.")
	}
	salt, hash, err := newCredential(password)
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *store.Tx) error {
		if s.users.Count(tx, nil) != 0 {
			return fault.Denied("Setup has already been completed.")
		}
		u := User{Username: normalize(username), Name: strings.TrimSpace(name), Role: Admin, Salt: salt, Hash: hash, Active: true}
		if err := s.insertUser(tx, &u); err != nil {
			return err
		}
		return s.log.Add(tx, u.Username, "created", "user", u.ID, "first administrator")
	})
}

// CreateUser adds a user.
func (s *Service) CreateUser(actor, username, name, role, password string) error {
	salt, hash, err := newCredential(password)
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *store.Tx) error {
		u := User{Username: normalize(username), Name: strings.TrimSpace(name), Role: role, Salt: salt, Hash: hash, Active: true}
		if err := s.insertUser(tx, &u); err != nil {
			return err
		}
		return s.log.Add(tx, actor, "created", "user", u.ID, u.Username+" as "+role)
	})
}

// UpdateUser changes a user's name, role and status.
func (s *Service) UpdateUser(actor string, id int64, name, role string, active bool) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return fault.Invalid("name", "Enter a name.")
	}
	if ranks[role] == 0 {
		return fault.Invalid("role", "Choose a role.")
	}
	err := s.db.Update(func(tx *store.Tx) error {
		u, err := s.users.Get(tx, id)
		if err != nil {
			return err
		}
		if u.Role == Admin && u.Active && (role != Admin || !active) {
			admins := s.users.Count(tx, func(x User) bool { return x.Role == Admin && x.Active })
			if admins == 1 {
				return fault.Invalid("role", "This is the only active administrator.")
			}
		}
		u.Name, u.Role, u.Active = name, role, active
		if err := s.users.Update(tx, &u); err != nil {
			return err
		}
		return s.log.Add(tx, actor, "updated", "user", id, fmt.Sprintf("%s: role %s, active %t", u.Username, role, active))
	})
	if err == nil && !active {
		s.endSessions(id, "")
	}
	return err
}

// SetPassword resets a password and signs the user out everywhere.
func (s *Service) SetPassword(actor string, id int64, password string) error {
	return s.replacePassword(actor, id, password, "")
}

// ChangePassword lets a user change their own password. Their current session
// stays signed in and every other one is ended.
func (s *Service) ChangePassword(u User, current, next, sessionToken string) error {
	got, err := hashPassword(current, u.Salt)
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare(got, u.Hash) != 1 {
		return fault.Invalid("current", "That is not your current password.")
	}
	return s.replacePassword(u.Username, u.ID, next, sessionToken)
}

func (s *Service) replacePassword(actor string, id int64, password, keepToken string) error {
	salt, hash, err := newCredential(password)
	if err != nil {
		return err
	}
	err = s.db.Update(func(tx *store.Tx) error {
		u, err := s.users.Get(tx, id)
		if err != nil {
			return err
		}
		u.Salt, u.Hash = salt, hash
		if err := s.users.Update(tx, &u); err != nil {
			return err
		}
		return s.log.Add(tx, actor, "changed password", "user", id, u.Username)
	})
	if err == nil {
		s.endSessions(id, keepToken)
	}
	return err
}

// Users lists all users.
func (s *Service) Users() ([]User, error) {
	var out []User
	err := s.db.View(func(tx *store.Tx) error {
		out = s.users.List(tx, nil)
		return nil
	})
	return out, err
}

// User returns one user.
func (s *Service) User(id int64) (User, error) {
	var u User
	err := s.db.View(func(tx *store.Tx) error {
		var err error
		u, err = s.users.Get(tx, id)
		return err
	})
	return u, err
}

// Login checks a password and starts a session, returning its secret token.
func (s *Service) Login(username, password, ip string) (string, error) {
	username = normalize(username)
	key := username + "|" + ip
	if len(password) > maxPassword || len(username) > 100 {
		return "", ErrBadLogin
	}
	if !s.allowAttempt(key) {
		return "", ErrLocked
	}

	var u User
	found := false
	if err := s.db.View(func(tx *store.Tx) error {
		u, found = s.users.First(tx, func(x User) bool { return x.Username == username })
		return nil
	}); err != nil {
		return "", err
	}
	salt := s.dummySalt // hash anyway, so timing does not reveal valid usernames
	if found {
		salt = u.Salt
	}
	got, err := hashPassword(password, salt)
	if err != nil {
		return "", err
	}
	if !found || !u.Active || subtle.ConstantTimeCompare(got, u.Hash) != 1 {
		return "", ErrBadLogin
	}

	token := rand.Text()
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.attempts, key)
	for k, x := range s.sessions {
		if now.After(x.expires) {
			delete(s.sessions, k)
		}
	}
	s.sessions[digest(token)] = &Session{UserID: u.ID, CSRF: rand.Text(), expires: now.Add(sessionLife)}
	return token, nil
}

// allowAttempt counts the attempt up front so parallel guesses are limited.
func (s *Service) allowAttempt(key string) bool {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, a := range s.attempts {
		if now.Sub(a.last) > lockoutPeriod {
			delete(s.attempts, k)
		}
	}
	a := s.attempts[key]
	if a.failures >= maxFailures {
		return false
	}
	a.failures++
	a.last = now
	s.attempts[key] = a
	return true
}

// Authenticate resolves a session token.
func (s *Service) Authenticate(token string) (*Session, User, bool) {
	if token == "" {
		return nil, User{}, false
	}
	key := digest(token)
	s.mu.Lock()
	sess, ok := s.sessions[key]
	if ok && time.Now().After(sess.expires) {
		delete(s.sessions, key)
		ok = false
	}
	s.mu.Unlock()
	if !ok {
		return nil, User{}, false
	}
	u, err := s.User(sess.UserID)
	if err != nil || !u.Active {
		return nil, User{}, false
	}
	return sess, u, true
}

// Logout ends a session.
func (s *Service) Logout(token string) {
	s.mu.Lock()
	delete(s.sessions, digest(token))
	s.mu.Unlock()
}

func (s *Service) endSessions(userID int64, keepToken string) {
	keep := ""
	if keepToken != "" {
		keep = digest(keepToken)
	}
	s.mu.Lock()
	for k, x := range s.sessions {
		if x.UserID == userID && k != keep {
			delete(s.sessions, k)
		}
	}
	s.mu.Unlock()
}

// CreateToken issues an API token. The secret is only available now.
func (s *Service) CreateToken(actor, name, role string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", fault.Invalid("name", "Enter a name.")
	}
	if role != Viewer && role != Operator && role != Supervisor {
		return "", fault.Invalid("role", "Choose a role below administrator.")
	}
	secret := rand.Text() + rand.Text()
	err := s.db.Update(func(tx *store.Tx) error {
		t := Token{Name: name, Role: role, Digest: digest(secret)}
		if err := s.tokens.Insert(tx, &t); err != nil {
			return err
		}
		return s.log.Add(tx, actor, "created", "api token", t.ID, name+" as "+role)
	})
	return secret, err
}

// RevokeToken permanently disables an API token.
func (s *Service) RevokeToken(actor string, id int64) error {
	return s.db.Update(func(tx *store.Tx) error {
		t, err := s.tokens.Get(tx, id)
		if err != nil {
			return err
		}
		t.Revoked = true
		if err := s.tokens.Update(tx, &t); err != nil {
			return err
		}
		return s.log.Add(tx, actor, "revoked", "api token", id, t.Name)
	})
}

// Tokens lists API tokens.
func (s *Service) Tokens() ([]Token, error) {
	var out []Token
	err := s.db.View(func(tx *store.Tx) error {
		out = s.tokens.List(tx, nil)
		return nil
	})
	return out, err
}

// AuthenticateToken resolves an API token to a pseudo-user named "api:NAME".
func (s *Service) AuthenticateToken(secret string) (User, bool) {
	if secret == "" {
		return User{}, false
	}
	d := digest(secret)
	var t Token
	found := false
	_ = s.db.View(func(tx *store.Tx) error {
		t, found = s.tokens.First(tx, func(x Token) bool { return x.Digest == d && !x.Revoked })
		return nil
	})
	if !found {
		return User{}, false
	}
	return User{Username: "api:" + t.Name, Name: t.Name, Role: t.Role, Active: true}, true
}

func digest(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}
