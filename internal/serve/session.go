package serve

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"html/template"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Browsers log in once with a form and get a session cookie; everything else
// (DuckDB, curl, agents) keeps using basic auth. Both work on every route.
//
// A session is "base64(user).expiry.signature", signed with HMAC-SHA256 under
// a key derived from the user's password. So sessions need no server-side
// state or extra secret, survive restarts, work across replicas, and end when
// the user's password changes or the user is removed.

const sessionCookie = "meshcore_session"

//go:embed login.html
var loginHTML string

var loginPage = template.Must(template.New("login").Parse(loginHTML))

// userKey is the key a user's sessions are signed with.
func (s *server) userKey(user string) ([]byte, bool) {
	pass, ok := s.o.Users[user]
	if !ok {
		return nil, false
	}
	k := sha256.Sum256([]byte("meshcore-archive session\x00" + user + "\x00" + pass))
	return k[:], true
}

func (s *server) newSession(user string, expires time.Time) string {
	key, _ := s.userKey(user)
	payload := base64.RawURLEncoding.EncodeToString([]byte(user)) + "." + strconv.FormatInt(expires.Unix(), 10)
	return payload + "." + sign(key, payload)
}

func sign(key []byte, payload string) string {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(payload))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}

// sessionUser is the user a valid, unexpired session cookie belongs to.
func (s *server) sessionUser(r *http.Request) (string, bool) {
	c, err := r.Cookie(sessionCookie)
	if err != nil {
		return "", false
	}
	parts := strings.Split(c.Value, ".")
	if len(parts) != 3 {
		return "", false
	}
	userBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", false
	}
	user := string(userBytes)
	expires, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || time.Now().Unix() > expires {
		return "", false
	}
	key, ok := s.userKey(user)
	if !ok {
		return "", false
	}
	want := sign(key, parts[0]+"."+parts[1])
	if !hmac.Equal([]byte(want), []byte(parts[2])) {
		return "", false
	}
	return user, true
}

func (s *server) setSession(w http.ResponseWriter, value string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookie,
		Value:    value,
		Path:     "/",
		MaxAge:   maxAge,
		HttpOnly: true,
		Secure:   strings.HasPrefix(s.o.PublicURL, "https://"),
		SameSite: http.SameSiteLaxMode,
	})
}

// wantsPage reports whether a request is a browser loading a page, which is
// sent to the login form rather than given a basic-auth challenge.
func wantsPage(r *http.Request) bool {
	return r.Method == http.MethodGet && strings.Contains(r.Header.Get("Accept"), "text/html")
}

// safeNext is where to go after logging in: a path on this server, never
// another site.
var hashRoute = regexp.MustCompile(`^#/[^\s]{0,500}$`)

func safeNext(next, hash string) string {
	if !strings.HasPrefix(next, "/") || strings.HasPrefix(next, "//") || strings.HasPrefix(next, "/\\") {
		next = "/"
	}
	if hashRoute.MatchString(hash) {
		next += hash
	}
	return next
}

type loginData struct {
	Next  string
	Error string
}

func (s *server) loginForm(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.sessionUser(r); ok {
		http.Redirect(w, r, s.o.PublicURL+safeNext(r.URL.Query().Get("next"), ""), http.StatusSeeOther)
		return
	}
	s.renderLogin(w, http.StatusOK, loginData{Next: r.URL.Query().Get("next")})
}

func (s *server) login(w http.ResponseWriter, r *http.Request) {
	user, pass := r.PostFormValue("username"), r.PostFormValue("password")
	next := r.PostFormValue("next")
	if !s.valid(user, pass) {
		// Slow down guessing a little; basic auth is no faster to guess.
		time.Sleep(500 * time.Millisecond)
		s.renderLogin(w, http.StatusUnauthorized, loginData{Next: next, Error: "Wrong username or password."})
		return
	}
	s.setSession(w, s.newSession(user, time.Now().Add(s.o.SessionTTL)), int(s.o.SessionTTL.Seconds()))
	setUser(r, user)
	http.Redirect(w, r, s.o.PublicURL+safeNext(next, r.PostFormValue("hash")), http.StatusSeeOther)
}

func (s *server) logout(w http.ResponseWriter, r *http.Request) {
	s.setSession(w, "", -1)
	http.Redirect(w, r, s.o.PublicURL+"/login", http.StatusSeeOther)
}

func (s *server) renderLogin(w http.ResponseWriter, status int, d loginData) {
	var b bytes.Buffer
	if err := loginPage.Execute(&b, d); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(b.Bytes())
}

// auth lets a request through with valid basic auth or a valid session. A
// browser loading a page without either is sent to the login form; anything
// else gets a basic-auth challenge.
func (s *server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, pass, ok := r.BasicAuth(); ok && s.valid(user, pass) {
			setUser(r, user)
			next.ServeHTTP(w, r)
			return
		}
		if user, ok := s.sessionUser(r); ok {
			setUser(r, user)
			next.ServeHTTP(w, r)
			return
		}
		if wantsPage(r) {
			http.Redirect(w, r, s.o.PublicURL+"/login?next="+url.QueryEscape(r.URL.RequestURI()), http.StatusSeeOther)
			return
		}
		w.Header().Set("WWW-Authenticate", `Basic realm="meshcore-archive", charset="UTF-8"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	})
}

// The request log names the user, however they authenticated. logRequests
// puts a slot in the context and auth fills it.
type userSlot struct{}

func withUserSlot(r *http.Request) (*http.Request, *string) {
	var user string
	return r.WithContext(context.WithValue(r.Context(), userSlot{}, &user)), &user
}

func setUser(r *http.Request, user string) {
	if p, ok := r.Context().Value(userSlot{}).(*string); ok {
		*p = user
	}
}
