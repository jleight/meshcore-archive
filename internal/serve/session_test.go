package serve

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jleight/meshcore-archive/internal/config"
)

const base = "https://archive.example.com"

func newTestServer(t *testing.T, users map[string]string) http.Handler {
	t.Helper()
	h, err := Handler(Options{Dir: t.TempDir(), PublicURL: base, Users: users})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func do(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func loginRequest(user, pass, next, hash string) *http.Request {
	form := url.Values{"username": {user}, "password": {pass}, "next": {next}, "hash": {hash}}
	r := httptest.NewRequest("POST", "/login", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return r
}

func sessionFrom(t *testing.T, w *httptest.ResponseRecorder) *http.Cookie {
	t.Helper()
	for _, c := range w.Result().Cookies() {
		if c.Name == sessionCookie {
			return c
		}
	}
	t.Fatal("no session cookie")
	return nil
}

func TestBasicAuthStillWorks(t *testing.T) {
	h := newTestServer(t, map[string]string{"agent": "secret"})

	r := httptest.NewRequest("GET", "/views.sql", nil)
	r.SetBasicAuth("agent", "secret")
	if w := do(h, r); w.Code != http.StatusOK {
		t.Fatalf("basic auth: got %d", w.Code)
	}

	// Without credentials, a non-browser client gets a basic-auth challenge,
	// not a redirect to a form it can't fill in.
	w := do(h, httptest.NewRequest("GET", "/views.sql", nil))
	if w.Code != http.StatusUnauthorized || !strings.HasPrefix(w.Header().Get("WWW-Authenticate"), "Basic") {
		t.Fatalf("no auth: got %d %q", w.Code, w.Header().Get("WWW-Authenticate"))
	}
}

func TestBrowserLogin(t *testing.T) {
	h := newTestServer(t, map[string]string{"me": "pw"})

	// A browser is sent to the form, remembering where it was going.
	r := httptest.NewRequest("GET", "/?x=1", nil)
	r.Header.Set("Accept", "text/html,application/xhtml+xml")
	w := do(h, r)
	if w.Code != http.StatusSeeOther || w.Header().Get("Location") != base+"/login?next=%2F%3Fx%3D1" {
		t.Fatalf("redirect: got %d %q", w.Code, w.Header().Get("Location"))
	}
	if w := do(h, httptest.NewRequest("GET", "/login?next=/", nil)); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `name="password"`) {
		t.Fatalf("form: got %d", w.Code)
	}

	if w := do(h, loginRequest("me", "wrong", "/", "")); w.Code != http.StatusUnauthorized || len(w.Result().Cookies()) != 0 {
		t.Fatalf("bad password: got %d with %d cookies", w.Code, len(w.Result().Cookies()))
	}

	w = do(h, loginRequest("me", "pw", "/?x=1", "#/channels/%23test"))
	if w.Code != http.StatusSeeOther || w.Header().Get("Location") != base+"/?x=1#/channels/%23test" {
		t.Fatalf("login: got %d %q", w.Code, w.Header().Get("Location"))
	}
	c := sessionFrom(t, w)
	if !c.HttpOnly || !c.Secure || c.SameSite != http.SameSiteLaxMode || c.MaxAge != int((30*24*time.Hour).Seconds()) {
		t.Errorf("cookie attributes: %+v", c)
	}

	// The cookie works for everything the page fetches.
	r = httptest.NewRequest("GET", "/views.sql", nil)
	r.AddCookie(c)
	if w := do(h, r); w.Code != http.StatusOK {
		t.Fatalf("with cookie: got %d", w.Code)
	}

	// Logging out clears it.
	w = do(h, httptest.NewRequest("POST", "/logout", nil))
	if out := sessionFrom(t, w); out.MaxAge >= 0 || out.Value != "" {
		t.Errorf("logout cookie: %+v", out)
	}
}

func TestSessionRejected(t *testing.T) {
	users := map[string]string{"me": "pw", "other": "pw2"}
	h := newTestServer(t, users)
	s := &server{o: Options{Users: users}}
	valid := s.newSession("me", time.Now().Add(time.Hour))
	parts := strings.Split(valid, ".")

	for name, value := range map[string]string{
		"expired":        s.newSession("me", time.Now().Add(-time.Minute)),
		"other user":     "b3RoZXI." + parts[1] + "." + parts[2], // "other" with me's signature
		"later expiry":   parts[0] + "." + strconv.FormatInt(time.Now().Add(1000*time.Hour).Unix(), 10) + "." + parts[2],
		"bad signature":  parts[0] + "." + parts[1] + ".AAAA",
		"unknown user":   (&server{o: Options{Users: map[string]string{"ghost": "x"}}}).newSession("ghost", time.Now().Add(time.Hour)),
		"garbage":        "not-a-session",
		"password moved": (&server{o: Options{Users: map[string]string{"me": "old"}}}).newSession("me", time.Now().Add(time.Hour)),
	} {
		r := httptest.NewRequest("GET", "/views.sql", nil)
		r.AddCookie(&http.Cookie{Name: sessionCookie, Value: value})
		if w := do(h, r); w.Code != http.StatusUnauthorized {
			t.Errorf("%s: got %d", name, w.Code)
		}
	}

	r := httptest.NewRequest("GET", "/views.sql", nil)
	r.AddCookie(&http.Cookie{Name: sessionCookie, Value: valid})
	if w := do(h, r); w.Code != http.StatusOK {
		t.Errorf("valid: got %d", w.Code)
	}
}

func TestLoginNeverLeavesTheSite(t *testing.T) {
	h := newTestServer(t, map[string]string{"me": "pw"})
	for _, next := range []string{"https://evil.example", "//evil.example", "/\\evil.example", "javascript:alert(1)", ""} {
		w := do(h, loginRequest("me", "pw", next, "#x onclick"))
		if got := w.Header().Get("Location"); got != base+"/" {
			t.Errorf("next %q: redirected to %q", next, got)
		}
	}
}

func TestManifestRegions(t *testing.T) {
	dir := t.TempDir()
	for _, p := range []string{
		"messages/date=2026-11-30/region=BUF/day.parquet",
		"messages/date=2026-11-30/region=YYZ/day.parquet",
		"messages/date=2026-12-01/region=BUF/14.parquet",
		"messages/date=2026-12-01/region=test/14.parquet",
		"messages/date=2026-12-01/region=QQQ/14.parquet",
		"messages/date=2026-11-30/day.done",                     // marker: not data
		"messages/date=2026-11-29/day.parquet",                  // old layout: ignored
		"messages/date=2026-12-01/.15.tmp/region=BUF/x.parquet", // being written
	} {
		full := filepath.Join(dir, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	h, err := Handler(Options{Dir: dir, PublicURL: base, Users: map[string]string{"u": "p"},
		Archive: &config.Archive{TimeZone: "UTC", DefaultRegions: []string{"BUF"},
			RegionNames: map[string]string{"YYZ": "Toronto (Pearson)", "test": "Test network"}}})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("GET", "/v1/manifest.json", nil)
	r.SetBasicAuth("u", "p")
	w := do(h, r)
	var m manifest
	if err := json.Unmarshal(w.Body.Bytes(), &m); err != nil {
		t.Fatal(err, w.Body.String())
	}
	var got []string
	for _, f := range m.Files {
		got = append(got, f.Date+" "+f.Region+" "+f.Path)
	}
	want := []string{
		"2026-11-30 BUF messages/date=2026-11-30/region=BUF/day.parquet",
		"2026-11-30 YYZ messages/date=2026-11-30/region=YYZ/day.parquet",
		"2026-12-01 BUF messages/date=2026-12-01/region=BUF/14.parquet",
		"2026-12-01 QQQ messages/date=2026-12-01/region=QQQ/14.parquet",
		"2026-12-01 test messages/date=2026-12-01/region=test/14.parquet",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("files:\n%s", strings.Join(got, "\n"))
	}
	if len(m.DefaultRegions) != 1 || m.DefaultRegions[0] != "BUF" {
		t.Errorf("defaultRegions: %v", m.DefaultRegions)
	}

	// Airports are named from OurAirports, the configuration adds or
	// overrides names, and an unknown code has none.
	if p := m.Regions["BUF"]; p.City != "Buffalo" || p.Subdivision != "New York" || p.CountryCode != "US" {
		t.Errorf("BUF: %+v", p)
	}
	if p := m.Regions["YYZ"]; p.City != "Toronto (Pearson)" || p.Airport != "Toronto Pearson International Airport" {
		t.Errorf("YYZ: %+v", p)
	}
	if p := m.Regions["test"]; p.City != "Test network" {
		t.Errorf("test: %+v", p)
	}
	if p, ok := m.Regions["QQQ"]; ok {
		t.Errorf("QQQ: want no name, got %+v", p)
	}
}
