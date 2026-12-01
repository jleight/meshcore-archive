// Package serve publishes the archive over HTTP: the Parquet files, a live
// manifest of them, a setup script that defines the views, and a web page
// that queries them in the browser with DuckDB-Wasm. Everything but /healthz
// and /login needs a user: HTTP basic auth, or a session cookie from logging
// in (see session.go).
package serve

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"text/template"
	"time"

	"github.com/jleight/meshcore-archive/internal/config"
	"github.com/jleight/meshcore-archive/internal/iata"
	archivesql "github.com/jleight/meshcore-archive/sql"
)

var logger = slog.New(slog.NewJSONHandler(os.Stderr, nil))

//go:embed web
var webFS embed.FS

// Options configures the server.
type Options struct {
	// Dir is the archive root, holding messages/.
	Dir string
	// PublicURL is the externally visible base URL, used for the absolute
	// file URLs in the manifest and the instructions on the page.
	PublicURL string
	// Users maps username to password.
	Users map[string]string
	// Archive describes the mesh, for the views and docs. Nil means the
	// defaults.
	Archive *config.Archive
	// SessionTTL is how long a browser stays logged in. Defaults to 30 days.
	SessionTTL time.Duration
	// Quack, if set, runs the page's queries on the server (see quack.go).
	Quack *Quack
}

// LoadUsers reads a JSON object of username to password.
func LoadUsers(path string) (map[string]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var users map[string]string
	if err := json.Unmarshal(b, &users); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if len(users) == 0 {
		return nil, errors.New("no users configured")
	}
	return users, nil
}

// Handler returns the server's routes.
func Handler(o Options) (http.Handler, error) {
	o.PublicURL = strings.TrimRight(o.PublicURL, "/")
	if o.Archive == nil {
		o.Archive = config.DefaultArchive()
	}
	if o.SessionTTL <= 0 {
		o.SessionTTL = 30 * 24 * time.Hour
	}
	views := []byte(archivesql.Views(o.Archive))

	web, err := fs.Sub(webFS, "web")
	if err != nil {
		return nil, err
	}
	docs, err := template.ParseFS(web, "llms.txt")
	if err != nil {
		return nil, err
	}

	s := &server{o: o, docs: docs}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/manifest.json", s.manifest)
	mux.HandleFunc("GET /setup.sql", s.setup)
	mux.HandleFunc("GET /views.sql", func(w http.ResponseWriter, r *http.Request) {
		serveText(w, r, "text/plain; charset=utf-8", started, views)
	})
	mux.HandleFunc("GET /llms.txt", s.llms)
	mux.Handle("GET /v1/", http.StripPrefix("/v1/", parquetOnly(http.FileServer(http.Dir(o.Dir)))))
	mux.Handle("GET /", noCache(http.FileServerFS(web)))
	if o.Quack != nil {
		// Quack clients always POST to /quack at the root of the host.
		mux.Handle("POST /quack", o.Quack)
		mux.HandleFunc("GET /quack.json", o.Quack.config)
	}

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	root.HandleFunc("GET /login", s.loginForm)
	root.HandleFunc("POST /login", s.login)
	root.HandleFunc("POST /logout", s.logout)
	root.Handle("/", s.auth(mux))
	return logRequests(root), nil
}

type server struct {
	o    Options
	docs *template.Template
}

// file is one entry in the manifest.
type file struct {
	URL    string `json:"url"`
	Path   string `json:"path"`
	Date   string `json:"date"`
	Region string `json:"region"`
	Bytes  int64  `json:"bytes"`
}

// manifest has no generation timestamp on purpose: DuckDB issues a HEAD then a
// GET and rejects a body whose size changed in between.
type manifest struct {
	Schema string `json:"schema"`
	// DefaultRegions are the regions the dashboard shows until a viewer
	// picks their own. Empty means all of them.
	DefaultRegions []string `json:"defaultRegions"`
	// Regions names the regions with data, where a name is known.
	Regions map[string]iata.Place `json:"regions"`
	Files   []file                `json:"files"`
}

// files lists the finished Parquet files, day rollups and the current day's
// hourly files, and the newest modification time among them. Files being
// written end in .tmp and are skipped.
func (s *server) files() ([]file, time.Time, error) {
	paths, err := filepath.Glob(filepath.Join(s.o.Dir, "messages", "date=*", "region=*", "*.parquet"))
	if err != nil {
		return nil, time.Time{}, err
	}
	sort.Strings(paths)
	var newest time.Time
	files := make([]file, 0, len(paths))
	for _, p := range paths {
		st, err := os.Stat(p)
		if err != nil {
			continue // rolled up and deleted since the glob
		}
		if st.ModTime().After(newest) {
			newest = st.ModTime()
		}
		rel, _ := filepath.Rel(s.o.Dir, p)
		rel = filepath.ToSlash(rel)
		region := strings.TrimPrefix(filepath.Base(filepath.Dir(p)), "region=")
		if r, err := url.PathUnescape(region); err == nil {
			region = r
		}
		files = append(files, file{
			URL:    s.o.PublicURL + "/v1/" + rel,
			Path:   rel,
			Date:   strings.TrimPrefix(filepath.Base(filepath.Dir(filepath.Dir(p))), "date="),
			Region: region,
			Bytes:  st.Size(),
		})
	}
	return files, newest, nil
}

func (s *server) manifest(w http.ResponseWriter, r *http.Request) {
	files, newest, err := s.files()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defaults := s.o.Archive.DefaultRegions
	if defaults == nil {
		defaults = []string{}
	}
	b, err := json.MarshalIndent(manifest{Schema: "v1", DefaultRegions: defaults, Regions: s.regionNames(files), Files: files}, "", "  ")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	serveText(w, r, "application/json", newest, append(b, '\n'))
}

// regionNames names each region with files: from the configuration if it
// names it, otherwise as the airport whose IATA code it is.
func (s *server) regionNames(files []file) map[string]iata.Place {
	names := map[string]iata.Place{}
	for _, f := range files {
		if _, done := names[f.Region]; done {
			continue
		}
		p, ok := iata.Lookup(f.Region)
		if name := s.o.Archive.RegionNames[f.Region]; name != "" {
			p.City, ok = name, true
		}
		if ok {
			names[f.Region] = p
		}
	}
	return names
}

// serveText serves generated content through http.ServeContent, so HEAD,
// range requests and conditional GETs behave like they do for a file. DuckDB
// relies on all three.
func serveText(w http.ResponseWriter, r *http.Request, contentType string, modTime time.Time, body []byte) {
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "no-cache")
	http.ServeContent(w, r, "", modTime, bytes.NewReader(body))
}

// setupSQL is what clients run to get the views. It reads the manifest itself,
// so it never goes stale, and works the same in the CLI and in DuckDB-Wasm.
func (s *server) setupSQL() string {
	return fmt.Sprintf(`-- MeshCore archive views. With the DuckDB CLI, first create a secret with
-- your credentials, so DuckDB can fetch the files:
--
--   CREATE SECRET meshcore (TYPE http, SCOPE '%[1]s',
--     EXTRA_HTTP_HEADERS MAP {'Authorization': 'Basic ' || to_base64(encode('user:password'))});
--
-- Then run this script. Docs: %[1]s/llms.txt

SET VARIABLE meshcore_files = (
    SELECT [f.url FOR f IN files]
    FROM read_json('%[1]s/v1/manifest.json')
);

%[2]s`, s.o.PublicURL, archivesql.Views(s.o.Archive))
}

func (s *server) setup(w http.ResponseWriter, r *http.Request) {
	serveText(w, r, "text/plain; charset=utf-8", started, []byte(s.setupSQL()))
}

func (s *server) llms(w http.ResponseWriter, r *http.Request) {
	var b bytes.Buffer
	if err := s.docs.Execute(&b, map[string]any{
		"URL":      s.o.PublicURL,
		"Setup":    s.setupSQL(),
		"Archive":  s.o.Archive,
		"Channels": s.o.Archive.ChannelNames(),
	}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	serveText(w, r, "text/markdown; charset=utf-8", started, b.Bytes())
}

// started stands in for the modification time of content generated from the
// embedded files, which only change with a new build.
var started = time.Now()

func (s *server) valid(user, pass string) bool {
	want, ok := s.o.Users[user]
	if !ok {
		// Compare anyway, so a bad username costs the same as a bad password.
		want = "\x00"
	}
	a, b := sha256.Sum256([]byte(pass)), sha256.Sum256([]byte(want))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1 && ok
}

// parquetOnly limits /v1/ to directories and Parquet files, so a stray
// temporary file is never served. Directory listings stay on: they are how a
// person or an agent finds their way around.
func parquetOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if p != "" && !strings.HasSuffix(p, "/") && !strings.HasSuffix(p, ".parquet") {
			http.NotFound(w, r)
			return
		}
		// Hourly files are replaced by day rollups, so let clients cache
		// briefly and revalidate.
		w.Header().Set("Cache-Control", "private, max-age=300")
		next.ServeHTTP(w, r)
	})
}

func noCache(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		next.ServeHTTP(w, r)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(b)
	w.bytes += n
	return n, err
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		r, user := withUserSlot(r)
		next.ServeHTTP(sw, r)
		logger.Info("request", "method", r.Method, "path", r.URL.Path, "status", sw.status, "bytes", sw.bytes,
			"user", *user, "took", time.Since(start).Round(time.Millisecond).String())
	})
}
