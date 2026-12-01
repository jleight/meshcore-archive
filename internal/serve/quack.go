package serve

// Quack runs queries for the web page on the server instead of in the
// browser: a DuckDB process serves the archive's views over Quack, DuckDB's
// client-server protocol, and the server proxies POST /quack to it behind its
// own login. The browser, still running DuckDB-Wasm, sends SQL and gets back
// results, rather than fetching Parquet. DuckDB CLI users and agents keep
// reading the Parquet over HTTP.
//
// Quack is beta in DuckDB 2.0, so this is opt-in (serve -quack), and the page
// falls back to reading Parquet itself when /quack.json isn't there.

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jleight/meshcore-archive/internal/config"
	archivesql "github.com/jleight/meshcore-archive/sql"
)

// QuackOptions configures the Quack server.
type QuackOptions struct {
	// DuckDB is the DuckDB CLI to run. It must be 2.0 or later, with the
	// quack and httpfs extensions installed (see the Dockerfile).
	DuckDB string
	// Dir is the archive root, holding messages/. The DuckDB process can
	// read nothing else.
	Dir string
	// Port is the localhost port DuckDB listens on. Only the proxy uses it.
	Port int
	// ExtensionDir is where the extensions are installed. Empty means
	// DuckDB's default (~/.duckdb/extensions).
	ExtensionDir string
	// MemoryLimit and Threads bound what queries can use.
	MemoryLimit string
	Threads     int
	// MaxConnections caps concurrent Quack connections.
	MaxConnections int
	// Archive is used for the views, as for the page and setup.sql.
	Archive *config.Archive
}

// Quack supervises the DuckDB process and proxies to it.
type Quack struct {
	o     QuackOptions
	token string
	proxy *httputil.ReverseProxy
	ready atomic.Bool
}

// NewQuack prepares a Quack server; Run starts it.
func NewQuack(o QuackOptions) (*Quack, error) {
	if o.Port == 0 {
		o.Port = 9494
	}
	if o.Archive == nil {
		o.Archive = config.DefaultArchive()
	}
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	q := &Quack{o: o, token: hex.EncodeToString(b)}

	// Quack binds "localhost", which may be IPv6 only, so dial it by name.
	target := &url.URL{Scheme: "http", Host: net.JoinHostPort("localhost", fmt.Sprint(o.Port))}
	q.proxy = &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			// The viewer's login belongs to this server, not DuckDB.
			r.Out.Header.Del("Authorization")
			r.Out.Header.Del("Cookie")
		},
		// Quack streams large results in batches: pass them on as they come.
		FlushInterval: -1,
		ModifyResponse: func(resp *http.Response) error {
			// Quack allows any origin. The page is same-origin, and nothing
			// else should be able to use a viewer's login.
			resp.Header.Del("Access-Control-Allow-Origin")
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			logger.Warn("quack proxy", "error", err.Error())
			http.Error(w, "the query server is unavailable", http.StatusBadGateway)
		},
	}
	return q, nil
}

// Script is the SQL that sets up the DuckDB process: the archive's views over
// the local Parquet, a read-only authorization check, and a locked-down
// configuration, then the Quack server itself.
func (q *Quack) Script() string {
	o := q.o
	glob := filepath.Join(o.Dir, "messages", "date=*", "region=*", "*.parquet")
	views := strings.ReplaceAll(archivesql.Views(o.Archive), "getvariable('meshcore_files')", sqlQuote(glob))
	allowed := strings.TrimRight(o.Dir, "/") + "/"

	var b strings.Builder
	if o.ExtensionDir != "" {
		fmt.Fprintf(&b, "SET extension_directories = [%s];\n", sqlQuote(o.ExtensionDir))
	}
	b.WriteString(`LOAD quack;
-- The Quack server needs httpfs's crypto module, even with no TLS.
LOAD httpfs;
`)
	b.WriteString(views)
	b.WriteString(`

-- Clients may only read. A query must start like a read, and may not mention
-- a statement or function that writes, changes state, or reaches outside
-- (Quack's own functions, environment variables). The authorization hook only
-- sees the query text, so this errs on the side of refusing: a string literal
-- containing, say, the word "create" is refused too.
CREATE MACRO meshcore_read_only(sid, query) AS
    regexp_full_match(query, '(?is)\s*(\(|(select|from|with|values|explain|describe|show|summarize|pivot|unpivot)\b).*')
    AND NOT regexp_matches(query, '(?i)\b(copy|insert|update|delete|merge|upsert|create|drop|alter|attach|detach|install|load|force|set|reset|pragma|call|export|import|checkpoint|vacuum|use|truncate|begin|commit|rollback|abort|prepare|execute|deallocate)\b|quack_|getenv');
SET GLOBAL quack_authorization_function = 'meshcore_read_only';
`)
	fmt.Fprintf(&b, `
SET allow_persistent_secrets = false;
SET parquet_metadata_cache = true;
SET memory_limit = %s;
SET threads = %d;
SET quack_server_max_connections = %d;
-- Nothing but the archive is reachable: no other files, no network.
SET allowed_directories = [%s];
SET enable_external_access = false;
SET autoinstall_known_extensions = false;
SET autoload_known_extensions = false;
SET lock_configuration = true;

-- Only the address: the token never reaches the logs.
SELECT listen_url FROM quack_serve(%s, token = %s);
`, sqlQuote(orDefault(o.MemoryLimit, "1GB")), max(o.Threads, 1), max(o.MaxConnections, 1),
		sqlQuote(allowed), sqlQuote(fmt.Sprintf("quack:localhost:%d", o.Port)), sqlQuote(q.token))
	return b.String()
}

// Run starts DuckDB and restarts it if it exits, until ctx is done.
func (q *Quack) Run(ctx context.Context) {
	backoff := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err := q.runOnce(ctx)
		q.ready.Store(false)
		if ctx.Err() != nil {
			return
		}
		logger.Warn("quack server exited", "error", fmt.Sprint(err), "after", time.Since(start).Round(time.Second).String())
		if time.Since(start) > time.Minute {
			backoff = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Minute)
	}
}

func (q *Quack) runOnce(ctx context.Context) error {
	// -batch reads the script from stdin; keeping stdin open keeps DuckDB,
	// and with it the Quack server, running. -bail exits on a failed setup.
	cmd := exec.CommandContext(ctx, q.o.DuckDB, "-batch", "-bail", ":memory:")
	// The CLI changes its output when it thinks an AI agent is driving it.
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "AI_AGENT=") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		return err
	}
	defer stdin.Close()
	if _, err := io.WriteString(stdin, q.Script()); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return err
	}

	go q.waitReady(ctx)
	sc := bufio.NewScanner(out)
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); line != "" && !strings.Contains(line, q.token) {
			logger.Info("quack", "output", line)
		}
	}
	return cmd.Wait()
}

// waitReady marks the server ready once its port accepts connections.
func (q *Quack) waitReady(ctx context.Context) {
	addr := net.JoinHostPort("localhost", fmt.Sprint(q.o.Port))
	for i := 0; i < 600 && ctx.Err() == nil; i++ {
		if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
			c.Close()
			q.ready.Store(true)
			logger.Info("quack server ready", "port", q.o.Port)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ServeHTTP proxies a Quack request to DuckDB. The caller has already
// checked the viewer's login.
func (q *Quack) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !q.ready.Load() {
		http.Error(w, "the query server is starting", http.StatusServiceUnavailable)
		return
	}
	q.proxy.ServeHTTP(w, r)
}

// config is what the page needs to connect: the token travels inside Quack's
// own messages, so it can't be added by the proxy.
func (q *Quack) config(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	fmt.Fprintf(w, `{"token":%q,"ready":%t}`+"\n", q.token, q.ready.Load())
}

func sqlQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func orDefault(s, d string) string {
	if s == "" {
		return d
	}
	return s
}
