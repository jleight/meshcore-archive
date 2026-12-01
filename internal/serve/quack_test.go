package serve

import (
	"context"
	"net"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jleight/meshcore-archive/internal/config"
)

// The script locks DuckDB down before serving, and only reveals the token to
// quack_serve.
func TestQuackScript(t *testing.T) {
	q, err := NewQuack(QuackOptions{Dir: "/data/v1", Port: 9999, ExtensionDir: "/ext"})
	if err != nil {
		t.Fatal(err)
	}
	s := q.Script()
	order := []string{
		"SET extension_directories = ['/ext'];",
		"LOAD quack;",
		"read_parquet('/data/v1/messages/date=*/region=*/*.parquet'",
		"SET GLOBAL quack_authorization_function = 'meshcore_read_only';",
		"SET allowed_directories = ['/data/v1/'];",
		"SET enable_external_access = false;",
		"SET lock_configuration = true;",
		"FROM quack_serve('quack:localhost:9999', token = '" + q.token + "');",
	}
	at := 0
	for _, want := range order {
		i := strings.Index(s[at:], want)
		if i < 0 {
			t.Fatalf("missing, or out of order: %s", want)
		}
		at += i + len(want)
	}
	if strings.Count(s, q.token) != 1 {
		t.Errorf("token appears %d times", strings.Count(s, q.token))
	}
	if strings.Contains(s, "getvariable('meshcore_files')") {
		t.Error("views still read a variable, which a Quack client's connection wouldn't have")
	}
}

// A real DuckDB Quack server behind the proxy: logged-in clients can read,
// can't write or escape, and nobody gets in without a login.
func TestQuackServer(t *testing.T) {
	duckdb := quackDuckDB(t)
	dir := t.TempDir()
	day := filepath.Join(dir, "messages", "date=2026-11-29", "region=BUF")
	if err := os.MkdirAll(day, 0o755); err != nil {
		t.Fatal(err)
	}
	// One packet, in the archive's v1 schema.
	run(t, duckdb, `COPY (SELECT TIMESTAMPTZ '2026-11-29 20:00:00Z' AS received_at, NULL::TIMESTAMPTZ AS event_at,
		'BUF' AS region, 'AA' AS origin_id, 'obs' AS origin, 'packets' AS kind, 'meshcore/BUF/AA/packets' AS topic,
		['b'] AS brokers, 1 AS copies, false AS retained, 'H' AS packet_hash, 0::UTINYINT AS packet_type, 'F' AS route,
		0::USMALLINT AS len, 0::USMALLINT AS payload_len, '1501AB00' AS raw, 1.5 AS snr, -90::SMALLINT AS rssi,
		NULL::SMALLINT AS score, 'rx' AS direction, '{"timestamp":"2026-11-29T20:00:00Z"}' AS payload, NULL::VARCHAR AS payload_b64)
		TO '`+filepath.Join(day, "day.parquet")+`' (FORMAT parquet)`)

	port := freePort(t)
	q, err := NewQuack(QuackOptions{DuckDB: duckdb, Dir: dir, Port: port, Archive: &config.Archive{TimeZone: "UTC"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go q.Run(ctx)
	deadline := time.Now().Add(30 * time.Second)
	for !q.ready.Load() {
		if time.Now().After(deadline) {
			t.Fatal("quack server never became ready")
		}
		time.Sleep(100 * time.Millisecond)
	}

	h, err := Handler(Options{Dir: dir, PublicURL: "http://unused", Users: map[string]string{"u": "p"}, Quack: q})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	uri := "quack:" + host

	query := func(sql string, login bool) string {
		t.Helper()
		secret := "CREATE SECRET (TYPE quack, TOKEN '" + q.token + "', SCOPE '" + uri + "'"
		if login {
			secret += ", EXTRA_HTTP_HEADERS MAP {'Authorization': 'Basic ' || to_base64(encode('u:p'))}"
		}
		secret += ");"
		out, _ := exec.Command(duckdb, "-csv", "-noheader", "-c",
			"LOAD quack; "+secret+" SELECT * FROM quack_query('"+uri+"', $q$"+sql+"$q$);").CombinedOutput()
		// Drop the CREATE SECRET result line.
		return strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(string(out)), "true"))
	}

	if got := query("SELECT count(*), any_value(route) FROM packets", true); got != "1,flood" {
		t.Errorf("read: %q", got)
	}
	for _, sql := range []string{
		"CREATE TABLE junk AS SELECT 1",
		"WITH x AS (SELECT 1) INSERT INTO junk SELECT * FROM x",
		"COPY (SELECT 1) TO '" + filepath.Join(dir, "x.csv") + "'",
		"DROP VIEW packets",
		"SELECT * FROM quack_serve('quack:localhost:1', token = 'abcdef')",
		"SELECT getenv('HOME')",
	} {
		if got := query(sql, true); !strings.Contains(got, "Authorization failed") {
			t.Errorf("%s: want refused, got %q", sql, got)
		}
	}
	if got := query("SELECT * FROM read_csv('/etc/passwd')", true); !strings.Contains(got, "disabled by configuration") {
		t.Errorf("reading outside the archive: %q", got)
	}
	if got := query("SELECT count(*) FROM packets", false); !strings.Contains(got, "Unauthorized") {
		t.Errorf("no login: %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "x.csv")); err == nil {
		t.Error("a client wrote a file into the archive")
	}

	// The proxy hides Quack's allow-any-origin header.
	resp, err := srv.Client().Post(srv.URL+"/quack", "application/octet-stream", strings.NewReader(""))
	if err == nil {
		if v := resp.Header.Get("Access-Control-Allow-Origin"); v != "" {
			t.Errorf("Access-Control-Allow-Origin leaked: %q", v)
		}
		resp.Body.Close()
	}
}

// quackDuckDB is a DuckDB CLI that can load quack, or skips the test.
func quackDuckDB(t *testing.T) string {
	t.Helper()
	p := os.Getenv("DUCKDB")
	if p == "" {
		var err error
		if p, err = exec.LookPath("duckdb"); err != nil {
			t.Skip("duckdb CLI not found; set DUCKDB to run")
		}
	}
	if out, err := exec.Command(p, "-c", "LOAD quack; LOAD httpfs;").CombinedOutput(); err != nil {
		t.Skipf("duckdb can't load quack and httpfs (needs 2.0+ with both installed): %s", out)
	}
	return p
}

func run(t *testing.T, duckdb, sql string) {
	t.Helper()
	if out, err := exec.Command(duckdb, "-c", sql).CombinedOutput(); err != nil {
		t.Fatalf("%s: %s", err, out)
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	u, _ := url.Parse("http://" + l.Addr().String())
	p, _ := net.LookupPort("tcp", u.Port())
	return p
}
