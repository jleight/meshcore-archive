package compact

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/jleight/meshcore-archive/internal/record"
)

func duckdbPath(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("DUCKDB"); p != "" {
		return p
	}
	p, err := exec.LookPath("duckdb")
	if err != nil {
		t.Skip("duckdb CLI not found; set DUCKDB to run")
	}
	return p
}

func writeSegment(t *testing.T, root, instance string, start time.Time, msgs []record.Message) {
	t.Helper()
	path := record.SegmentPath(root, start, instance)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	zw, _ := zstd.NewWriter(f)
	enc := json.NewEncoder(zw)
	for i := range msgs {
		if err := enc.Encode(&msgs[i]); err != nil {
			t.Fatal(err)
		}
	}
	zw.Close()
	f.Close()
}

func packet(at time.Time, broker, observer, raw, ts string) record.Message {
	return regionPacket(at, "BUF", broker, observer, raw, ts)
}

func regionPacket(at time.Time, region, broker, observer, raw, ts string) record.Message {
	p := `{"timestamp":"` + ts + `","hash":"H","origin":"obs","origin_id":"` + observer + `","raw":"` + raw + `","SNR":"1.5","RSSI":"-90","packet_type":"5"}`
	return record.Message{
		ReceivedAt: at.UTC().Format("2006-01-02T15:04:05.000000Z07:00"),
		Broker:     broker,
		Topic:      "meshcore/" + region + "/" + observer + "/packets",
		Payload:    &p,
	}
}

func query(t *testing.T, duckdb, sql string) string {
	t.Helper()
	out, err := exec.Command(duckdb, "-no-agent", "-csv", "-noheader", "-c", sql).CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %s", err, out)
	}
	return strings.TrimSpace(string(out))
}

// One message reaches replica a just before an hour boundary and replica b
// just after it, from two brokers, while an observer spams a second packet
// across the same boundary. Each must come out exactly once, in the hour it
// was first received.
func TestHourBoundary(t *testing.T) {
	duckdb := duckdbPath(t)
	dir := t.TempDir()
	raw, out := filepath.Join(dir, "raw"), filepath.Join(dir, "v1")

	h := time.Date(2026, 11, 29, 14, 0, 0, 0, time.UTC)
	before := h.Add(-150 * time.Millisecond)
	after := h.Add(150 * time.Millisecond)

	a := []record.Message{
		packet(before, "vernemq", "AA", "01", "2026-11-29T13:59:59.8Z"),
		packet(before, "vernemq", "BB", "02", "2026-11-29T13:59:59.80Z"),
	}
	b := []record.Message{
		packet(after, "other", "AA", "01", "2026-11-29T13:59:59.8Z"),
		// Same packet from the spamming observer, new timestamp each copy.
		packet(after, "vernemq", "BB", "02", "2026-11-29T14:00:00.1Z"),
		packet(after.Add(time.Second), "vernemq", "BB", "02", "2026-11-29T14:00:01.1Z"),
		// A genuinely later copy, outside the gap: a separate row.
		packet(h.Add(time.Minute), "vernemq", "BB", "02", "2026-11-29T14:01:00Z"),
	}
	writeSegment(t, raw, "a", before, a)
	writeSegment(t, raw, "b", after, b)

	o := Options{Raw: raw, Out: out, DuckDB: duckdb, Grace: 15 * time.Minute, Gap: 5 * time.Second, Threads: 1, Now: h.Add(3 * time.Hour)}
	if err := Run(context.Background(), o); err != nil {
		t.Fatal(err)
	}

	got := query(t, duckdb, `SELECT strftime(received_at AT TIME ZONE 'UTC', '%H:%M:%S.%g'), origin_id, copies, array_to_string(brokers, '+')
		FROM read_parquet('`+out+`/messages/*/*/*.parquet') ORDER BY received_at, origin_id`)
	want := strings.Join([]string{
		"13:59:59.850,AA,1,other+vernemq",
		"13:59:59.850,BB,3,vernemq",
		"14:01:00.000,BB,1,vernemq",
	}, "\n")
	if got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}

	// A second run finds nothing pending and changes nothing.
	if err := Run(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	if again := query(t, duckdb, `SELECT count(*) FROM read_parquet('`+out+`/messages/*/*/*.parquet')`); again != "3" {
		t.Fatalf("rerun left %s rows, want 3", again)
	}
}

// Packets from two regions over two hours come out as one file per region per
// hour, then one per region per day once the day is over. Re-running changes
// nothing, deleting the output rebuilds it from raw, and a rollup that died
// before deleting its hourly files doesn't count them twice.
func TestRegionsAndRollup(t *testing.T) {
	duckdb := duckdbPath(t)
	dir := t.TempDir()
	raw, out := filepath.Join(dir, "raw"), filepath.Join(dir, "v1")
	day := filepath.Join(out, "messages", "date=2026-11-29")

	h1 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	h2 := h1.Add(time.Hour)
	writeSegment(t, raw, "a", h1, []record.Message{
		regionPacket(h1.Add(time.Minute), "BUF", "b", "AA", "01", "2026-11-29T10:01:00Z"),
		regionPacket(h1.Add(time.Minute), "ROC", "b", "CC", "01", "2026-11-29T10:01:00Z"),
	})
	writeSegment(t, raw, "a", h2, []record.Message{
		regionPacket(h2.Add(time.Minute), "BUF", "b", "AA", "02", "2026-11-29T11:01:00Z"),
	})

	run := func(now time.Time) {
		t.Helper()
		o := Options{Raw: raw, Out: out, DuckDB: duckdb, Grace: 15 * time.Minute, Gap: 5 * time.Second, Threads: 1, Now: now}
		if err := Run(context.Background(), o); err != nil {
			t.Fatal(err)
		}
	}
	files := func() string {
		t.Helper()
		var got []string
		_ = filepath.Walk(day, func(p string, info os.FileInfo, err error) error {
			if err == nil && !info.IsDir() {
				rel, _ := filepath.Rel(day, p)
				got = append(got, rel)
			}
			return nil
		})
		return strings.Join(got, " ")
	}
	rows := func() string {
		t.Helper()
		return query(t, duckdb, `SELECT region, origin_id, raw FROM read_parquet('`+day+`/*/*.parquet') ORDER BY ALL`)
	}
	want := "BUF,AA,01\nBUF,AA,02\nROC,CC,01"

	// Mid-day: hourly files per region, and a marker per hour.
	run(h2.Add(2 * time.Hour))
	if got := files(); got != "10.done 11.done region=BUF/10.parquet region=BUF/11.parquet region=ROC/10.parquet" {
		t.Fatalf("mid-day files: %s", got)
	}
	if got := rows(); got != want {
		t.Fatalf("mid-day rows:\n%s", got)
	}

	// The next day: rolled up per region.
	next := time.Date(2026, 11, 30, 3, 0, 0, 0, time.UTC)
	run(next)
	rolled := "day.done region=BUF/day.parquet region=ROC/day.parquet"
	if got := files(); got != rolled {
		t.Fatalf("rolled-up files: %s", got)
	}
	if got := rows(); got != want {
		t.Fatalf("rolled-up rows:\n%s", got)
	}

	// Nothing is pending on a rerun.
	run(next)
	if got := files(); got != rolled {
		t.Fatalf("rerun files: %s", got)
	}

	// Deleting the output rebuilds it from the raw segments.
	if err := os.RemoveAll(filepath.Join(out, "messages")); err != nil {
		t.Fatal(err)
	}
	run(next)
	if got := files(); got != rolled {
		t.Fatalf("rebuilt files: %s", got)
	}
	if got := rows(); got != want {
		t.Fatalf("rebuilt rows:\n%s", got)
	}

	// A rollup that wrote BUF's day.parquet but died before deleting the
	// hourly files or writing the marker: the next run must not merge them in
	// again.
	if err := os.Remove(filepath.Join(day, "day.done")); err != nil {
		t.Fatal(err)
	}
	for _, hh := range []string{"10", "11"} {
		if err := os.WriteFile(filepath.Join(day, hh+".done"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	src, _ := os.ReadFile(filepath.Join(day, "region=BUF", "day.parquet"))
	if err := os.WriteFile(filepath.Join(day, "region=BUF", "10.parquet"), src, 0o644); err != nil {
		t.Fatal(err)
	}
	run(next)
	if got := files(); got != rolled {
		t.Fatalf("recovered files: %s", got)
	}
	if got := rows(); got != want {
		t.Fatalf("recovered rows:\n%s", got)
	}
}

func TestRenderRejectsMissingValues(t *testing.T) {
	if _, err := render("SELECT {{a}}, {{b}} TO {{out}}", map[string]string{"a": "1"}); err == nil {
		t.Fatal("want an error for {{b}}")
	}
	got, err := render("SELECT {{a}} TO {{out}}", map[string]string{"a": "1"})
	if err != nil || got != "SELECT 1 TO {{out}}" {
		t.Fatalf("got %q, %v", got, err)
	}
}
