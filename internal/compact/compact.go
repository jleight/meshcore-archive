// Package compact turns raw segments into deduplicated Parquet: one file per
// region per hour, rolled up into one file per region per day once the day is
// over.
//
//	messages/date=2026-11-30/region=BUF/14.parquet   an hour, until rollup
//	messages/date=2026-11-30/region=BUF/day.parquet  the day, after rollup
//	messages/date=2026-11-30/14.done                 hour 14 is compacted
//	messages/date=2026-11-30/day.done                the day is rolled up
//
// An hour writes a file for each region it has data for, so the markers, not
// the Parquet files, record what is done. Every run works out what is pending
// from them, so it catches up after missed runs and is safe to re-run after a
// failure. Deleting messages/ (or a day under it) redoes it from the raw
// segments still on disk.
package compact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/jleight/meshcore-archive/internal/record"
)

var logger = slog.New(slog.NewJSONHandler(os.Stderr, nil))

// Options configures a compaction run.
type Options struct {
	// Raw is the directory the recorders write segments under.
	Raw string
	// Out is the archive root. Parquet goes under Out/messages.
	Out string
	// DuckDB is the DuckDB CLI to run.
	DuckDB string

	// Grace is how long after an hour ends before it is compacted. It must
	// cover the segment interval, so the next hour's first segment is
	// finished: that segment holds the other copies of messages received
	// just before the boundary.
	Grace time.Duration
	// Gap is how close together two copies of a packet from the same
	// observer must arrive to be treated as one. See hour.sql.
	Gap time.Duration
	// RawRetention is how long raw segments are kept once their day is
	// compacted. Zero keeps them forever.
	RawRetention time.Duration

	MemoryLimit string
	Threads     int
	TempDir     string

	// Now is the current time. It is a field so tests can pin it.
	Now time.Time
}

// Run compacts every pending hour, then every pending day, then prunes raw
// segments past retention.
func Run(ctx context.Context, o Options) error {
	if o.Now.IsZero() {
		o.Now = time.Now()
	}
	o.Now = o.Now.UTC()

	hours, err := rawHours(o.Raw)
	if err != nil {
		return err
	}

	var errs []error
	for _, h := range hours {
		if pending, why := o.hourPending(h); !pending {
			if why != "" {
				logger.Debug("skipping hour", "hour", h, "reason", why)
			}
			continue
		}
		if err := o.compactHour(ctx, h); err != nil {
			// Keep going: one bad hour shouldn't hold up the rest. Its
			// day isn't rolled up while it is still pending.
			errs = append(errs, fmt.Errorf("hour %s: %w", h.Format(hourLayout), err))
		}
	}

	days, err := compactedDays(o.messagesDir())
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	for _, d := range days {
		if !o.dayPending(d, hours) {
			continue
		}
		if err := o.compactDay(ctx, d); err != nil {
			errs = append(errs, fmt.Errorf("day %s: %w", d.Format(dayLayout), err))
		}
	}

	if err := o.pruneRaw(); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

const (
	dayLayout  = "2006-01-02"
	hourLayout = "2006-01-02T15"
)

func (o Options) messagesDir() string { return filepath.Join(o.Out, "messages") }

func (o Options) dayDir(d time.Time) string {
	return filepath.Join(o.messagesDir(), "date="+d.Format(dayLayout))
}

// hourDone and dayDone mark an hour as compacted and a day as rolled up.
func (o Options) hourDone(h time.Time) string {
	return filepath.Join(o.dayDir(h), h.Format("15")+".done")
}

func (o Options) dayDone(d time.Time) string {
	return filepath.Join(o.dayDir(d), "day.done")
}

func (o Options) hourPending(h time.Time) (bool, string) {
	switch {
	case o.Now.Before(h.Add(time.Hour + o.Grace)):
		return false, "" // still being written
	case exists(o.dayDone(h)):
		// Never add an hour to a day that is already rolled up: the
		// rollup would count it twice. Backfills delete the day first.
		return false, "day already rolled up"
	case exists(o.hourDone(h)):
		return false, ""
	}
	return true, ""
}

// dayPending is true once a day is over, not yet rolled up, and every raw
// hour in it has been compacted.
func (o Options) dayPending(d time.Time, rawHours []time.Time) bool {
	if o.Now.Before(d.AddDate(0, 0, 1).Add(time.Hour+o.Grace)) || exists(o.dayDone(d)) {
		return false
	}
	for _, h := range rawHours {
		if sameDay(h, d) && !exists(o.hourDone(h)) {
			return false
		}
	}
	return true
}

func (o Options) compactHour(ctx context.Context, h time.Time) error {
	// Read the hours either side too. A copy of a message can land in the
	// neighbouring hour (two replicas straddling the boundary), and the SQL
	// keeps only the groups that start in this hour.
	var files []string
	for _, hh := range []time.Time{h.Add(-time.Hour), h, h.Add(time.Hour)} {
		f, err := segments(o.Raw, hh)
		if err != nil {
			return err
		}
		files = append(files, f...)
	}
	if len(files) == 0 {
		return nil
	}

	sql, err := render(hourSQL, map[string]string{
		"files":      sqlList(files),
		"hour_start": sqlString(h.Format(time.RFC3339)),
		"hour_end":   sqlString(h.Add(time.Hour).Format(time.RFC3339)),
		"gap":        sqlString(fmt.Sprintf("%d milliseconds", o.Gap.Milliseconds())),
	})
	if err != nil {
		return err
	}

	start := time.Now()
	regions, err := o.writeHour(ctx, sql, h)
	if err != nil {
		return err
	}
	if err := os.WriteFile(o.hourDone(h), nil, 0o644); err != nil {
		return err
	}
	logger.Info("compacted hour", "hour", h.Format(hourLayout), "segments", len(files), "regions", regions, "took", time.Since(start).Round(time.Millisecond).String())
	return nil
}

// writeHour runs the hour's SQL into a temporary directory, which DuckDB
// splits into region=<region>/ directories, then moves each region's file to
// region=<region>/HH.parquet. A rerun after a failure overwrites the same
// files, so a half-finished hour is harmless; it only counts as done once
// its marker is written.
func (o Options) writeHour(ctx context.Context, sql string, h time.Time) (int, error) {
	tmp := filepath.Join(o.dayDir(h), "."+h.Format("15")+".tmp")
	if err := os.RemoveAll(tmp); err != nil {
		return 0, err
	}
	if err := os.MkdirAll(o.dayDir(h), 0o755); err != nil {
		return 0, err
	}
	defer os.RemoveAll(tmp)

	if err := o.duckdb(ctx, o.settings()+strings.ReplaceAll(sql, "{{out}}", sqlString(tmp))); err != nil {
		return 0, err
	}

	dirs, err := filepath.Glob(filepath.Join(tmp, "region=*"))
	if err != nil {
		return 0, err
	}
	for _, dir := range dirs {
		written, err := filepath.Glob(filepath.Join(dir, "*.parquet"))
		if err != nil {
			return 0, err
		}
		if len(written) != 1 {
			return 0, fmt.Errorf("%s: want one Parquet file, DuckDB wrote %d", dir, len(written))
		}
		dest := filepath.Join(o.dayDir(h), filepath.Base(dir))
		if err := os.MkdirAll(dest, 0o755); err != nil {
			return 0, err
		}
		if err := os.Rename(written[0], filepath.Join(dest, h.Format("15")+".parquet")); err != nil {
			return 0, err
		}
	}
	return len(dirs), nil
}

// compactDay rolls each region's hourly files into its day.parquet, then
// marks the day done.
func (o Options) compactDay(ctx context.Context, d time.Time) error {
	dirs, err := filepath.Glob(filepath.Join(o.dayDir(d), "region=*"))
	if err != nil {
		return err
	}
	for _, dir := range dirs {
		hourly, err := filepath.Glob(filepath.Join(dir, "[0-2][0-9].parquet"))
		if err != nil {
			return err
		}
		if len(hourly) == 0 {
			continue
		}
		day := filepath.Join(dir, "day.parquet")
		// A region with both was rolled up by a run that failed before
		// deleting its hourly files: day.parquet already holds them.
		if !exists(day) {
			sql, err := render(daySQL, map[string]string{"files": sqlList(hourly)})
			if err != nil {
				return err
			}
			if err := o.writeParquet(ctx, sql, day); err != nil {
				return fmt.Errorf("%s: %w", filepath.Base(dir), err)
			}
		}
		for _, f := range hourly {
			if err := os.Remove(f); err != nil {
				return err
			}
		}
	}
	if err := os.WriteFile(o.dayDone(d), nil, 0o644); err != nil {
		return err
	}
	// The day marker covers every hour now.
	markers, _ := filepath.Glob(filepath.Join(o.dayDir(d), "[0-2][0-9].done"))
	for _, m := range markers {
		_ = os.Remove(m)
	}
	logger.Info("rolled up day", "day", d.Format(dayLayout), "regions", len(dirs))
	return nil
}

// writeParquet runs sql, which must COPY to {{out}}, into a temporary file and
// renames it over out, so readers never see a half-written file.
func (o Options) writeParquet(ctx context.Context, sql, out string) error {
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return err
	}
	tmp := out + ".tmp"
	_ = os.Remove(tmp)

	script := o.settings() + strings.ReplaceAll(sql, "{{out}}", sqlString(tmp))

	if err := o.duckdb(ctx, script); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, out)
}

// settings starts every DuckDB script.
func (o Options) settings() string {
	settings := fmt.Sprintf("SET TimeZone = 'UTC';\nSET preserve_insertion_order = false;\nSET threads = %d;\n", max(o.Threads, 1))
	if o.MemoryLimit != "" {
		settings += fmt.Sprintf("SET memory_limit = %s;\n", sqlString(o.MemoryLimit))
	}
	if o.TempDir != "" {
		settings += fmt.Sprintf("SET temp_directory = %s;\n", sqlString(o.TempDir))
	}
	return settings
}

func (o Options) duckdb(ctx context.Context, script string) error {
	cmd := exec.CommandContext(ctx, o.DuckDB, "-bail", "-batch", ":memory:")
	cmd.Stdin = strings.NewReader(script)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("duckdb: %w: %s", err, strings.TrimSpace(out.String()))
	}
	return nil
}

// pruneRaw deletes raw days past retention, but only once they are rolled up.
func (o Options) pruneRaw() error {
	if o.RawRetention <= 0 {
		return nil
	}
	cutoff := o.Now.Add(-o.RawRetention)

	dirs, err := filepath.Glob(filepath.Join(o.Raw, "date=*"))
	if err != nil {
		return err
	}
	for _, dir := range dirs {
		d, err := time.Parse(dayLayout, strings.TrimPrefix(filepath.Base(dir), "date="))
		if err != nil || !d.AddDate(0, 0, 1).Before(cutoff) {
			continue
		}
		if !exists(o.dayDone(d)) {
			logger.Warn("raw day past retention is not rolled up, keeping it", "day", d.Format(dayLayout))
			continue
		}
		if err := os.RemoveAll(dir); err != nil {
			return err
		}
		logger.Info("pruned raw day", "day", d.Format(dayLayout))
	}
	return nil
}

// rawHours lists the hours that have at least one finished segment.
func rawHours(root string) ([]time.Time, error) {
	dirs, err := filepath.Glob(filepath.Join(root, "date=*", "hour=*"))
	if err != nil {
		return nil, err
	}
	var hours []time.Time
	for _, dir := range dirs {
		day := strings.TrimPrefix(filepath.Base(filepath.Dir(dir)), "date=")
		hour := strings.TrimPrefix(filepath.Base(dir), "hour=")
		h, err := time.Parse(hourLayout, day+"T"+hour)
		if err != nil {
			continue
		}
		if f, err := segments(root, h); err == nil && len(f) > 0 {
			hours = append(hours, h)
		}
	}
	sort.Slice(hours, func(i, j int) bool { return hours[i].Before(hours[j]) })
	return hours, nil
}

// segments lists the finished segments for hour h. Partial segments, left by a
// recorder that died mid-write, are skipped: they end in a torn zstd frame.
func segments(root string, h time.Time) ([]string, error) {
	dir := filepath.Join(root, "date="+h.Format(dayLayout), "hour="+h.Format("15"))
	files, err := filepath.Glob(filepath.Join(dir, "*"+record.SegmentExt))
	sort.Strings(files)
	return files, err
}

// compactedDays lists the days with compacted hours waiting to be rolled up.
func compactedDays(root string) ([]time.Time, error) {
	markers, err := filepath.Glob(filepath.Join(root, "date=*", "[0-2][0-9].done"))
	if err != nil {
		return nil, err
	}
	seen := map[time.Time]bool{}
	var days []time.Time
	for _, f := range markers {
		d, err := time.Parse(dayLayout, strings.TrimPrefix(filepath.Base(filepath.Dir(f)), "date="))
		if err == nil && !seen[d] {
			seen[d] = true
			days = append(days, d)
		}
	}
	sort.Slice(days, func(i, j int) bool { return days[i].Before(days[j]) })
	return days, nil
}

func sameDay(a, b time.Time) bool {
	return a.Format(dayLayout) == b.Format(dayLayout)
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func sqlString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func sqlList(items []string) string {
	quoted := make([]string, len(items))
	for i, s := range items {
		quoted[i] = sqlString(s)
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}
