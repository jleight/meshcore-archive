// Package compact turns raw segments into deduplicated Parquet: one file per
// hour, rolled up into one file per day once the day is over.
//
// Every run works out what is pending from what is on disk, so it catches up
// after missed runs and is safe to re-run after a failure.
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

	days, err := hourlyDays(o.messagesDir())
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

func (o Options) hourFile(h time.Time) string {
	return filepath.Join(o.dayDir(h), h.Format("15")+".parquet")
}

func (o Options) dayFile(d time.Time) string {
	return filepath.Join(o.dayDir(d), "day.parquet")
}

func (o Options) hourPending(h time.Time) (bool, string) {
	switch {
	case o.Now.Before(h.Add(time.Hour + o.Grace)):
		return false, "" // still being written
	case exists(o.dayFile(h)):
		// Never add an hour to a day that is already rolled up: the
		// rollup would count it twice. Backfills delete day.parquet first.
		return false, "day already rolled up"
	case exists(o.hourFile(h)):
		return false, ""
	}
	return true, ""
}

// dayPending is true once a day is over and every raw hour in it has been
// compacted.
func (o Options) dayPending(d time.Time, rawHours []time.Time) bool {
	if o.Now.Before(d.AddDate(0, 0, 1).Add(time.Hour + o.Grace)) {
		return false
	}
	for _, h := range rawHours {
		if sameDay(h, d) && !exists(o.hourFile(h)) && !exists(o.dayFile(d)) {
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

	out := o.hourFile(h)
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
	if err := o.writeParquet(ctx, sql, out); err != nil {
		return err
	}
	logger.Info("compacted hour", "hour", h.Format(hourLayout), "segments", len(files), "out", out, "took", time.Since(start).Round(time.Millisecond).String())
	return nil
}

func (o Options) compactDay(ctx context.Context, d time.Time) error {
	hourly, err := filepath.Glob(filepath.Join(o.dayDir(d), "[0-2][0-9].parquet"))
	if err != nil || len(hourly) == 0 {
		return err
	}
	inputs := hourly
	if exists(o.dayFile(d)) {
		inputs = append([]string{o.dayFile(d)}, hourly...)
	}

	sql, err := render(daySQL, map[string]string{"files": sqlList(inputs)})
	if err != nil {
		return err
	}
	if err := o.writeParquet(ctx, sql, o.dayFile(d)); err != nil {
		return err
	}

	// The rollup is in place, so the hourly files are now duplicates.
	for _, f := range hourly {
		if err := os.Remove(f); err != nil {
			return err
		}
	}
	logger.Info("rolled up day", "day", d.Format(dayLayout), "hours", len(hourly))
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

	settings := fmt.Sprintf("SET TimeZone = 'UTC';\nSET preserve_insertion_order = false;\nSET threads = %d;\n", max(o.Threads, 1))
	if o.MemoryLimit != "" {
		settings += fmt.Sprintf("SET memory_limit = %s;\n", sqlString(o.MemoryLimit))
	}
	if o.TempDir != "" {
		settings += fmt.Sprintf("SET temp_directory = %s;\n", sqlString(o.TempDir))
	}
	script := settings + strings.ReplaceAll(sql, "{{out}}", sqlString(tmp))

	if err := o.duckdb(ctx, script); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, out)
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
		if !exists(o.dayFile(d)) {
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

// hourlyDays lists the days that have hourly files waiting to be rolled up.
func hourlyDays(root string) ([]time.Time, error) {
	files, err := filepath.Glob(filepath.Join(root, "date=*", "[0-2][0-9].parquet"))
	if err != nil {
		return nil, err
	}
	seen := map[time.Time]bool{}
	var days []time.Time
	for _, f := range files {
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
