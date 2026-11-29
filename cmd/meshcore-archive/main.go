// Command meshcore-archive records MeshCore observer traffic from MQTT brokers
// and compacts it into deduplicated Parquet.
//
//	meshcore-archive record  -config recorder.yaml
//	meshcore-archive compact -raw /data/raw -out /data/v1
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jleight/meshcore-archive/internal/compact"
	"github.com/jleight/meshcore-archive/internal/config"
	"github.com/jleight/meshcore-archive/internal/record"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "record":
		err = runRecord(ctx, os.Args[2:])
	case "compact":
		err = runCompact(ctx, os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: meshcore-archive record|compact [flags]")
	os.Exit(2)
}

func runRecord(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("record", flag.ExitOnError)
	path := fs.String("config", "/etc/meshcore-archive/recorder.yaml", "recorder configuration file")
	_ = fs.Parse(args)

	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	return record.Run(ctx, cfg)
}

func runCompact(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("compact", flag.ExitOnError)
	o := compact.Options{}
	fs.StringVar(&o.Raw, "raw", "/data/raw", "directory the recorders write segments under")
	fs.StringVar(&o.Out, "out", "/data/v1", "archive root; Parquet goes under <out>/messages")
	fs.StringVar(&o.DuckDB, "duckdb", "duckdb", "DuckDB CLI")
	fs.DurationVar(&o.Grace, "grace", 15*time.Minute, "wait this long after an hour ends before compacting it; must exceed the segment interval")
	fs.DurationVar(&o.Gap, "gap", 5*time.Second, "merge copies of a packet from one observer that arrive this close together")
	fs.DurationVar(&o.RawRetention, "raw-retention", 14*24*time.Hour, "keep raw segments this long after their day is rolled up (0 keeps them forever)")
	fs.StringVar(&o.MemoryLimit, "memory-limit", "", "DuckDB memory_limit, e.g. 512MB")
	fs.IntVar(&o.Threads, "threads", 2, "DuckDB threads")
	fs.StringVar(&o.TempDir, "temp-dir", os.TempDir(), "DuckDB spill directory")
	now := fs.String("now", "", "pretend it is this RFC 3339 time, for backfills and testing")
	_ = fs.Parse(args)

	if *now != "" {
		t, err := time.Parse(time.RFC3339, *now)
		if err != nil {
			return fmt.Errorf("-now: %w", err)
		}
		o.Now = t
	}
	return compact.Run(ctx, o)
}
