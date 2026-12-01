// Command meshcore-archive records MeshCore observer traffic from MQTT brokers
// and compacts it into deduplicated Parquet.
//
//	meshcore-archive record  -config recorder.yaml
//	meshcore-archive compact -raw /data/raw -out /data/v1
//	meshcore-archive serve   -dir /data/v1 -users users.json -public-url https://… [-config archive.yaml]
//	meshcore-archive sql     -dir /path/to/v1 [-config archive.yaml] > setup.sql
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/jleight/meshcore-archive/internal/compact"
	"github.com/jleight/meshcore-archive/internal/config"
	"github.com/jleight/meshcore-archive/internal/record"
	"github.com/jleight/meshcore-archive/internal/serve"
	archivesql "github.com/jleight/meshcore-archive/sql"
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
	case "serve":
		err = runServe(ctx, os.Args[2:])
	case "sql":
		err = runSQL(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: meshcore-archive record|compact|serve|sql [flags]")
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

func runServe(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	o := serve.Options{}
	fs.StringVar(&o.Dir, "dir", "/data/v1", "archive root, holding messages/")
	fs.StringVar(&o.PublicURL, "public-url", "", "externally visible base URL, e.g. https://archive.example.com")
	users := fs.String("users", "/etc/meshcore-archive/users.json", "JSON object of username to password")
	addr := fs.String("addr", ":8080", "listen address")
	cfg := fs.String("config", "", "archive configuration file (time zones, channels); optional")
	fs.DurationVar(&o.SessionTTL, "session-ttl", 30*24*time.Hour, "how long a browser stays logged in")
	quack := fs.Bool("quack", false, "run the web page's queries on the server over Quack (beta; needs DuckDB 2.0 with the quack and httpfs extensions)")
	qo := serve.QuackOptions{}
	fs.StringVar(&qo.DuckDB, "duckdb", "duckdb", "DuckDB CLI, for -quack")
	fs.IntVar(&qo.Port, "quack-port", 9494, "localhost port for the Quack server, for -quack")
	fs.StringVar(&qo.ExtensionDir, "duckdb-extensions", os.Getenv("MESHCORE_DUCKDB_EXTENSIONS"), "DuckDB extension directory, for -quack (default: $MESHCORE_DUCKDB_EXTENSIONS, else DuckDB's own)")
	fs.StringVar(&qo.MemoryLimit, "quack-memory-limit", "1GB", "DuckDB memory_limit for -quack")
	fs.IntVar(&qo.Threads, "quack-threads", 2, "DuckDB threads for -quack")
	fs.IntVar(&qo.MaxConnections, "quack-max-connections", 64, "concurrent Quack connections for -quack")
	_ = fs.Parse(args)

	if o.PublicURL == "" {
		return errors.New("-public-url is required")
	}
	var err error
	if o.Users, err = serve.LoadUsers(*users); err != nil {
		return err
	}
	if o.Archive, err = loadArchive(*cfg); err != nil {
		return err
	}
	if *quack {
		qo.Dir, qo.Archive = o.Dir, o.Archive
		if o.Quack, err = serve.NewQuack(qo); err != nil {
			return err
		}
		go o.Quack.Run(ctx)
	}
	h, err := serve.Handler(o)
	if err != nil {
		return err
	}

	srv := &http.Server{Addr: *addr, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// runSQL prints a setup script that defines the views over a local copy or
// mount of the archive, for `duckdb -init`.
func runSQL(args []string) error {
	fs := flag.NewFlagSet("sql", flag.ExitOnError)
	dir := fs.String("dir", "/data/v1", "archive root, holding messages/")
	cfg := fs.String("config", "", "archive configuration file (time zones, channels); optional")
	_ = fs.Parse(args)

	a, err := loadArchive(*cfg)
	if err != nil {
		return err
	}
	abs, err := filepath.Abs(*dir)
	if err != nil {
		return err
	}
	_, err = fmt.Print(archivesql.Local(abs, a))
	return err
}

func loadArchive(path string) (*config.Archive, error) {
	if path == "" {
		return config.DefaultArchive(), nil
	}
	return config.LoadArchive(path)
}
