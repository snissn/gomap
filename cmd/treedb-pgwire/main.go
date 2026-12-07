package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/pgwire"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "treedb-pgwire: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("treedb-pgwire", flag.ContinueOnError)
	dir := fs.String("dir", "./treedb-pgwire-data", "TreeDB data directory")
	network := fs.String("network", "tcp", "listen network: tcp or unix")
	addr := fs.String("addr", "127.0.0.1:5432", "listen address (host:port for tcp, socket path for unix)")
	durability := fs.String("durability", "durable", "durability profile: durable, command-wal-durable, relaxed, or fast")
	format := fs.String("format", "template-v1", "default document format: template-v1, json, or bson")
	defaultEngine := fs.String("default-engine", "document", "default CREATE TABLE engine: document, row, column, hybrid, or vector")
	maxFrameBytes := fs.Int("max-frame-bytes", pgwire.DefaultMaxFrameBytes, "maximum incoming PG wire frame size in bytes")
	benchTuning := fs.Bool("bench-tuning", false, "apply postgres_fdw REPORT.md storage tuning (PointerThreshold=1536, ValueLogCompressionOff, cow_btree, 1 shard)")

	if err := fs.Parse(args); err != nil {
		return err
	}

	opts, err := durabilityOptions(*durability, *dir, *benchTuning)
	if err != nil {
		return err
	}
	docFormat, err := parseFormat(*format)
	if err != nil {
		return err
	}
	eng, err := parseDefaultEngine(*defaultEngine)
	if err != nil {
		return err
	}
	if err := validateEngineDurability(eng, opts); err != nil {
		return err
	}

	var (
		backend    *backenddb.DB
		closeStore func() error
	)
	if opts.CommandWAL {
		owner, err := treedb.Open(opts)
		if err != nil {
			return fmt.Errorf("open treedb native owner: %w", err)
		}
		backend, err = owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			return fmt.Errorf("activate native semantic backend: %w", err)
		}
		closeStore = owner.Close
	} else {
		var err error
		backend, err = backenddb.Open(opts)
		if err != nil {
			return fmt.Errorf("open treedb backend: %w", err)
		}
		closeStore = backend.Close
	}
	defer func() {
		_ = closeStore()
	}()

	mgr := collections.NewCollectionManager(backend)
	defer func() {
		_ = mgr.Close()
	}()

	srv := pgwire.New(mgr, pgwire.Config{
		DefaultEngine: eng,
		DefaultFormat: docFormat,
		MaxFrameBytes: *maxFrameBytes,
	})

	ln, err := srv.Listen(*network, *addr)
	if err != nil {
		_ = srv.Close()
		return fmt.Errorf("listen %s %s: %w", *network, *addr, err)
	}

	// Print bound address on stdout for harnesses (e.g., when -addr 127.0.0.1:0).
	fmt.Fprintln(os.Stdout, ln.Addr().String())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	select {
	case <-ctx.Done():
		_ = srv.Close()
		return <-serveErr
	case err := <-serveErr:
		_ = srv.Close()
		return err
	}
}

func durabilityOptions(mode, dir string, benchTuning bool) (treedb.Options, error) {
	var opts treedb.Options
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "durable":
		// Synchronous fsync-on-commit durability without command_wal_v2 so
		// collection catalog DDL (CREATE INDEX / DROP INDEX) works cleanly.
		opts = treedb.Options{
			Dir:        dir,
			Durability: treedb.DurabilityDurable,
		}
		opts.ValueLog.ReadIntegrity = treedb.IntegrityVerify
		opts.ValueLog.CurrentWritableMmap = false
	case "command-wal-durable", "command_wal_durable":
		// Canonical durable Command WAL profile, required for typed column-store
		// tables (-default-engine column or ENGINE = column).
		opts = treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	case "relaxed":
		opts = treedb.Options{
			Dir:        dir,
			Durability: treedb.DurabilityWALOnRelaxed,
		}
	case "fast":
		opts = treedb.OptionsFor(treedb.ProfileFast, dir)
	default:
		return treedb.Options{}, fmt.Errorf("unsupported -durability %q (expected durable, command-wal-durable, relaxed, or fast)", mode)
	}
	if benchTuning {
		opts.ValueLog.PointerThreshold = 1536
		opts.ValueLog.Compression = treedb.ValueLogCompressionOff
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		opts.IndexOuterLeavesInValueLog = false
		opts.LeafPageReadCacheEntries = -1
		opts.MemtableShards = 1
	}
	return opts, nil
}

func parseFormat(raw string) (collections.DocumentFormat, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "template-v1", "template_v1":
		return collections.DocumentFormatTemplateV1, nil
	case "json":
		return collections.DocumentFormatJSON, nil
	case "bson":
		return collections.DocumentFormatBSON, nil
	default:
		return "", fmt.Errorf("unsupported -format %q (expected template-v1, json, or bson)", raw)
	}
}

func parseDefaultEngine(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "document", "row", "column", "hybrid", "vector":
		return strings.ToLower(strings.TrimSpace(raw)), nil
	default:
		return "", fmt.Errorf("unsupported -default-engine %q (expected document, row, column, hybrid, or vector)", raw)
	}
}

func validateEngineDurability(engine string, opts treedb.Options) error {
	if engine == "column" && (!opts.CommandWAL || opts.Durability != treedb.DurabilityDurable) {
		return fmt.Errorf("-default-engine column requires -durability command-wal-durable (typed column-store writes require durable mode with Command WAL enabled)")
	}
	return nil
}
