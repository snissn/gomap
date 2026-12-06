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
	durability := fs.String("durability", "durable", "durability profile: durable, relaxed, or fast")
	format := fs.String("format", "template-v1", "default document format: template-v1, json, or bson")
	defaultEngine := fs.String("default-engine", "document", "default CREATE TABLE engine: document, row, column, hybrid, or vector")
	maxFrameBytes := fs.Int("max-frame-bytes", pgwire.DefaultMaxFrameBytes, "maximum incoming PG wire frame size in bytes")

	if err := fs.Parse(args); err != nil {
		return err
	}

	opts, err := durabilityOptions(*durability, *dir)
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

	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		return fmt.Errorf("open treedb backend: %w", err)
	}
	defer func() {
		_ = cleanup()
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

func durabilityOptions(mode, dir string) (treedb.Options, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "durable":
		return treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir), nil
	case "relaxed":
		return treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir), nil
	case "fast":
		return treedb.OptionsFor(treedb.ProfileFast, dir), nil
	default:
		return treedb.Options{}, fmt.Errorf("unsupported -durability %q (expected durable, relaxed, or fast)", mode)
	}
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
