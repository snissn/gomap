//go:build !js && !wasip1

package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
)

func main() {
	dir := flag.String("dir", "", "empty database directory")
	n := flag.Int("n", 4096, "records per write lane (multiple of 64)")
	valueBytes := flag.Int("value-bytes", 128, "value size")
	flag.Parse()
	if *dir == "" {
		fail(errors.New("-dir is required"))
	}
	db, err := openEngine(*dir)
	if err != nil {
		fail(err)
	}
	r, err := benchmark(db, *n, *valueBytes)
	if err = errors.Join(err, db.Close()); err != nil {
		fail(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
