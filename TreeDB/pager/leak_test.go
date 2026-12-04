package pager

import (
	"runtime"
	"testing"

	"go.uber.org/goleak"
)

// sharedLoop appears in the stacks of the memtable package's documented
// process-global fallback indexer; see TreeDB/internal/memtable/leak_test.go.
func TestMain(m *testing.M) {
	options := []goleak.Option{
		goleak.IgnoreAnyFunction("github.com/snissn/gomap/TreeDB/internal/memtable.(*HashSortedIndexer).sharedLoop"),
	}
	if runtime.GOOS == "js" {
		// The Go Wasm runtime has a permanent host event dispatcher.
		options = append(options, goleak.IgnoreAnyFunction("runtime.handleEvent"))
	}
	goleak.VerifyTestMain(m, options...)
}
