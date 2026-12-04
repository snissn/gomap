//go:build wasip1 && wasm

package pager

import "github.com/snissn/gomap/TreeDB/internal/wasiport"

func mmapAvailable() error {
	if !wasiport.Held() {
		return wasiport.ErrHostLease
	}
	return nil
}
