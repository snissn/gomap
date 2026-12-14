package main

import (
	"encoding/binary"
	"fmt"
	"strings"
)

const defaultWriteValuePoolSize = 2048

func makeWriteValuePool(seed int64, pattern string, size int, poolSize int) ([][]byte, error) {
	mode, err := normalizeWriteValuePattern(pattern)
	if err != nil {
		return nil, err
	}
	resolvedPool := poolSize
	if resolvedPool <= 0 {
		if mode == "zero" {
			resolvedPool = 1
		} else {
			resolvedPool = defaultWriteValuePoolSize
		}
	}
	// Keep "zero" allocations minimal even if the caller asks for a larger pool.
	if mode == "zero" {
		resolvedPool = 1
	}
	return makeValuePool(seed, mode, size, resolvedPool), nil
}

func normalizeWriteValuePattern(pattern string) (string, error) {
	mode := strings.ToLower(strings.TrimSpace(pattern))
	switch mode {
	case "", "zero", "zeros":
		return "zero", nil
	case "repeat", "repeat_tail64", "highly_compressible", "highly_compressible_tail64":
		return "repeat", nil
	case "half_repeat_half_random":
		return "half_repeat_half_random", nil
	case "random", "rand", "incompressible":
		return "incompressible", nil
	case "ultra_compressible", "ultra_compressible_repeat":
		return "ultra_compressible_repeat", nil
	case "highly_compressible_notail":
		return "highly_compressible_notail", nil
	case "medium_compressible", "medium_compressible_sparse":
		return "medium_compressible_sparse", nil
	case "celestia_height_prefix_fill":
		return "celestia_height_prefix_fill", nil
	default:
		return "", fmt.Errorf("unsupported -val-pattern=%q (expected zero|repeat|repeat_tail64|ultra_compressible_repeat|highly_compressible_notail|half_repeat_half_random|medium_compressible_sparse|celestia_height_prefix_fill|random)", pattern)
	}
}

type writeValueSource struct {
	seed     uint64
	mode     string
	size     int
	unique   bool
	pool     [][]byte
	template []byte
}

func newWriteValueSource(seed int64, pattern string, size int, poolSize int, unique bool) (*writeValueSource, error) {
	return newWriteValueSourceFromPool(seed, pattern, size, poolSize, nil, unique)
}

func newWriteValueSourceFromPool(seed int64, pattern string, size int, poolSize int, prewarmedPool [][]byte, unique bool) (*writeValueSource, error) {
	mode, err := normalizeWriteValuePattern(pattern)
	if err != nil {
		return nil, err
	}
	if !unique || mode == "zero" || mode == "highly_compressible_notail" {
		pool := prewarmedPool
		if len(pool) == 0 {
			pool, err = makeWriteValuePool(seed, mode, size, poolSize)
			if err != nil {
				return nil, err
			}
		}
		return &writeValueSource{
			seed:   uint64(seed),
			mode:   mode,
			size:   size,
			unique: false,
			pool:   pool,
		}, nil
	}
	var tmpl []byte
	if size > 0 {
		tmpl = make([]byte, size)
		switch mode {
		case "repeat", "ultra_compressible_repeat", "half_repeat_half_random":
			pat := []byte("{\"key\":\"value\",\"active\":true}")
			for i := 0; i < len(tmpl); {
				i += copy(tmpl[i:], pat)
			}
		case "medium_compressible_sparse":
			pat := []byte("abcd1234")
			for i := 0; i < len(tmpl); {
				i += copy(tmpl[i:], pat)
			}
		}
	}
	return &writeValueSource{
		seed:     uint64(seed),
		mode:     mode,
		size:     size,
		unique:   true,
		template: tmpl,
	}, nil
}

func splitMix64Next(state *uint64) uint64 {
	*state += 0x9e3779b97f4a7c15
	z := *state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func fillSplitMix64(dst []byte, state *uint64) {
	i := 0
	for ; i+8 <= len(dst); i += 8 {
		binary.LittleEndian.PutUint64(dst[i:i+8], splitMix64Next(state))
	}
	if i < len(dst) {
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], splitMix64Next(state))
		copy(dst[i:], tmp[:len(dst)-i])
	}
}

// valueFor returns the value bytes for keySeq. When unique mode is active, it
// writes into dst (allocating a fresh slice if len(dst) < s.size) so callers
// that retain slices (e.g. SetView) can provide an owned batch slab slice.
func (s *writeValueSource) valueFor(keySeq uint64, dst []byte) []byte {
	if !s.unique {
		return s.pool[keySeq%uint64(len(s.pool))]
	}
	if s.size <= 0 {
		return nil
	}
	out := dst
	if len(out) < s.size {
		out = make([]byte, s.size)
	} else {
		out = out[:s.size]
	}
	state := s.seed ^ (keySeq+1)*0x9e3779b97f4a7c15
	switch s.mode {
	case "repeat":
		copy(out, s.template)
		tail := 64
		if tail > len(out) {
			tail = len(out)
		}
		fillSplitMix64(out[len(out)-tail:], &state)
	case "ultra_compressible_repeat":
		copy(out, s.template)
		tail := 4
		if tail > len(out) {
			tail = len(out)
		}
		fillSplitMix64(out[len(out)-tail:], &state)
	case "half_repeat_half_random":
		copy(out, s.template)
		fillSplitMix64(out[len(out)/2:], &state)
	case "medium_compressible_sparse":
		copy(out, s.template)
		for off := 0; off < len(out); off += 256 {
			end := off + 16
			if end > len(out) {
				end = len(out)
			}
			fillSplitMix64(out[off:end], &state)
		}
	case "celestia_height_prefix_fill":
		fillCelestiaHeightPrefix(out, int(keySeq))
	default:
		fillSplitMix64(out, &state)
	}
	return out
}

func approxAvgKeyLen(shape benchKeyShape) int {
	switch shape {
	case benchKeyShapeVarlenMixed:
		return 42
	case benchKeyShapeVarlenWide:
		return 104
	case benchKeyShapeHex32:
		return 32
	case benchKeyShapeBE8, benchKeyShapeBE8Prefix4:
		return 8
	default:
		return 42
	}
}

func patternRandomTailBytes(mode string, valSize int) int {
	if valSize <= 0 {
		return 0
	}
	switch mode {
	case "zero", "highly_compressible_notail", "celestia_height_prefix_fill":
		return 0
	case "ultra_compressible_repeat":
		if valSize < 4 {
			return valSize
		}
		return 4
	case "repeat":
		if valSize < 64 {
			return valSize
		}
		return 64
	case "half_repeat_half_random":
		return valSize - valSize/2
	case "medium_compressible_sparse":
		n := 0
		for off := 0; off < valSize; off += 256 {
			end := off + 16
			if end > valSize {
				end = valSize
			}
			n += end - off
		}
		return n
	default:
		return valSize
	}
}

func formatValuePoolBanner(pattern string, valSize, poolSize int, unique bool, shape benchKeyShape) string {
	mode, err := normalizeWriteValuePattern(pattern)
	if err != nil {
		mode = strings.TrimSpace(pattern)
	}
	const frameWindowBytes = 32 * 1024 // 32 KiB 8-leaf frame window
	avgEntryBytes := approxAvgKeyLen(shape) + valSize
	if avgEntryBytes <= 0 {
		avgEntryBytes = 1
	}
	randBytes := patternRandomTailBytes(mode, valSize)
	entropyFloor := float64(randBytes) / float64(avgEntryBytes)

	if unique && mode != "zero" && mode != "highly_compressible_notail" {
		return fmt.Sprintf("val_pool=unique (per-key random tails; repeat_cycle=inf vs 32 KiB 8-leaf frame; theoretical per-frame entropy floor=%.2fx)", entropyFloor)
	}
	resolved := poolSize
	poolLabel := fmt.Sprintf("%d", resolved)
	if resolved <= 0 {
		if mode == "zero" {
			resolved = 1
		} else {
			resolved = defaultWriteValuePoolSize
		}
		poolLabel = fmt.Sprintf("%d(auto)", resolved)
	}
	repeatCycleBytes := resolved * avgEntryBytes
	effectiveFloor := entropyFloor
	if repeatCycleBytes > 0 && repeatCycleBytes < frameWindowBytes {
		effectiveFloor = entropyFloor * (float64(repeatCycleBytes) / float64(frameWindowBytes))
	}
	return fmt.Sprintf("val_pool=%s (repeat_cycle=%.1f KiB vs 32 KiB 8-leaf frame; theoretical per-frame entropy floor=%.2fx)",
		poolLabel, float64(repeatCycleBytes)/1024.0, effectiveFloor)
}
