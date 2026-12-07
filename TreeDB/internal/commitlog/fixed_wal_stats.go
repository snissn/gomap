package commitlog

import (
	"sync/atomic"
	"time"
)

// FixedWALRotationStats is a cumulative diagnostic snapshot of fixed-WAL
// successor preparation. It never participates in durability decisions.
type FixedWALRotationStats struct {
	ForcedRotations   uint64
	LogicalRotations  uint64
	PressureRotations uint64
	RotationNs        uint64
	RotationMaxNs     uint64

	AheadStarted       uint64
	AheadStartedBytes  uint64
	AheadClaims        uint64
	AheadMismatches    uint64
	AheadWaits         uint64
	AheadWaitNs        uint64
	AheadWaitMaxNs     uint64
	AheadWaitTimeouts  uint64
	SyncReserves       uint64
	SyncReserveBytes   uint64
	SyncReserveNs      uint64
	SyncReserveMaxNs   uint64
	ReserveCapacityMax uint64
}

func (s *FixedWALRotationStats) add(o FixedWALRotationStats) {
	s.ForcedRotations += o.ForcedRotations
	s.LogicalRotations += o.LogicalRotations
	s.PressureRotations += o.PressureRotations
	s.RotationNs += o.RotationNs
	s.RotationMaxNs = max(s.RotationMaxNs, o.RotationMaxNs)
	s.AheadStarted += o.AheadStarted
	s.AheadStartedBytes += o.AheadStartedBytes
	s.AheadClaims += o.AheadClaims
	s.AheadMismatches += o.AheadMismatches
	s.AheadWaits += o.AheadWaits
	s.AheadWaitNs += o.AheadWaitNs
	s.AheadWaitMaxNs = max(s.AheadWaitMaxNs, o.AheadWaitMaxNs)
	s.AheadWaitTimeouts += o.AheadWaitTimeouts
	s.SyncReserves += o.SyncReserves
	s.SyncReserveBytes += o.SyncReserveBytes
	s.SyncReserveNs += o.SyncReserveNs
	s.SyncReserveMaxNs = max(s.SyncReserveMaxNs, o.SyncReserveMaxNs)
	s.ReserveCapacityMax = max(s.ReserveCapacityMax, o.ReserveCapacityMax)
}

type fixedWALRotationCounters struct {
	rotations          [3]atomic.Uint64
	rotationNs         atomic.Uint64
	rotationMaxNs      atomic.Uint64
	aheadStarted       atomic.Uint64
	aheadStartedBytes  atomic.Uint64
	aheadClaims        atomic.Uint64
	aheadMismatches    atomic.Uint64
	aheadWaits         atomic.Uint64
	aheadWaitNs        atomic.Uint64
	aheadWaitMaxNs     atomic.Uint64
	aheadWaitTimeouts  atomic.Uint64
	syncReserves       atomic.Uint64
	syncReserveBytes   atomic.Uint64
	syncReserveNs      atomic.Uint64
	syncReserveMaxNs   atomic.Uint64
	reserveCapacityMax atomic.Uint64
}

func storeMaxUint64(dst *atomic.Uint64, v uint64) {
	for {
		cur := dst.Load()
		if v <= cur || dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

func durationNs(d time.Duration) uint64 {
	if d <= 0 {
		return 0
	}
	return uint64(d)
}

func (c *fixedWALRotationCounters) observeRotation(reason fixedWALRotationReason, elapsed time.Duration) {
	if c == nil {
		return
	}
	if int(reason) < len(c.rotations) {
		c.rotations[reason].Add(1)
	}
	ns := durationNs(elapsed)
	c.rotationNs.Add(ns)
	storeMaxUint64(&c.rotationMaxNs, ns)
}

func (c *fixedWALRotationCounters) observeAheadStart(capacity int64) {
	if c == nil {
		return
	}
	c.aheadStarted.Add(1)
	if capacity > 0 {
		c.aheadStartedBytes.Add(uint64(capacity))
		storeMaxUint64(&c.reserveCapacityMax, uint64(capacity))
	}
}

func (c *fixedWALRotationCounters) observeAheadWait(elapsed time.Duration, timedOut bool) {
	if c == nil {
		return
	}
	ns := durationNs(elapsed)
	c.aheadWaits.Add(1)
	c.aheadWaitNs.Add(ns)
	storeMaxUint64(&c.aheadWaitMaxNs, ns)
	if timedOut {
		c.aheadWaitTimeouts.Add(1)
	}
}

func (c *fixedWALRotationCounters) observeSyncReserve(capacity int64, elapsed time.Duration) {
	if c == nil {
		return
	}
	ns := durationNs(elapsed)
	c.syncReserves.Add(1)
	if capacity > 0 {
		c.syncReserveBytes.Add(uint64(capacity))
		storeMaxUint64(&c.reserveCapacityMax, uint64(capacity))
	}
	c.syncReserveNs.Add(ns)
	storeMaxUint64(&c.syncReserveMaxNs, ns)
}

func (c *fixedWALRotationCounters) snapshot() FixedWALRotationStats {
	if c == nil {
		return FixedWALRotationStats{}
	}
	return FixedWALRotationStats{
		ForcedRotations:    c.rotations[fixedWALForcedRotation].Load(),
		LogicalRotations:   c.rotations[fixedWALLogicalRotation].Load(),
		PressureRotations:  c.rotations[fixedWALPressureRotation].Load(),
		RotationNs:         c.rotationNs.Load(),
		RotationMaxNs:      c.rotationMaxNs.Load(),
		AheadStarted:       c.aheadStarted.Load(),
		AheadStartedBytes:  c.aheadStartedBytes.Load(),
		AheadClaims:        c.aheadClaims.Load(),
		AheadMismatches:    c.aheadMismatches.Load(),
		AheadWaits:         c.aheadWaits.Load(),
		AheadWaitNs:        c.aheadWaitNs.Load(),
		AheadWaitMaxNs:     c.aheadWaitMaxNs.Load(),
		AheadWaitTimeouts:  c.aheadWaitTimeouts.Load(),
		SyncReserves:       c.syncReserves.Load(),
		SyncReserveBytes:   c.syncReserveBytes.Load(),
		SyncReserveNs:      c.syncReserveNs.Load(),
		SyncReserveMaxNs:   c.syncReserveMaxNs.Load(),
		ReserveCapacityMax: c.reserveCapacityMax.Load(),
	}
}
