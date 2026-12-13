package caching

import (
	"github.com/snissn/gomap/TreeDB/internal/mvccadmission"
	"github.com/snissn/gomap/TreeDB/page"
)

type mvccInputCutProvider interface {
	BeginMVCCInputCut() mvccadmission.Cut
}

// EnablePublicMVCCAdmissionTracking opts this cache into public-wrapper MVCC
// admission tracking. Public treedb.Open owns the backend exclusively and calls
// ActivateMVCCAdmission before issuing any MVCC capability, allowing raw-KV
// writes to skip per-write MVCC cut locking while no MVCC Store exists.
func (db *DB) EnablePublicMVCCAdmissionTracking() {
	if db == nil {
		return
	}
	db.mvccAdmissionTracked = true
}

// ActivateMVCCAdmission enables MVCC admission cuts for all subsequent writes
// and fences against any in-flight raw-KV writes that bypassed cut locking.
func (db *DB) ActivateMVCCAdmission() {
	if db == nil || db.mvccAdmissionFenced.Load() {
		return
	}
	db.mvccAdmissionFenceMu.Lock()
	defer db.mvccAdmissionFenceMu.Unlock()
	if db.mvccAdmissionFenced.Load() {
		return
	}
	db.mvccAdmissionActive.Store(true)
	// Fence against any in-flight write holding writeMu.RLock that observed
	// mvccAdmissionActive == false before issuing a capability.
	db.writeMu.Lock()
	db.writeMu.Unlock()
	db.mvccAdmissionFenced.Store(true)
}

func (db *DB) beginMVCCInputCut() mvccadmission.Cut {
	if db.mvccAdmissionTracked && !db.mvccAdmissionActive.Load() {
		return mvccadmission.Cut{}
	}
	if db.mvccInputCutProvider != nil {
		return db.mvccInputCutProvider.BeginMVCCInputCut()
	}
	if !db.mvccInputCutProviderInit {
		if provider, ok := db.backend.(mvccInputCutProvider); ok {
			return provider.BeginMVCCInputCut()
		}
	}
	return mvccadmission.Cut{}
}

func (db *DB) beginMVCCInputCutForInput(input mvccadmission.Input) mvccadmission.Cut {
	if !input.Present() && db.mvccAdmissionTracked && !db.mvccAdmissionActive.Load() {
		return mvccadmission.Cut{}
	}
	if db.mvccInputCutProvider != nil {
		return db.mvccInputCutProvider.BeginMVCCInputCut()
	}
	if !db.mvccInputCutProviderInit {
		if provider, ok := db.backend.(mvccInputCutProvider); ok {
			return provider.BeginMVCCInputCut()
		}
	}
	return mvccadmission.Cut{}
}

func (db *DB) SetPointWithMVCCInput(key, value []byte, sync bool, input mvccadmission.Input) error {
	key = normalizeRawKVPointKey(key)
	value = normalizeRawKVValue(value)
	db.waitForCheckpointForWrite()
	if !sync && db.canBypassUpdateLockForInlineSet(key, value) {
		handled, err := db.setDirectInlineFastNoUpdateLock(key, value, input)
		if handled {
			return err
		}
	}
	guard := db.lockUpdateKey(key)
	defer guard.Unlock()
	return db.setWithMVCCInput(key, value, sync, input)
}

func (db *DB) SetAfterCommandWALAppendWithMVCCInput(key, value []byte, input mvccadmission.Input, appendCommand func(func() page.EntryRevision) error) error {
	return db.setAfterCommandWALAppendWithMVCCInput(key, value, input, appendCommand)
}
