// Package readonly provides a minimal, dependency-clean read-only TreeDB
// reader suitable for small WebAssembly bundles and remote-segment readers.
package readonly

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/snissn/gomap/TreeDB/internal/lockfile"
	"github.com/snissn/gomap/TreeDB/iterator"
	"github.com/snissn/gomap/TreeDB/node"
	"github.com/snissn/gomap/TreeDB/page"
	"github.com/snissn/gomap/TreeDB/pager"
	"github.com/snissn/gomap/TreeDB/tree"
)

const (
	defaultChunkSize          = 64 * 1024 * 1024
	durableRootRecordHeaderV1 = 384

	systemDictEncodingInline  byte = 0x00
	systemDictEncodingChunked byte = 0x01
	systemDictChunkHeaderSize      = 1 + 4 + 4 + 32
	maxSystemDictBytes             = 64 << 20
)

var (
	durableRootRecordMagicV1 = [8]byte{'D', 'R', 'O', 'O', 'T', 'V', '1', 0}

	// ErrClosed is returned when operating on a closed read-only DB.
	ErrClosed = errors.New("readonly: db is closed")
	// ErrNoValidMeta is returned when neither meta page yields a valid root.
	ErrNoValidMeta = errors.New("readonly: no valid meta page found")
	// ErrRecoveryRequired is returned when unapplied WAL/redo segments exist and
	// the database must be opened read-write for recovery before read-only access.
	ErrRecoveryRequired = errors.New("readonly: recovery required")
	// ErrUnsupportedTemplatePayload is returned when a value-log record uses
	// template encoding, which the minimal read-only reader does not decode.
	ErrUnsupportedTemplatePayload = errors.New("readonly: template-encoded payloads are not supported")
)

// RemoteSegment describes a read-only value-log or leaf-log segment backed by
// an arbitrary io.ReaderAt (for example an HTTP Range reader or in-memory bytes).
type RemoteSegment struct {
	FileID uint32
	Path   string
	Size   int64
	Reader io.ReaderAt
	Closer io.Closer
}

// Options configures a read-only TreeDB open.
type Options struct {
	Dir             string
	RemoteSegments  []RemoteSegment
	VerifyChecksums bool
}

// DB is a minimal read-only TreeDB handle.
type DB struct {
	lock    *lockfile.Lock
	pager   *pager.Pager
	vlog    *vlogStore
	tree    *tree.Tree
	sysTree *tree.Tree

	dictCache sync.Map // map[uint64][]byte

	closeMu sync.Mutex
	closed  atomic.Bool
}

type selectedRoot struct {
	commitSeq        uint64
	userRootPageID   uint64
	systemRootPageID uint64
	totalPages       uint64
}

// Open opens an existing TreeDB directory in read-only mode.
func Open(opts Options) (*DB, error) {
	if opts.Dir == "" {
		return nil, errors.New("readonly: Dir is required")
	}
	idxPath, baseDir, err := resolveIndexPath(opts.Dir)
	if err != nil {
		return nil, err
	}

	var lock *lockfile.Lock
	lockPath := filepath.Join(baseDir, "LOCK")
	if l, err := lockfile.AcquireShared(lockPath); err == nil {
		lock = l
	} else if !(errors.Is(err, os.ErrNotExist) || errors.Is(err, lockfile.ErrUnsupported)) {
		return nil, err
	}
	closeLock := func() error {
		if lock == nil {
			return nil
		}
		err := lock.Close()
		lock = nil
		return err
	}

	if err := requireNoUnrecoveredWAL(baseDir); err != nil {
		return nil, errors.Join(err, closeLock())
	}

	p, err := pager.OpenReadOnly(idxPath, defaultChunkSize)
	if err != nil {
		return nil, errors.Join(err, closeLock())
	}
	p.SetVerifyOnRead(opts.VerifyChecksums)

	root, err := selectRoot(p)
	if err != nil {
		return nil, errors.Join(err, p.Close(), closeLock())
	}
	if root.totalPages > 0 && root.totalPages <= p.PageCount() {
		p.SetPageCount(root.totalPages)
	}

	vs := newVLogStore(opts.VerifyChecksums)
	cleanup := func(cause error) (*DB, error) {
		return nil, errors.Join(cause, vs.close(), p.Close(), closeLock())
	}

	if err := vs.scanLocalDir(filepath.Join(baseDir, "value_vlog")); err != nil {
		return cleanup(err)
	}
	if err := vs.scanLocalDir(filepath.Join(baseDir, "leaf_vlog")); err != nil {
		return cleanup(err)
	}
	for _, seg := range opts.RemoteSegments {
		if err := vs.registerRemote(seg); err != nil {
			return cleanup(err)
		}
	}

	var userTree *tree.Tree
	if root.totalPages > 0 {
		userTree = tree.NewWithPageLimit(p, vs, root.userRootPageID, root.totalPages)
	} else {
		userTree = tree.New(p, vs, root.userRootPageID)
	}

	var sysTree *tree.Tree
	if root.systemRootPageID != 0 {
		if root.totalPages > 0 {
			sysTree = tree.NewWithPageLimit(p, vs, root.systemRootPageID, root.totalPages)
		} else {
			sysTree = tree.New(p, vs, root.systemRootPageID)
		}
	}

	db := &DB{
		lock:    lock,
		pager:   p,
		vlog:    vs,
		tree:    userTree,
		sysTree: sysTree,
	}
	if sysTree != nil {
		vs.setDictLookup(db.lookupSystemDictBytes)
	}
	return db, nil
}

// Get returns the value for key, or (nil, nil) if key does not exist.
func (db *DB) Get(key []byte) ([]byte, error) {
	if db == nil || db.closed.Load() {
		return nil, ErrClosed
	}
	val, err := db.tree.Get(key)
	if err != nil {
		if errors.Is(err, tree.ErrKeyNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return val, nil
}

// Has reports whether key exists in the database.
func (db *DB) Has(key []byte) (bool, error) {
	if db == nil || db.closed.Load() {
		return false, ErrClosed
	}
	return db.tree.Has(key)
}

// Iterator returns a forward iterator over [start, end).
func (db *DB) Iterator(start, end []byte) (iterator.Iterator, error) {
	if db == nil || db.closed.Load() {
		return nil, ErrClosed
	}
	return db.tree.Iterator(start, end), nil
}

// ReverseIterator returns a reverse iterator over [start, end).
func (db *DB) ReverseIterator(start, end []byte) (iterator.Iterator, error) {
	if db == nil || db.closed.Load() {
		return nil, ErrClosed
	}
	return db.tree.ReverseIterator(start, end), nil
}

// Close releases all pager and value-log resources. Close is idempotent.
func (db *DB) Close() error {
	if db == nil {
		return nil
	}
	db.closeMu.Lock()
	defer db.closeMu.Unlock()
	if db.closed.Swap(true) {
		return nil
	}
	var errs []error
	if db.vlog != nil {
		if err := db.vlog.close(); err != nil {
			errs = append(errs, err)
		}
	}
	if db.pager != nil {
		if err := db.pager.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if db.lock != nil {
		if err := db.lock.Close(); err != nil {
			errs = append(errs, err)
		}
		db.lock = nil
	}
	return errors.Join(errs...)
}

// requireNoUnrecoveredWAL rejects databases that contain non-empty WAL or
// collection WAL segments because the minimal read-only reader does not replay
// redo journals.
func requireNoUnrecoveredWAL(baseDir string) error {
	checkDir := func(dir string, matchAllLogs bool) error {
		entries, err := os.ReadDir(dir)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			if !strings.HasSuffix(name, ".log") {
				continue
			}
			if !matchAllLogs && !strings.HasPrefix(name, "commit-") && !strings.HasPrefix(name, "wal-") {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return err
			}
			if info.Size() > 0 {
				return fmt.Errorf("%w: non-empty WAL segment %s", ErrRecoveryRequired, filepath.Join(dir, name))
			}
		}
		return nil
	}
	if err := checkDir(filepath.Join(baseDir, "wal"), false); err != nil {
		return err
	}
	if err := checkDir(filepath.Join(baseDir, "collection_wal"), true); err != nil {
		return err
	}
	if err := checkDir(baseDir, false); err != nil {
		return err
	}
	return nil
}

func resolveIndexPath(dir string) (idxPath, baseDir string, err error) {
	mainDir := filepath.Join(dir, "maindb")
	mainIdx := filepath.Join(mainDir, "index.db")
	if info, statErr := os.Stat(mainIdx); statErr == nil && !info.IsDir() {
		return mainIdx, mainDir, nil
	}
	rootIdx := filepath.Join(dir, "index.db")
	if info, statErr := os.Stat(rootIdx); statErr == nil && !info.IsDir() {
		return rootIdx, dir, nil
	} else if statErr != nil {
		return "", "", statErr
	}
	return "", "", fmt.Errorf("readonly: %q is a directory, not index.db", rootIdx)
}

func selectRoot(p *pager.Pager) (selectedRoot, error) {
	pageCount := p.PageCount()
	if pageCount < 2 {
		return selectedRoot{}, fmt.Errorf("%w: index has %d pages", ErrNoValidMeta, pageCount)
	}

	var (
		bestDurable selectedRoot
		hasDurable  bool
		bestLegacy  selectedRoot
		hasLegacy   bool
	)

	for slot := uint64(0); slot < 2; slot++ {
		img, err := p.Get(slot)
		if err != nil || len(img) != page.PageSize {
			continue
		}
		if !page.VerifyChecksumNonMutating(img) {
			continue
		}
		header := page.DecodeHeader(img)
		if header.PageID != slot || page.PageType(header.Flags) != page.PageTypeMeta || header.Count != 0 {
			continue
		}
		body := img[page.PageHeaderSize:]
		meta, err := page.DecodeDurableMetaV1(body)
		if err == nil {
			rec, recErr := loadDurableRootRecordV1(p, meta, pageCount)
			if recErr != nil {
				continue
			}
			if !hasDurable || rec.commitSeq > bestDurable.commitSeq {
				bestDurable = rec
				hasDurable = true
			}
			continue
		}
		if errors.Is(err, page.ErrDurableMetaLegacyFormat) {
			legacy := page.DecodeMetaBodyCommandWALV1(body)
			if legacy.UserRootPageID == 0 || (legacy.TotalPages != 0 && legacy.TotalPages > pageCount) {
				continue
			}
			cand := selectedRoot{
				commitSeq:        legacy.CommitSeq,
				userRootPageID:   legacy.UserRootPageID,
				systemRootPageID: legacy.SystemRootPageID,
				totalPages:       legacy.TotalPages,
			}
			if !hasLegacy || cand.commitSeq > bestLegacy.commitSeq {
				bestLegacy = cand
				hasLegacy = true
			}
		}
	}

	if hasDurable {
		return bestDurable, nil
	}
	if hasLegacy {
		return bestLegacy, nil
	}
	return selectedRoot{}, ErrNoValidMeta
}

func loadDurableRootRecordV1(p *pager.Pager, meta page.DurableMetaV1, physicalPageCount uint64) (selectedRoot, error) {
	if meta.RootRecordPageID < 2 || meta.RootRecordPageID >= physicalPageCount {
		return selectedRoot{}, errors.New("readonly: durable root record page out of bounds")
	}
	img, err := p.Get(meta.RootRecordPageID)
	if err != nil {
		return selectedRoot{}, err
	}
	if len(img) != page.PageSize || !page.VerifyChecksumNonMutating(img) {
		return selectedRoot{}, errors.New("readonly: durable root record checksum mismatch")
	}
	header := page.DecodeHeader(img)
	version := binary.LittleEndian.Uint16(img[24:26])
	if header.PageID != meta.RootRecordPageID ||
		page.PageType(header.Flags) != page.PageTypeDurableRootRecord ||
		header.Count != 0 ||
		!bytes.Equal(img[16:24], durableRootRecordMagicV1[:]) ||
		(version != 1 && version != 2) ||
		binary.LittleEndian.Uint16(img[26:28]) != durableRootRecordHeaderV1 ||
		!allZeroBytes(img[28:32]) ||
		!allZeroBytes(img[344:durableRootRecordHeaderV1]) ||
		!allZeroBytes(img[durableRootRecordHeaderV1:]) {
		return selectedRoot{}, errors.New("readonly: durable root record format invalid")
	}

	canonical := make([]byte, len(img))
	copy(canonical, img)
	clear(canonical[8:12])
	clear(canonical[312:344])
	digest := sha256.Sum256(canonical)
	if digest != meta.RootRecordDigest || !bytes.Equal(img[312:344], digest[:]) {
		return selectedRoot{}, errors.New("readonly: durable root record digest mismatch")
	}

	commitSeq := binary.LittleEndian.Uint64(img[32:40])
	durableSeq := binary.LittleEndian.Uint64(img[40:48])
	userRoot := binary.LittleEndian.Uint64(img[48:56])
	sysRoot := binary.LittleEndian.Uint64(img[56:64])
	totalPages := binary.LittleEndian.Uint64(img[64:72])

	if commitSeq != meta.CommitSeq || durableSeq != meta.DurableSeq || !bytes.Equal(img[280:312], meta.MetaProjectionDigest[:]) {
		return selectedRoot{}, errors.New("readonly: durable root record meta projection mismatch")
	}
	if totalPages == 0 || totalPages > physicalPageCount || userRoot == 0 {
		return selectedRoot{}, errors.New("readonly: durable root record bounds invalid")
	}

	return selectedRoot{
		commitSeq:        commitSeq,
		userRootPageID:   userRoot,
		systemRootPageID: sysRoot,
		totalPages:       totalPages,
	}, nil
}

func allZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func (db *DB) lookupSystemDictBytes(dictID uint64) ([]byte, error) {
	if db == nil || db.closed.Load() {
		return nil, ErrClosed
	}
	if dictID == 0 || db.sysTree == nil {
		return nil, fmt.Errorf("%w: dictID=%d", ErrMissingDict, dictID)
	}
	if cached, ok := db.dictCache.Load(dictID); ok {
		return cached.([]byte), nil
	}

	key := make([]byte, len("dict/bytes/")+8)
	copy(key, "dict/bytes/")
	binary.BigEndian.PutUint64(key[len("dict/bytes/"):], dictID)

	entry, err := db.sysTree.GetEntry(key)
	if err != nil {
		if errors.Is(err, tree.ErrKeyNotFound) {
			return nil, fmt.Errorf("%w: dictID=%d", ErrMissingDict, dictID)
		}
		return nil, err
	}
	if entry.Flags&node.FlagTombstone != 0 {
		return nil, fmt.Errorf("%w: dictID=%d", ErrMissingDict, dictID)
	}

	var out []byte
	if entry.Flags&node.FlagPointer != 0 {
		val, err := db.vlog.Read(entry.ValuePtr)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(val)
		if binary.BigEndian.Uint64(sum[:8]) != dictID {
			return nil, fmt.Errorf("readonly: dict %d sha256 mismatch", dictID)
		}
		out = val
	} else {
		if len(entry.Value) == 0 {
			return nil, fmt.Errorf("readonly: dict %d empty inline entry", dictID)
		}
		switch entry.Value[0] {
		case systemDictEncodingInline:
			out = append([]byte(nil), entry.Value[1:]...)
			sum := sha256.Sum256(out)
			if binary.BigEndian.Uint64(sum[:8]) != dictID {
				return nil, fmt.Errorf("readonly: dict %d inline sha256 mismatch", dictID)
			}
		case systemDictEncodingChunked:
			if len(entry.Value) != systemDictChunkHeaderSize {
				return nil, fmt.Errorf("readonly: dict %d invalid chunk header length %d", dictID, len(entry.Value))
			}
			chunkCount := binary.LittleEndian.Uint32(entry.Value[1:5])
			totalLen := binary.LittleEndian.Uint32(entry.Value[5:9])
			if totalLen > maxSystemDictBytes {
				return nil, fmt.Errorf("readonly: dict %d exceeds max size %d", dictID, maxSystemDictBytes)
			}
			var wantSum [32]byte
			copy(wantSum[:], entry.Value[9:41])
			if binary.BigEndian.Uint64(wantSum[:8]) != dictID {
				return nil, fmt.Errorf("readonly: dict %d chunk header sha256 prefix mismatch", dictID)
			}
			out = make([]byte, 0, totalLen)
			chunkKey := make([]byte, len("dict/chunk/")+8+1+4)
			copy(chunkKey, "dict/chunk/")
			binary.BigEndian.PutUint64(chunkKey[len("dict/chunk/"):], dictID)
			chunkKey[len("dict/chunk/")+8] = '/'
			for i := uint32(0); i < chunkCount; i++ {
				binary.BigEndian.PutUint32(chunkKey[len("dict/chunk/")+9:], i)
				ce, err := db.sysTree.GetEntry(chunkKey)
				if err != nil {
					return nil, fmt.Errorf("readonly: dict %d chunk %d/%d: %w", dictID, i, chunkCount, err)
				}
				if ce.Flags&node.FlagTombstone != 0 || ce.Flags&node.FlagPointer != 0 {
					return nil, fmt.Errorf("readonly: dict %d chunk %d/%d invalid flags", dictID, i, chunkCount)
				}
				out = append(out, ce.Value...)
			}
			if uint32(len(out)) != totalLen || sha256.Sum256(out) != wantSum {
				return nil, fmt.Errorf("readonly: dict %d chunked sha256 mismatch", dictID)
			}
		default:
			return nil, fmt.Errorf("readonly: dict %d unsupported encoding %d", dictID, entry.Value[0])
		}
	}

	actual, _ := db.dictCache.LoadOrStore(dictID, out)
	return actual.([]byte), nil
}
