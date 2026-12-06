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
	defaultChunkSize               = 64 * 1024 * 1024
	durableRootRecordHeaderV1      = 384
	dependencyManifestPageHeaderV1 = 96
	dependencyManifestPayloadV1    = page.PageSize - dependencyManifestPageHeaderV1
	maxDependencyManifestBytesV1   = 64 << 20

	systemDictEncodingInline  byte = 0x00
	systemDictEncodingChunked byte = 0x01
	systemDictChunkHeaderSize      = 1 + 4 + 4 + 32
	maxSystemDictBytes             = 64 << 20
)

var (
	durableRootRecordMagicV1      = [8]byte{'D', 'R', 'O', 'O', 'T', 'V', '1', 0}
	dependencyManifestPageMagicV1 = [8]byte{'D', 'P', 'M', 'P', 'G', 'V', '1', 0}
	dependencyManifestBodyMagicV1 = [8]byte{'D', 'P', 'M', 'A', 'N', 'V', '1', 0}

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

	// Durable root dependency closure metadata (zero for legacy meta pages).
	manifestFirstPage uint64
	manifestByteLen   uint64
	manifestEntries   uint32
	manifestPages     uint32
	manifestDigest    [32]byte

	dirRootPageID    uint64
	dirPhysicalCount uint64
	dirLogicalCount  uint64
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

	root, err := selectRoot(p, vs)
	if err != nil {
		return cleanup(err)
	}
	if root.totalPages > 0 && root.totalPages <= p.PageCount() {
		p.SetPageCount(root.totalPages)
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

func selectRoot(p *pager.Pager, vs *vlogStore) (selectedRoot, error) {
	pageCount := p.PageCount()
	if pageCount < 2 {
		return selectedRoot{}, fmt.Errorf("%w: index has %d pages", ErrNoValidMeta, pageCount)
	}

	var (
		durableCands []selectedRoot
		legacyCands  []selectedRoot
		lastErr      error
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
				lastErr = recErr
				continue
			}
			durableCands = append(durableCands, rec)
			continue
		}
		if errors.Is(err, page.ErrDurableMetaLegacyFormat) {
			legacy := page.DecodeMetaBodyCommandWALV1(body)
			if legacy.UserRootPageID == 0 || (legacy.TotalPages != 0 && legacy.TotalPages > pageCount) {
				continue
			}
			legacyCands = append(legacyCands, selectedRoot{
				commitSeq:        legacy.CommitSeq,
				userRootPageID:   legacy.UserRootPageID,
				systemRootPageID: legacy.SystemRootPageID,
				totalPages:       legacy.TotalPages,
			})
		}
	}

	sortCandidatesDesc := func(cands []selectedRoot) {
		if len(cands) == 2 && cands[1].commitSeq > cands[0].commitSeq {
			cands[0], cands[1] = cands[1], cands[0]
		}
	}
	sortCandidatesDesc(durableCands)
	sortCandidatesDesc(legacyCands)

	for _, cand := range durableCands {
		if err := validateRootClosure(p, vs, cand, pageCount); err == nil {
			return cand, nil
		} else {
			lastErr = err
		}
	}
	if len(durableCands) == 0 {
		for _, cand := range legacyCands {
			if err := validateRootClosure(p, vs, cand, pageCount); err == nil {
				return cand, nil
			} else {
				lastErr = err
			}
		}
	}
	if lastErr != nil {
		return selectedRoot{}, fmt.Errorf("%w: %v", ErrNoValidMeta, lastErr)
	}
	return selectedRoot{}, ErrNoValidMeta
}

func validateRootClosure(p *pager.Pager, vs *vlogStore, cand selectedRoot, physicalPageCount uint64) error {
	limit := cand.totalPages
	if limit == 0 {
		limit = physicalPageCount
	}
	if limit > physicalPageCount || limit < 2 {
		return errors.New("readonly: candidate page limit out of bounds")
	}
	if err := validateBTreeRootPage(p, cand.userRootPageID, limit); err != nil {
		return fmt.Errorf("readonly: user root page %d invalid: %w", cand.userRootPageID, err)
	}
	if cand.systemRootPageID != 0 {
		if err := validateBTreeRootPage(p, cand.systemRootPageID, limit); err != nil {
			return fmt.Errorf("readonly: system root page %d invalid: %w", cand.systemRootPageID, err)
		}
	}
	if cand.manifestFirstPage != 0 {
		if err := validateDependencyManifestV1(p, vs, cand, limit); err != nil {
			return err
		}
	}
	if cand.dirRootPageID != 0 {
		if err := validateDependencyDirectoryV2(p, vs, cand, limit); err != nil {
			return err
		}
	}
	return nil
}

func validateBTreeRootPage(p *pager.Pager, pageID, pageLimit uint64) error {
	if pageID < 2 || pageID >= pageLimit {
		return errors.New("page id out of bounds")
	}
	img, err := p.Get(pageID)
	if err != nil {
		return err
	}
	if len(img) != page.PageSize {
		return errors.New("invalid page size")
	}
	if !page.VerifyChecksumNonMutating(img) {
		return errors.New("checksum mismatch")
	}
	header := page.DecodeHeader(img)
	if header.PageID != pageID {
		return errors.New("page id header mismatch")
	}
	n := node.NewNodeView(img)
	pt := n.Type()
	if pt != page.PageTypeLeaf && pt != page.PageTypeInternal {
		return fmt.Errorf("unexpected root page type %d", pt)
	}
	return nil
}

func validateDependencyManifestV1(p *pager.Pager, vs *vlogStore, cand selectedRoot, pageLimit uint64) error {
	if cand.manifestFirstPage < 2 || cand.manifestByteLen < 16 || cand.manifestByteLen > maxDependencyManifestBytesV1 ||
		cand.manifestPages == 0 || cand.manifestDigest == ([32]byte{}) {
		return errors.New("readonly: dependency manifest ref invalid")
	}
	wantPages := (cand.manifestByteLen + dependencyManifestPayloadV1 - 1) / dependencyManifestPayloadV1
	if uint64(cand.manifestPages) != wantPages || cand.manifestFirstPage > pageLimit || uint64(cand.manifestPages) > pageLimit-cand.manifestFirstPage {
		return errors.New("readonly: dependency manifest pages out of bounds")
	}
	payload := make([]byte, 0, int(cand.manifestByteLen))
	for idx := uint32(0); idx < cand.manifestPages; idx++ {
		pid := cand.manifestFirstPage + uint64(idx)
		img, err := p.Get(pid)
		if err != nil {
			return fmt.Errorf("readonly: read dependency manifest page %d: %w", pid, err)
		}
		if len(img) != page.PageSize || !page.VerifyChecksumNonMutating(img) {
			return fmt.Errorf("readonly: dependency manifest page %d checksum invalid", pid)
		}
		header := page.DecodeHeader(img)
		if header.PageID != pid || page.PageType(header.Flags) != page.PageTypeDependencyManifest || header.Count != 0 ||
			!bytes.Equal(img[16:24], dependencyManifestPageMagicV1[:]) ||
			binary.LittleEndian.Uint16(img[24:26]) != 1 ||
			binary.LittleEndian.Uint16(img[26:28]) != dependencyManifestPageHeaderV1 ||
			binary.LittleEndian.Uint32(img[28:32]) != idx ||
			binary.LittleEndian.Uint32(img[32:36]) != cand.manifestPages ||
			binary.LittleEndian.Uint32(img[36:40]) != cand.manifestEntries ||
			binary.LittleEndian.Uint64(img[40:48]) != cand.manifestByteLen ||
			!bytes.Equal(img[56:88], cand.manifestDigest[:]) ||
			!allZeroBytes(img[92:96]) {
			return fmt.Errorf("readonly: dependency manifest page %d header invalid", pid)
		}
		wantNext := uint64(0)
		if idx+1 < cand.manifestPages {
			wantNext = pid + 1
		}
		chunkLen := binary.LittleEndian.Uint32(img[88:92])
		remaining := cand.manifestByteLen - uint64(len(payload))
		wantChunk := uint64(dependencyManifestPayloadV1)
		if remaining < wantChunk {
			wantChunk = remaining
		}
		if binary.LittleEndian.Uint64(img[48:56]) != wantNext || uint64(chunkLen) != wantChunk ||
			!allZeroBytes(img[dependencyManifestPageHeaderV1+int(chunkLen):]) {
			return fmt.Errorf("readonly: dependency manifest page %d chain invalid", pid)
		}
		payload = append(payload, img[dependencyManifestPageHeaderV1:dependencyManifestPageHeaderV1+int(chunkLen)]...)
	}
	if uint64(len(payload)) != cand.manifestByteLen || sha256.Sum256(payload) != cand.manifestDigest {
		return errors.New("readonly: dependency manifest digest mismatch")
	}
	if len(payload) < 16 || !bytes.Equal(payload[0:8], dependencyManifestBodyMagicV1[:]) ||
		binary.LittleEndian.Uint16(payload[8:10]) != 1 ||
		binary.LittleEndian.Uint16(payload[10:12]) != 16 ||
		binary.LittleEndian.Uint32(payload[12:16]) != cand.manifestEntries {
		return errors.New("readonly: dependency manifest body header invalid")
	}
	off := 16
	for i := uint32(0); i < cand.manifestEntries; i++ {
		if off+4 > len(payload) {
			return errors.New("readonly: dependency manifest entry truncated")
		}
		entryLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if entryLen <= 0 || off+entryLen > len(payload) {
			return errors.New("readonly: dependency manifest entry length invalid")
		}
		if err := validateDependencyEntryBytes(vs, payload[off:off+entryLen]); err != nil {
			return err
		}
		off += entryLen
	}
	if off != len(payload) {
		return errors.New("readonly: dependency manifest trailing bytes")
	}
	return nil
}

func validateDependencyDirectoryV2(p *pager.Pager, vs *vlogStore, cand selectedRoot, pageLimit uint64) error {
	if err := validateBTreeRootPage(p, cand.dirRootPageID, pageLimit); err != nil {
		return fmt.Errorf("readonly: dependency directory root %d invalid: %w", cand.dirRootPageID, err)
	}
	dirTree := tree.NewWithPageLimit(p, vs, cand.dirRootPageID, pageLimit)
	it := dirTree.Iterator(nil, nil)
	defer func() { _ = it.Close() }()

	var physCount, logCount uint64
	for ; it.Valid(); it.Next() {
		k := it.Key()
		if len(k) == 0 {
			return errors.New("readonly: dependency directory empty key")
		}
		switch k[0] {
		case 1: // physical dependency record
			physCount++
			if err := validateDependencyEntryBytes(vs, it.Value()); err != nil {
				return err
			}
		case 2: // logical obligation record
			logCount++
		default:
			return fmt.Errorf("readonly: dependency directory unknown key tag %d", k[0])
		}
	}
	if err := it.Error(); err != nil {
		return fmt.Errorf("readonly: dependency directory walk failed: %w", err)
	}
	if physCount != cand.dirPhysicalCount || logCount != cand.dirLogicalCount {
		return fmt.Errorf("readonly: dependency directory count mismatch (got phys=%d log=%d, want phys=%d log=%d)",
			physCount, logCount, cand.dirPhysicalCount, cand.dirLogicalCount)
	}
	return nil
}

func validateDependencyEntryBytes(vs *vlogStore, data []byte) error {
	off := 0
	readU32 := func() (uint32, bool) {
		if off+4 > len(data) {
			return 0, false
		}
		v := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		return v, true
	}
	readU64 := func() (uint64, bool) {
		if off+8 > len(data) {
			return 0, false
		}
		v := binary.LittleEndian.Uint64(data[off : off+8])
		off += 8
		return v, true
	}
	readStr := func() (string, bool) {
		n, ok := readU32()
		if !ok || uint64(n) > uint64(len(data)-off) {
			return "", false
		}
		s := string(data[off : off+int(n)])
		off += int(n)
		return s, true
	}
	skip := func(n int) bool {
		if n < 0 || n > len(data)-off {
			return false
		}
		off += n
		return true
	}

	kind, ok := readStr()
	if !ok {
		return errors.New("readonly: dependency entry missing kind")
	}
	if _, ok := readStr(); !ok { // lane
		return errors.New("readonly: dependency entry missing lane")
	}
	resourceID, ok := readStr()
	if !ok {
		return errors.New("readonly: dependency entry missing resourceID")
	}
	diagPath, ok := readStr()
	if !ok {
		return errors.New("readonly: dependency entry missing path")
	}
	if _, ok := readStr(); !ok { // platform
		return errors.New("readonly: dependency entry missing platform")
	}
	if !skip(8 + 16 + 8 + 8 + 32) { // volume, object, identityGen, gen, digest
		return errors.New("readonly: dependency entry identity truncated")
	}
	frontierBytes, ok := readU64()
	if !ok {
		return errors.New("readonly: dependency entry missing frontier bytes")
	}

	if kind != "value-log" && kind != "outer-leaf-log" {
		return nil
	}
	fileID, ok := ParseSegmentFileID(diagPath)
	if !ok {
		fileID, ok = ParseSegmentFileID(resourceID)
	}
	if !ok {
		return fmt.Errorf("readonly: dependency %s (%q / %q) has unparseable segment file id", kind, diagPath, resourceID)
	}
	if !vs.hasSegmentWithMinSize(fileID, frontierBytes) {
		return fmt.Errorf("readonly: dependency %s segment %d (%q) missing or truncated below %d bytes", kind, fileID, diagPath, frontierBytes)
	}
	return nil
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

	rec := selectedRoot{
		commitSeq:        commitSeq,
		userRootPageID:   userRoot,
		systemRootPageID: sysRoot,
		totalPages:       totalPages,
	}
	if version == 2 {
		if !allZeroBytes(img[200:232]) {
			return selectedRoot{}, errors.New("readonly: durable root record v2 digest non-zero")
		}
		rec.dirRootPageID = binary.LittleEndian.Uint64(img[176:184])
		rec.dirPhysicalCount = binary.LittleEndian.Uint64(img[184:192])
		rec.dirLogicalCount = binary.LittleEndian.Uint64(img[192:200])
		if rec.dirRootPageID == 0 {
			return selectedRoot{}, errors.New("readonly: durable root record v2 missing directory root")
		}
	} else {
		rec.manifestFirstPage = binary.LittleEndian.Uint64(img[176:184])
		rec.manifestByteLen = binary.LittleEndian.Uint64(img[184:192])
		rec.manifestEntries = binary.LittleEndian.Uint32(img[192:196])
		rec.manifestPages = binary.LittleEndian.Uint32(img[196:200])
		copy(rec.manifestDigest[:], img[200:232])
	}
	return rec, nil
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
