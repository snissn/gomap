package valuelog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

type remoteSegmentSource struct {
	reader io.ReaderAt
	closer io.Closer
	size   int64
	path   string
}

func (s *remoteSegmentSource) ReadAt(p []byte, off int64) (int, error) {
	n, err := s.reader.ReadAt(p, off)
	if err == io.EOF && n == len(p) {
		return n, nil
	}
	return n, err
}

func (s *remoteSegmentSource) Name() string {
	if s == nil {
		return ""
	}
	return s.path
}

// IsRemote reports whether f is backed by a read-only io.ReaderAt rather than a
// local os.File on disk.
func (f *File) IsRemote() bool {
	return f != nil && f.remote != nil && f.remote.reader != nil
}

// RemoteSize returns the declared immutable byte size of a remote read-only
// segment (0 for local segments).
func (f *File) RemoteSize() int64 {
	if f == nil || f.remote == nil {
		return 0
	}
	return f.remote.size
}

// DisplayName returns the segment's OS filename when locally backed, or its
// configured diagnostic path for remote segments.
func (f *File) DisplayName() string {
	if f == nil {
		return ""
	}
	if f.File != nil {
		return f.File.Name()
	}
	return f.Path
}

// ReaderAt returns the underlying io.ReaderAt for f (either the remote reader
// or the local *os.File).
func (f *File) ReaderAt() io.ReaderAt {
	return f.readerAt()
}

func (f *File) readerAt() io.ReaderAt {
	if f == nil {
		return nil
	}
	if f.remote != nil && f.remote.reader != nil {
		return f.remote
	}
	if f.File != nil {
		return f.File
	}
	return nil
}

// ReadAt reads len(p) bytes from the segment starting at byte offset off,
// routing transparently to the remote io.ReaderAt when f is remote or the
// underlying os.File when local.
func (f *File) ReadAt(p []byte, off int64) (int, error) {
	return f.readAt(p, off)
}

func (f *File) readAt(p []byte, off int64) (int, error) {
	if f == nil {
		return 0, errors.New("valuelog: nil file")
	}
	if f.remote != nil && f.remote.reader != nil {
		return f.remote.ReadAt(p, off)
	}
	if f.File == nil {
		return 0, errors.New("valuelog: nil file")
	}
	return f.File.ReadAt(p, off)
}

// ParseSegmentFileID parses a value-log or leaf-log filename (or relative/full
// path ending in "value-l<lane>-<seq>.log") into its canonical FileID.
func ParseSegmentFileID(pathOrName string) (uint32, bool) {
	base := filepath.Base(strings.TrimSpace(pathOrName))
	if !strings.HasPrefix(base, "value-l") || !strings.HasSuffix(base, ".log") {
		return 0, false
	}
	body := strings.TrimSuffix(strings.TrimPrefix(base, "value-l"), ".log")
	dash := strings.IndexByte(body, '-')
	if dash <= 0 || dash >= len(body)-1 {
		return 0, false
	}
	lane64, err := strconv.ParseUint(body[:dash], 10, 32)
	if err != nil {
		return 0, false
	}
	seq64, err := strconv.ParseUint(body[dash+1:], 10, 32)
	if err != nil || seq64 == 0 {
		return 0, false
	}
	id, err := EncodeFileID(uint32(lane64), uint32(seq64))
	if err != nil {
		return 0, false
	}
	return id, true
}

// ErrRemoteSegmentImmutable is returned when a destructive maintenance path
// attempts to retire or delete an immutable remote-mounted segment.
var ErrRemoteSegmentImmutable = errors.New("valuelog: remote segment is immutable")

// HasRemoteSegment reports whether id is registered as a live read-only remote
// segment on m.
func (m *Manager) HasRemoteSegment(id uint32) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	f := m.files[id]
	ok := !m.closing && f != nil && !f.IsZombie.Load() && !f.closed.Load() && f.IsRemote()
	m.mu.RUnlock()
	return ok
}

// RemoteMaxSeqByLane returns the highest registered remote segment sequence per
// lane across all live remote segments on m.
func (m *Manager) RemoteMaxSeqByLane() map[uint32]uint32 {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closing {
		return nil
	}
	var maxByLane map[uint32]uint32
	for id, f := range m.files {
		if f == nil || f.IsZombie.Load() || f.closed.Load() || !f.IsRemote() {
			continue
		}
		lane, seq := DecodeFileID(id)
		if maxByLane == nil {
			maxByLane = make(map[uint32]uint32)
		}
		if seq > maxByLane[lane] {
			maxByLane[lane] = seq
		}
	}
	return maxByLane
}

// RemoteSegmentPathsAndFileIDs returns the diagnostic paths and FileIDs of all
// live remote segments registered on m.
func (m *Manager) RemoteSegmentPathsAndFileIDs() ([]string, []uint32) {
	if m == nil {
		return nil, nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closing {
		return nil, nil
	}
	var paths []string
	var fileIDs []uint32
	for id, f := range m.files {
		if f == nil || f.IsZombie.Load() || f.closed.Load() || !f.IsRemote() {
			continue
		}
		if f.Path != "" {
			paths = append(paths, f.Path)
		}
		if id != 0 {
			fileIDs = append(fileIDs, id)
		}
	}
	return paths, fileIDs
}

// RegisterRemoteReadOnlySegment registers an immutable remote segment backed by
// r (e.g., an HTTP Range or S3 block-cached io.ReaderAt) on a read-only Manager.
func (m *Manager) RegisterRemoteReadOnlySegment(fileID uint32, path string, size int64, r io.ReaderAt, c io.Closer) error {
	if m == nil {
		return errors.New("valuelog: nil manager")
	}
	if fileID == 0 {
		return errors.New("valuelog: invalid zero fileID for remote segment")
	}
	if r == nil {
		return fmt.Errorf("valuelog: nil reader for remote segment %d", fileID)
	}
	if size < 0 {
		return fmt.Errorf("valuelog: negative size %d for remote segment %d", size, fileID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing {
		return errors.New("valuelog: manager is closing")
	}
	if existing, ok := m.files[fileID]; ok && existing != nil && !existing.IsZombie.Load() && !existing.closed.Load() {
		return fmt.Errorf("valuelog: segment %d already registered", fileID)
	}
	var remoteObjID [16]byte
	binary.LittleEndian.PutUint32(remoteObjID[:4], fileID)
	vf := &File{
		ID:                           fileID,
		Path:                         path,
		manager:                      m,
		cipher:                       m.cipher,
		dictLookup:                   m.dictLookup,
		templateLookup:               m.templateLookup,
		templateDecodeOpts:           m.templateDecodeOpts,
		templateDefCache:             m.templateDefCache,
		compactLeafPayloadAllowed:    allowsCompactLeafLogPayload(fileID, path),
		compactLeafPayloadAllowedSet: true,
		groupedFrameCacheEntries:     m.groupedFrameCacheEntries,
		groupedFrameCacheMaxRaw:      m.groupedFrameCacheMaxRaw,
		groupedFrameCacheMaxBytes:    m.groupedFrameCacheMaxBytes,
		groupedFrameCacheBudget:      m.groupedFrameCacheBudget,
		stableIdentity: rootpublication.StableIdentity{
			Platform:   "remote",
			ObjectID:   remoteObjID,
			Generation: uint64(fileID),
		},
		remote: &remoteSegmentSource{
			reader: r,
			closer: c,
			size:   size,
			path:   path,
		},
	}
	vf.fileSize.Store(size)
	vf.verifiedFileSize.Store(size)
	m.fileAliases.Add(1)
	m.files[fileID] = vf
	return nil
}
