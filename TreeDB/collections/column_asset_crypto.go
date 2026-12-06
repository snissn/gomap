package collections

import (
	"bytes"
	"fmt"
	"os"

	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
)

const (
	columnAssetEncryptedHeaderLen = 5
	columnAssetEncryptedVersion   = byte(1)
	columnAssetEncryptedOverhead  = int64(columnAssetEncryptedHeaderLen + crypto.FrameOverhead)
)

var columnAssetEncryptedMagic = [4]byte{'T', 'C', 'A', 'E'}

// RegisterColumnAssetCipher associates an optional FrameCipher with rootDir for
// transparent encrypt-after-compress .tca column-asset block writes and reads.
// Passing nil unregisters any cipher for rootDir.
func RegisterColumnAssetCipher(rootDir string, fc *crypto.FrameCipher) {
	crypto.RegisterDirCipher(rootDir, fc)
}

// UnregisterColumnAssetCipher removes any FrameCipher association for rootDir.
func UnregisterColumnAssetCipher(rootDir string) {
	crypto.UnregisterDirCipher(rootDir)
}

func columnAssetCipherForRoot(rootDir string) *crypto.FrameCipher {
	return crypto.DirCipher(rootDir)
}

func hasColumnAssetEncryptedMagic(raw []byte) bool {
	return len(raw) >= columnAssetEncryptedHeaderLen &&
		raw[0] == columnAssetEncryptedMagic[0] &&
		raw[1] == columnAssetEncryptedMagic[1] &&
		raw[2] == columnAssetEncryptedMagic[2] &&
		raw[3] == columnAssetEncryptedMagic[3] &&
		raw[4] == columnAssetEncryptedVersion
}

func hasColumnAssetEncryptedEnvelope(raw []byte) bool {
	return len(raw) >= columnAssetEncryptedHeaderLen+crypto.FrameOverhead &&
		hasColumnAssetEncryptedMagic(raw)
}

func columnAssetMatchesDecryptedRefLen(plainLen int64, ref ColumnAssetRef) bool {
	return plainLen == ref.Length || plainLen+columnAssetEncryptedOverhead == ref.Length
}

func columnAssetMatchesLogicalBytes(plainLen, assetBytes int64, ref ColumnAssetRef) bool {
	if !columnAssetMatchesDecryptedRefLen(plainLen, ref) {
		return false
	}
	return plainLen == assetBytes || plainLen+columnAssetEncryptedOverhead == assetBytes
}

func acquireColumnVectorGraphSectionHandle(
	rootDir string,
	ref ColumnAssetRef,
	sectionOffset int64,
	sectionLength int64,
	manager *mappedresource.Manager,
	key mappedresource.Key,
	scope mappedresource.Scope,
	opts mappedresource.AcquireOptions,
	access *columnVectorGraphSourceAccess,
) (*mappedresource.Handle, error) {
	if columnAssetCipherForRoot(rootDir) != nil || columnAssetIsEncryptedOnDisk(rootDir, ref) {
		var sectionBytes []byte
		if err := withColumnVectorGraphSourceAsset(access, nil, rootDir, ref, opts.Reason, func(raw []byte) error {
			plain := raw
			if hasColumnAssetEncryptedEnvelope(raw) {
				var decErr error
				plain, decErr = OpenColumnAssetBlock(columnAssetCipherForRoot(rootDir), ref.FileID, ref.Offset, raw)
				if decErr != nil {
					return decErr
				}
			}
			relOff := sectionOffset - ref.Offset
			if relOff < 0 || sectionLength < 0 || relOff+sectionLength > int64(len(plain)) {
				return fmt.Errorf("collections: decrypted section range [%d:%d] outside asset length=%d", relOff, relOff+sectionLength, len(plain))
			}
			sectionBytes = bytes.Clone(plain[relOff : relOff+sectionLength])
			return nil
		}); err != nil {
			return nil, err
		}
		return manager.AcquireBytes(key, scope, mappedresource.SourceHeapCopy, sectionBytes, opts)
	}
	if access != nil {
		return access.acquireRange(nil, rootDir, ref, manager, key, scope, opts)
	}
	path, pathErr := columnAssetSegmentPath(rootDir, ref)
	if pathErr != nil {
		return nil, pathErr
	}
	opts.ResourcePath = path
	return manager.AcquireFileRange(key, scope, path, opts)
}

func columnAssetMatchesDecryptedRef(raw []byte, ref ColumnAssetRef) (encrypted bool, ok bool) {
	if int64(len(raw)) == ref.Length {
		return false, true
	}
	if int64(len(raw))+columnAssetEncryptedOverhead == ref.Length {
		return true, true
	}
	return false, false
}

// SealColumnAssetBlock encrypts a .tca asset payload with AAD bound to
// (file_kind="tca", asset_id=fileID, block_offset=blockOffset).
// When fc is nil, payload is returned unchanged with zero overhead.
func SealColumnAssetBlock(fc *crypto.FrameCipher, fileID uint32, blockOffset int64, payload []byte) ([]byte, error) {
	if fc == nil {
		return payload, nil
	}
	var aadBuf [20]byte
	aad := crypto.AppendTCAAAD(aadBuf[:0], uint64(fileID), uint64(blockOffset))
	dst := make([]byte, columnAssetEncryptedHeaderLen, columnAssetEncryptedHeaderLen+len(payload)+fc.Overhead())
	copy(dst[:4], columnAssetEncryptedMagic[:])
	dst[4] = columnAssetEncryptedVersion
	return fc.SealFrame(dst, payload, aad)
}

// OpenColumnAssetBlock decrypts an encrypted .tca asset block, failing closed
// with crypto.ErrMissingKeyRing when fc is nil. Unencrypted blocks are returned
// unchanged with zero overhead.
func OpenColumnAssetBlock(fc *crypto.FrameCipher, fileID uint32, blockOffset int64, raw []byte) ([]byte, error) {
	if !hasColumnAssetEncryptedEnvelope(raw) {
		return raw, nil
	}
	if fc == nil {
		return nil, crypto.ErrMissingKeyRing
	}
	var aadBuf [20]byte
	aad := crypto.AppendTCAAAD(aadBuf[:0], uint64(fileID), uint64(blockOffset))
	return fc.OpenFrame(nil, raw[columnAssetEncryptedHeaderLen:], aad)
}

// columnAssetIsEncryptedOnDisk probes the first 5 bytes of ref on disk to check
// whether this specific asset carries the TCAE\x01 encrypted envelope header
// (so mixed plaintext + encrypted databases never miscompute logical lengths).
func columnAssetIsEncryptedOnDisk(rootDir string, ref ColumnAssetRef) bool {
	if ref.Length < columnAssetEncryptedOverhead {
		return false
	}
	path, err := columnAssetSegmentPath(rootDir, ref)
	if err != nil {
		return false
	}
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	var hdr [columnAssetEncryptedHeaderLen]byte
	n, err := f.ReadAt(hdr[:], ref.Offset)
	if err != nil || n < columnAssetEncryptedHeaderLen {
		return false
	}
	return hasColumnAssetEncryptedMagic(hdr[:])
}
