//go:build darwin

package commitlog

import (
	"os"

	"golang.org/x/sys/unix"
)

func decodeDarwinFSTypeName(raw []byte) string {
	for i, c := range raw {
		if c == 0 {
			return string(raw[:i])
		}
	}
	return string(raw)
}

func walProbeFilesystem(file *os.File) (walFilesystemProbe, error) {
	if file == nil {
		return walFilesystemProbe{}, os.ErrInvalid
	}
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(file.Fd()), &stat); err != nil {
		return walFilesystemProbe{}, err
	}
	name := decodeDarwinFSTypeName(stat.Fstypename[:])
	return walFilesystemProbe{
		kind:   uint64(stat.Type),
		memory: name == "tmpfs",
		apfs:   name == "apfs",
	}, nil
}

func walFilesystemType(file *os.File) (uint64, error) {
	probe, err := walProbeFilesystem(file)
	if err != nil {
		return 0, err
	}
	return probe.kind, nil
}

func walIsExt4Mount(_ *os.File, _ uint64) bool {
	return false
}
