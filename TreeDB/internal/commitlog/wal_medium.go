package commitlog

import "os"

type walFilesystemProbe struct {
	kind   uint64
	memory bool
	apfs   bool
}

// walContainerSelection is cold diagnostic metadata for one exact segment. It
// never authorizes a sync or changes how an existing segment is decoded.
type walContainerSelection struct {
	fixed          bool
	reason         string
	filesystemType uint64
	memory         bool
	ext4Stream     bool
	apfsStream     bool
	bulkStream     bool
}

func walContainerName(fixed bool) string {
	if fixed {
		return "fixed"
	}
	return "stream"
}

func existingWALContainer(file *os.File, state *fixedWAL, production, preferExt4Stream bool) walContainerSelection {
	selected := walContainerSelection{
		fixed:  state != nil,
		reason: "existing_format",
	}
	if state != nil && production {
		if preferExt4Stream && IsExt4WALFilesystem(file) {
			selected.ext4Stream = true
		} else if walIsAPFSMount(file) {
			selected.apfsStream = true
		}
	}
	return selected
}

func selectWALContainer(file *os.File, capacity int64, production, preferExt4Stream bool) walContainerSelection {
	selected := walContainerSelection{fixed: capacity > 0 && FixedWALCreationSupported(), reason: "explicit_stream"}
	if selected.fixed {
		selected.reason = "explicit_fixed"
	}
	if !production {
		return selected
	}
	probe, err := walProbeFilesystem(file)
	ext4Stream := preferExt4Stream && err == nil && walIsExt4Mount(file, probe.kind)
	return productionWALContainer(capacity, FixedWALCreationSupported(), probe.kind, err, ext4Stream, err == nil && probe.apfs, err == nil && probe.memory)
}

func bulkStreamWALContainer(file *os.File) walContainerSelection {
	probe, err := walProbeFilesystem(file)
	if err == nil && probe.memory {
		return walContainerSelection{
			fixed:          false,
			reason:         "memory_filesystem",
			filesystemType: probe.kind,
			memory:         true,
		}
	}
	if err == nil && probe.apfs {
		return walContainerSelection{
			fixed:          false,
			reason:         "apfs_stream",
			filesystemType: probe.kind,
			apfsStream:     true,
		}
	}
	selected := walContainerSelection{
		fixed:      false,
		reason:     "bulk_pressure_stream",
		bulkStream: true,
	}
	if err == nil {
		selected.filesystemType = probe.kind
	}
	return selected
}

func productionWALContainer(capacity int64, supported bool, kind uint64, probeErr error, ext4Stream, apfsStream, memoryFS bool) walContainerSelection {
	selected := walContainerSelection{fixed: capacity > 0 && supported, filesystemType: kind}
	if !supported {
		selected.reason = "platform_stream"
		return selected
	}
	if probeErr != nil {
		selected.reason = "filesystem_probe_error"
		return selected
	}
	if ext4Stream {
		selected.fixed = false
		selected.ext4Stream = true
		selected.reason = "ext4_stream"
		return selected
	}
	if apfsStream {
		selected.fixed = false
		selected.apfsStream = true
		selected.reason = "apfs_stream"
		return selected
	}
	selected.memory = memoryFS || walMemoryFilesystem(kind)
	if selected.memory {
		selected.fixed = false
		selected.reason = "memory_filesystem"
	} else {
		selected.reason = "persistent_or_unknown_filesystem"
	}
	return selected
}

// IsExt4WALFilesystem checks the actual retained WAL file or directory.
func IsExt4WALFilesystem(file *os.File) bool {
	kind, err := walFilesystemType(file)
	return err == nil && walIsExt4Mount(file, kind)
}

func walIsAPFSMount(file *os.File) bool {
	probe, err := walProbeFilesystem(file)
	return err == nil && probe.apfs
}

func walPrefersProductionStream(file *os.File) bool {
	probe, err := walProbeFilesystem(file)
	return err == nil && (probe.memory || probe.apfs)
}

// Only positively identified Linux memory filesystems change the default.
// Unknown filesystems and probe failures retain the supported fixed default.
func walMemoryFilesystem(kind uint64) bool {
	return kind == 0x01021994 || kind == 0x858458f6 // TMPFS_MAGIC, RAMFS_MAGIC
}
