//go:build js && wasm

// Package browserfs is the Go side of the exclusive TreeDB OPFS mount used by
// the browser worker. Stock wasm_exec.js and Node's fs do not provide this ABI.
package browserfs

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"syscall"
	"syscall/js"
)

const fdPrefix = "/__treedb_fd/"

var ErrMountRequired = errors.New("treedb: mount the OPFS worker filesystem before opening TreeDB")

func Mounted() bool {
	fs := js.Global().Get("fs")
	if fs.Type() != js.TypeObject {
		return false
	}
	v := fs.Get("treedbOPFS")
	return v.Type() == js.TypeNumber && v.Int() == 1
}

// WithDescriptor holds the Go source descriptor through the asynchronous JS
// call. The virtual path names the open object, not its original path on disk.
func WithDescriptor(file *os.File, fn func(string) error) error {
	if !Mounted() {
		return ErrMountRequired
	}
	if file == nil {
		return os.ErrInvalid
	}
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var result error
	err = raw.Control(func(fd uintptr) {
		result = fn(fdPrefix + strconv.FormatUint(uint64(fd), 10))
	})
	if err != nil {
		return errors.Join(err, result)
	}
	return result
}

func Child(parent string, name string) (string, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
		return "", os.ErrInvalid
	}
	return parent + "/" + name, nil
}

// Open preserves a diagnostic name while the syscall path names an exact
// virtual descriptor. Only the syscall path provides authority.
func Open(path, diagnostic string, flags int, mode os.FileMode) (*os.File, error) {
	fd, err := syscall.Open(path, flags, uint32(mode.Perm()))
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: diagnostic, Err: err}
	}
	file := os.NewFile(uintptr(fd), diagnostic)
	if file == nil {
		return nil, errors.Join(os.ErrInvalid, syscall.Close(fd))
	}
	return file, nil
}
