//go:build (!amd64 && !arm64) || purego || noasm

package node

func searchLeafColumnarV2BE8Asm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, target uint64) (idx int, found int) {
	return -1, 0
}

func searchLeafPlainBE8Asm(data *byte, dataLen int, count int, target uint64) (idx int, found int) {
	return -1, 0
}
