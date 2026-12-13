//go:build cgo && !linux

package multiwriter_test

func isTmpfs(_ string) bool {
	return false
}
