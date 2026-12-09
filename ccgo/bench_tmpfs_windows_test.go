//go:build !linux && windows && amd64

package multiwriter_test

func isTmpfs(_ string) bool {
	return false
}
