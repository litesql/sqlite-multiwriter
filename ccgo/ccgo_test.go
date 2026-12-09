//go:build (linux || windows) && amd64

package multiwriter

import (
	"testing"
	"unsafe"

	"modernc.org/libc"
)

func TestAtomicPointerHelpers(t *testing.T) {
	tls := libc.NewTLS()
	defer tls.Close()

	memory := libc.Xmalloc(tls, 32)
	if memory == 0 {
		t.Fatal("libc.Xmalloc() returned NULL")
	}
	defer libc.Xfree(tls, memory)

	target, expected, desired := memory, memory+8, memory+16
	*(*uintptr)(unsafe.Pointer(target)) = 11
	*(*uintptr)(unsafe.Pointer(expected)) = 11
	*(*uintptr)(unsafe.Pointer(desired)) = 17
	if got := __atomic_compare_exchangeUintptr(tls, target, expected, desired, 0, 0, 0); got != 1 {
		t.Fatalf("compare-exchange success result = %d, want 1", got)
	}
	if got := *(*uintptr)(unsafe.Pointer(target)); got != 17 {
		t.Fatalf("value after successful compare-exchange = %d, want 17", got)
	}

	*(*uintptr)(unsafe.Pointer(expected)) = 11
	if got := __atomic_compare_exchangeUintptr(tls, target, expected, desired, 0, 0, 0); got != 0 {
		t.Fatalf("compare-exchange failure result = %d, want 0", got)
	}
	if got := *(*uintptr)(unsafe.Pointer(expected)); got != 17 {
		t.Fatalf("expected value after failed compare-exchange = %d, want 17", got)
	}
}

func TestPthreadOnceHelper(t *testing.T) {
	tls := libc.NewTLS()
	defer tls.Close()

	once := libc.Xmalloc(tls, 4)
	if once == 0 {
		t.Fatal("libc.Xmalloc() returned NULL")
	}
	defer libc.Xfree(tls, once)
	defer ccgoOnce.Delete(once)

	calls := 0
	init := func(*libc.TLS) { calls++ }
	callback := __ccgo_fp(init)
	if rc := pthread_once(tls, once, callback); rc != 0 {
		t.Fatalf("pthread_once() = %d, want 0", rc)
	}
	if rc := pthread_once(tls, once, callback); rc != 0 {
		t.Fatalf("second pthread_once() = %d, want 0", rc)
	}
	if calls != 1 {
		t.Fatalf("initializer calls = %d, want 1", calls)
	}
}
