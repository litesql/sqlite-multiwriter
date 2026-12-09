//go:build (linux || windows) && amd64

package multiwriter

import (
	"sync"
	"sync/atomic"
	"unsafe"

	"modernc.org/libc"
)

var ccgoFence uint32
var ccgoOnce sync.Map

func __atomic_signal_fence(_ *libc.TLS, _ int32) {
	atomic.AddUint32(&ccgoFence, 0)
}

func __atomic_thread_fence(_ *libc.TLS, _ int32) {
	atomic.AddUint32(&ccgoFence, 0)
}

func __atomic_loadUintptr(_ *libc.TLS, addr, result uintptr, _ int32) {
	value := atomic.LoadUintptr((*uintptr)(unsafe.Pointer(addr)))
	*(*uintptr)(unsafe.Pointer(result)) = value
}

func __atomic_compare_exchangeUintptr(_ *libc.TLS, addr, expectedAddr, desiredAddr uintptr, _ int32, _, _ int32) int32 {
	ptr := (*uintptr)(unsafe.Pointer(addr))
	expected := (*uintptr)(unsafe.Pointer(expectedAddr))
	desired := *(*uintptr)(unsafe.Pointer(desiredAddr))
	for {
		current := atomic.LoadUintptr(ptr)
		if current != *expected {
			*expected = current
			return 0
		}
		if atomic.CompareAndSwapUintptr(ptr, current, desired) {
			return 1
		}
	}
}

func pthread_once(tls *libc.TLS, once, init uintptr) int32 {
	value, _ := ccgoOnce.LoadOrStore(once, new(sync.Once))
	value.(*sync.Once).Do(func() {
		callback := *(*func(*libc.TLS))(unsafe.Pointer(&struct{ p uintptr }{init}))
		callback(tls)
	})
	return 0
}
