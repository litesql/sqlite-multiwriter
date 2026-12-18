//go:build cgo

// Package multiwriter auto-loads the sqlite-multiwriter extension and registers
// the "multiwriter" VFS on the github.com/litesql/go-sqlite3 driver.
//
// Import with a blank identifier to register automatically at startup:
//
//	import (
//		_ "github.com/litesql/go-sqlite3"
//		_ "github.com/litesql/sqlite-multiwriter/cgo"
//	)
package multiwriter

/*
#cgo CFLAGS: -std=gnu11 -O2 -w -I${SRCDIR}/../src -I${SRCDIR}/../third_party/sqlite -DSQLITE_DISABLE_PAGECACHE_OVERFLOW_STATS
#cgo linux CFLAGS: -D_GNU_SOURCE
#cgo android CFLAGS: -D_GNU_SOURCE
#cgo windows CFLAGS: -D_FILE_OFFSET_BITS=64 -D__USE_MINGW_ANSI_STDIO=1
#cgo linux LDFLAGS: -lpthread -lm -ldl
#cgo android LDFLAGS: -lm -ldl -llog
#cgo darwin LDFLAGS: -lpthread -lm
#cgo freebsd openbsd netbsd dragonfly solaris LDFLAGS: -lpthread -lm
#cgo windows LDFLAGS: -Wl,-Bstatic -lpthread -Wl,-Bdynamic -lm

#include "mw_cgo.h"
*/
import "C"

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	sqlite3 "github.com/litesql/go-sqlite3"
)

var (
	registerMu   sync.Mutex
	registerMode int // 0 = unregistered, 1 = registered, 2 = registered as default VFS
)

func init() {
	if err := Register(false); err != nil {
		panic(err)
	}
}

// Register installs the sqlite-multiwriter auto-extension and registers the
// "multiwriter" VFS in github.com/litesql/go-sqlite3. If makeDefault is true, it
// becomes the default VFS for all SQLite connections in this process.
func Register(makeDefault bool) error {
	registerMu.Lock()
	defer registerMu.Unlock()

	want := 1
	if makeDefault {
		want = 2
	}
	if registerMode >= want {
		return nil
	}

	makeDef := C.int(0)
	if makeDefault {
		makeDef = 1
	}
	if rc := C.mw_cgo_register(makeDef); rc != 0 {
		return fmt.Errorf("multiwriter: register failed: rc=%d", int(rc))
	}
	registerMode = want
	return nil
}

// Version returns the sqlite-multiwriter engine version string (e.g. "0.7.0").
func Version() string {
	return C.GoString(C.mw_cgo_version())
}

// IsBusy reports whether err is a SQLite busy or snapshot-conflict error
// (such as SQLITE_BUSY or SQLITE_BUSY_SNAPSHOT) that the application should
// handle by rolling back and retrying the whole transaction.
func IsBusy(err error) bool {
	if err == nil {
		return false
	}
	var serr sqlite3.Error
	if errors.As(err, &serr) {
		if serr.Code == sqlite3.ErrBusy || serr.ExtendedCode == sqlite3.ErrBusySnapshot {
			return true
		}
	}
	var errno sqlite3.ErrNo
	if errors.As(err, &errno) && errno == sqlite3.ErrBusy {
		return true
	}
	var extErrno sqlite3.ErrNoExtended
	if errors.As(err, &extErrno) && (extErrno == sqlite3.ErrBusySnapshot || sqlite3.ErrNo(extErrno&0xff) == sqlite3.ErrBusy) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "SQLITE_BUSY") || strings.Contains(msg, "database is locked")
}
