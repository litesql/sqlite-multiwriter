//go:build linux && amd64

package multiwriter

import (
	"fmt"
	"sync"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

var (
	registerOnce sync.Once
	registerErr  error
)

func init() {
	if err := Register(false); err != nil {
		panic(err)
	}
}

// Register installs the sqlite-multiwriter auto-extension and registers the
// "multiwriter" VFS in modernc.org/sqlite/lib. If makeDefault is true, it
// becomes the default VFS for all SQLite connections in this process.
func Register(makeDefault bool) error {
	registerOnce.Do(func() {
		registerErr = register(makeDefault)
	})
	return registerErr
}

func register(makeDefault bool) error {
	tls := libc.NewTLS()
	defer tls.Close()

	entry := __ccgo_fp(Xsqlite3_multiwriter_init)
	if makeDefault {
		entry = __ccgo_fp(Xsqlite3_multiwriter_default_init)
	}
	if rc := sqlite3.Xsqlite3_auto_extension(tls, entry); rc != sqlite3.SQLITE_OK {
		return fmt.Errorf("multiwriter: sqlite3_auto_extension failed: rc=%d", rc)
	}

	// Open and close an in-memory handle once so sqlite3_auto_extension fires
	// immediately, populating Xsqlite3_api and registering the "multiwriter" VFS
	// before any user connection opens with ?vfs=multiwriter.
	zMem, err := libc.CString(":memory:")
	if err != nil {
		return err
	}
	defer libc.Xfree(tls, zMem)

	ppDb := libc.Xmalloc(tls, uint64(unsafe.Sizeof(uintptr(0))))
	if ppDb == 0 {
		return fmt.Errorf("multiwriter: malloc failed")
	}
	defer libc.Xfree(tls, ppDb)
	*(*uintptr)(unsafe.Pointer(ppDb)) = 0

	rc := sqlite3.Xsqlite3_open(tls, zMem, ppDb)
	if db := *(*uintptr)(unsafe.Pointer(ppDb)); db != 0 {
		sqlite3.Xsqlite3_close(tls, db)
	}
	if rc != sqlite3.SQLITE_OK {
		return fmt.Errorf("multiwriter: bootstrap sqlite3_open failed: rc=%d", rc)
	}
	return nil
}
