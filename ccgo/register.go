//go:build (linux || windows) && amd64

package multiwriter

import (
	"fmt"
	"sync"
	"unsafe"

	sqlite3 "github.com/litesql/sqlite/lib"
	"modernc.org/libc"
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

func autoExtInit(tls *libc.TLS, db uintptr, err uintptr, api uintptr) int32 {
	rc := Xsqlite3_multiwriter_init(tls, db, err, api)
	if rc == sqlite3.SQLITE_OK_LOAD_PERMANENTLY {
		return sqlite3.SQLITE_OK
	}
	return rc
}

func autoExtDefaultInit(tls *libc.TLS, db uintptr, err uintptr, api uintptr) int32 {
	rc := Xsqlite3_multiwriter_default_init(tls, db, err, api)
	if rc == sqlite3.SQLITE_OK_LOAD_PERMANENTLY {
		return sqlite3.SQLITE_OK
	}
	return rc
}

func register(makeDefault bool) error {
	tls := libc.NewTLS()
	defer tls.Close()

	// sqlite3_multiwriter_init returns SQLITE_OK_LOAD_PERMANENTLY (256) for
	// load_extension(), but sqlite3AutoLoadExtensions stops iterating further
	// auto-extensions (including mw_connection_init, which installs the trace
	// hook required by mw_spec and mw_rebase) whenever an entry returns non-zero.
	entry := __ccgo_fp(autoExtInit)
	if makeDefault {
		entry = __ccgo_fp(autoExtDefaultInit)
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
