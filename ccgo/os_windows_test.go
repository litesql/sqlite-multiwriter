//go:build windows && amd64

package multiwriter

import (
	"os"
	"path/filepath"
	"testing"
	"unsafe"

	"modernc.org/libc"
)

func TestWindowsOSShimHelpers(t *testing.T) {
	tls := libc.NewTLS()
	defer tls.Close()

	a, err := libc.CString("Create Table")
	if err != nil {
		t.Fatal(err)
	}
	defer libc.Xfree(tls, a)
	b, err := libc.CString("CREATE")
	if err != nil {
		t.Fatal(err)
	}
	defer libc.Xfree(tls, b)
	if got := strncasecmp(tls, a, b, 6); got != 0 {
		t.Fatalf("strncasecmp() = %d, want 0", got)
	}

	dir := t.TempDir()
	fp := filepath.Join(dir, "shim.bin")
	if err := os.WriteFile(fp, []byte("hello-windows"), 0o600); err != nil {
		t.Fatal(err)
	}

	cPath, err := libc.CString(fp)
	if err != nil {
		t.Fatal(err)
	}
	defer libc.Xfree(tls, cPath)

	sb := libc.Xcalloc(tls, 1, uint64(unsafe.Sizeof(stat{})))
	if sb == 0 {
		t.Fatal("calloc failed")
	}
	defer libc.Xfree(tls, sb)

	if rc := mw_win_stat(tls, cPath, sb); rc != 0 {
		t.Fatalf("mw_win_stat() = %d, want 0", rc)
	}
	if sz := (*stat)(unsafe.Pointer(sb)).Fst_size; sz != 13 {
		t.Fatalf("stat size = %d, want 13", sz)
	}

	fd := Xmw_win_open(tls, cPath, int32(_O_RDWR3), 0)
	if fd < minWinFD {
		t.Fatalf("Xmw_win_open() = %d, want >= %d", fd, minWinFD)
	}
	if rc := mw_win_fstat(tls, fd, sb); rc != 0 {
		t.Fatalf("mw_win_fstat() = %d, want 0", rc)
	}
	if sz := (*stat)(unsafe.Pointer(sb)).Fst_size; sz != 13 {
		t.Fatalf("fstat size = %d, want 13", sz)
	}
	if rc := mw_win_close(tls, fd); rc != 0 {
		t.Fatalf("mw_win_close() = %d, want 0", rc)
	}

	cDir, err := libc.CString(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer libc.Xfree(tls, cDir)

	d := mw_win_opendir(tls, cDir)
	if d == 0 {
		t.Fatal("mw_win_opendir() returned NULL")
	}
	found := false
	for {
		ent := mw_win_readdir(tls, d)
		if ent == 0 {
			break
		}
		name := libc.GoString(uintptr(unsafe.Pointer(&(*dirent)(unsafe.Pointer(ent)).Fd_name[0])))
		if name == "shim.bin" {
			found = true
		}
	}
	if rc := mw_win_closedir(tls, d); rc != 0 {
		t.Fatalf("mw_win_closedir() = %d, want 0", rc)
	}
	if !found {
		t.Fatal("mw_win_readdir() did not find shim.bin")
	}
}
