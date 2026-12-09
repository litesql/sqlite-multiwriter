//go:build windows && amd64

package multiwriter

import (
	"errors"
	"os"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
	"modernc.org/libc"
)

const minWinFD = 3

var (
	winFdMu      sync.RWMutex
	winFdHandles [FL_MAXFD]windows.Handle
	winFdUsed    [FL_MAXFD]bool
	winDirs      sync.Map
	monoStart    = time.Now()
)

type winDirState struct {
	entries []os.DirEntry
	idx     int
}

func setErrno(tls *libc.TLS, code int32) {
	*(*int32)(unsafe.Pointer(libc.X_errno(tls))) = code
}

func winErrCode(err error) uint32 {
	var errno windows.Errno
	if errors.As(err, &errno) {
		return uint32(errno)
	}
	return uint32(windows.ERROR_INVALID_PARAMETER)
}

func setWinLastError(tls *libc.TLS, err error) {
	setErrno(tls, int32(winErrCode(err)))
}

func setWinPOSIXErrno(tls *libc.TLS, err error) {
	setErrno(tls, win_errno(tls, winErrCode(err)))
}

func _open_osfhandle(tls *libc.TLS, osfhandle int64, _ int32) int32 {
	h := windows.Handle(uintptr(osfhandle))
	if h == windows.InvalidHandle {
		setErrno(tls, int32(EBADF))
		return -1
	}
	winFdMu.Lock()
	defer winFdMu.Unlock()
	for i := minWinFD; i < FL_MAXFD; i++ {
		if !winFdUsed[i] {
			winFdUsed[i] = true
			winFdHandles[i] = h
			return int32(i)
		}
	}
	setErrno(tls, int32(EMFILE))
	return -1
}

func _get_osfhandle(tls *libc.TLS, fd int32) int64 {
	winFdMu.RLock()
	if fd >= minWinFD && fd < FL_MAXFD && winFdUsed[fd] {
		h := winFdHandles[fd]
		winFdMu.RUnlock()
		return int64(uintptr(h))
	}
	winFdMu.RUnlock()
	setErrno(tls, int32(EBADF))
	return -1
}

func mw_win_close(tls *libc.TLS, fd int32) int32 {
	winFdMu.Lock()
	if fd < minWinFD || fd >= FL_MAXFD || !winFdUsed[fd] {
		winFdMu.Unlock()
		setErrno(tls, int32(EBADF))
		return -1
	}
	h := winFdHandles[fd]
	winFdHandles[fd] = 0
	winFdUsed[fd] = false
	winFdMu.Unlock()

	if err := windows.CloseHandle(h); err != nil {
		setWinPOSIXErrno(tls, err)
		return -1
	}
	return 0
}

func winFileMode(attrs uint32) uint16 {
	mode := uint16(0444)
	if attrs&windows.FILE_ATTRIBUTE_READONLY == 0 {
		mode |= 0222
	}
	if attrs&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		mode |= uint16(_S_IFDIR) | 0111
	} else {
		mode |= uint16(_S_IFREG)
	}
	return mode
}

func winTimeToUnix(ft windows.Filetime) int64 {
	const epochDiff = 116444736000000000
	ticks := int64(ft.HighDateTime)<<32 | int64(ft.LowDateTime)
	if ticks <= epochDiff {
		return 0
	}
	return (ticks - epochDiff) / 10000000
}

func mw_win_fstat(tls *libc.TLS, fd int32, sb uintptr) int32 {
	if sb == 0 {
		setErrno(tls, int32(EINVAL))
		return -1
	}
	raw := _get_osfhandle(tls, fd)
	if raw < 0 {
		return -1
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(uintptr(raw)), &info); err != nil {
		setWinPOSIXErrno(tls, err)
		return -1
	}
	*(*stat)(unsafe.Pointer(sb)) = stat{
		Fst_mode:  winFileMode(info.FileAttributes),
		Fst_nlink: 1,
		Fst_size:  off_t(uint64(info.FileSizeHigh)<<32 | uint64(info.FileSizeLow)),
		Fst_atime: winTimeToUnix(info.LastAccessTime),
		Fst_mtime: winTimeToUnix(info.LastWriteTime),
		Fst_ctime: winTimeToUnix(info.CreationTime),
	}
	return 0
}

func mw_win_stat(tls *libc.TLS, path, sb uintptr) int32 {
	if path == 0 || sb == 0 {
		setErrno(tls, int32(EINVAL))
		return -1
	}
	w := wide_path(tls, path)
	if w == 0 {
		setErrno(tls, int32(ENOMEM))
		return -1
	}
	defer libc.Xfree(tls, w)

	var fa windows.Win32FileAttributeData
	err := windows.GetFileAttributesEx((*uint16)(unsafe.Pointer(w)), windows.GetFileExInfoStandard, (*byte)(unsafe.Pointer(&fa)))
	if err != nil {
		if errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
			h, openErr := windows.CreateFile(
				(*uint16)(unsafe.Pointer(w)),
				windows.FILE_READ_ATTRIBUTES,
				windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
				nil,
				windows.OPEN_EXISTING,
				windows.FILE_FLAG_BACKUP_SEMANTICS,
				0,
			)
			if openErr == nil {
				var info windows.ByHandleFileInformation
				infoErr := windows.GetFileInformationByHandle(h, &info)
				_ = windows.CloseHandle(h)
				if infoErr == nil {
					*(*stat)(unsafe.Pointer(sb)) = stat{
						Fst_mode:  winFileMode(info.FileAttributes),
						Fst_nlink: 1,
						Fst_size:  off_t(uint64(info.FileSizeHigh)<<32 | uint64(info.FileSizeLow)),
						Fst_atime: winTimeToUnix(info.LastAccessTime),
						Fst_mtime: winTimeToUnix(info.LastWriteTime),
						Fst_ctime: winTimeToUnix(info.CreationTime),
					}
					return 0
				}
				err = infoErr
			}
		}
		setWinPOSIXErrno(tls, err)
		return -1
	}

	*(*stat)(unsafe.Pointer(sb)) = stat{
		Fst_mode:  winFileMode(fa.FileAttributes),
		Fst_nlink: 1,
		Fst_size:  off_t(uint64(fa.FileSizeHigh)<<32 | uint64(fa.FileSizeLow)),
		Fst_atime: winTimeToUnix(fa.LastAccessTime),
		Fst_mtime: winTimeToUnix(fa.LastWriteTime),
		Fst_ctime: winTimeToUnix(fa.CreationTime),
	}
	return 0
}

func mw_win_opendir(tls *libc.TLS, path uintptr) uintptr {
	if path == 0 {
		setErrno(tls, int32(EINVAL))
		return 0
	}
	entries, err := os.ReadDir(libc.GoString(path))
	if err != nil {
		setWinPOSIXErrno(tls, err)
		return 0
	}
	entPtr := libc.Xcalloc(tls, 1, uint64(unsafe.Sizeof(dirent{})))
	if entPtr == 0 {
		setErrno(tls, int32(ENOMEM))
		return 0
	}
	winDirs.Store(entPtr, &winDirState{entries: entries})
	return entPtr
}

func mw_win_readdir(_ *libc.TLS, d uintptr) uintptr {
	v, ok := winDirs.Load(d)
	if !ok {
		return 0
	}
	st := v.(*winDirState)
	for st.idx < len(st.entries) {
		name := st.entries[st.idx].Name()
		st.idx++
		if len(name) >= 260 {
			continue
		}
		de := (*dirent)(unsafe.Pointer(d))
		*de = dirent{Fd_namlen: uint16(len(name))}
		buf := unsafe.Slice((*byte)(unsafe.Pointer(&de.Fd_name[0])), 260)
		copy(buf, name)
		return d
	}
	return 0
}

func mw_win_closedir(tls *libc.TLS, d uintptr) int32 {
	if d == 0 {
		setErrno(tls, int32(EBADF))
		return -1
	}
	winDirs.Delete(d)
	libc.Xfree(tls, d)
	return 0
}

func SetFileInformationByHandle(tls *libc.TLS, hFile uintptr, class int32, info uintptr, size uint32) int32 {
	if err := windows.SetFileInformationByHandle(windows.Handle(hFile), uint32(class), (*byte)(unsafe.Pointer(info)), size); err != nil {
		setWinLastError(tls, err)
		return 0
	}
	return 1
}

func MoveFileExW(tls *libc.TLS, from, to uintptr, flags uint32) int32 {
	if err := windows.MoveFileEx((*uint16)(unsafe.Pointer(from)), (*uint16)(unsafe.Pointer(to)), flags); err != nil {
		setWinLastError(tls, err)
		return 0
	}
	return 1
}

func VirtualAlloc(tls *libc.TLS, addr uintptr, size uint64, allocType, protect uint32) uintptr {
	p, err := windows.VirtualAlloc(addr, uintptr(size), allocType, protect)
	if err != nil {
		setWinLastError(tls, err)
		return 0
	}
	return p
}

func VirtualFree(tls *libc.TLS, addr uintptr, size uint64, freeType uint32) int32 {
	if err := windows.VirtualFree(addr, uintptr(size), freeType); err != nil {
		setWinLastError(tls, err)
		return 0
	}
	return 1
}

func InitOnceExecuteOnce(tls *libc.TLS, once, initFn, param, ctx uintptr) int32 {
	value, _ := ccgoOnce.LoadOrStore(once, new(sync.Once))
	value.(*sync.Once).Do(func() {
		cb := *(*func(*libc.TLS, uintptr, uintptr, uintptr) int32)(unsafe.Pointer(&struct{ p uintptr }{initFn}))
		cb(tls, once, param, ctx)
	})
	return 1
}

func OpenProcess(tls *libc.TLS, access uint32, inherit int32, pid uint32) uintptr {
	h, err := windows.OpenProcess(access, inherit != 0, pid)
	if err != nil {
		setWinLastError(tls, err)
		return 0
	}
	return uintptr(h)
}

func mw_ccgo_nanosleep(_ *libc.TLS, ns int64) int32 {
	if ns > 0 {
		time.Sleep(time.Duration(ns))
	}
	return 0
}

func clock_gettime64(_ *libc.TLS, clkID int32, tp uintptr) int32 {
	ts := (*timespec)(unsafe.Pointer(tp))
	if clkID == int32(CLOCK_MONOTONIC) {
		d := time.Since(monoStart)
		ts.Ftv_sec = time_t(d / time.Second)
		ts.Ftv_nsec = int32(d % time.Second)
		return 0
	}
	now := time.Now()
	ts.Ftv_sec = time_t(now.Unix())
	ts.Ftv_nsec = int32(now.Nanosecond())
	return 0
}

func pthread_cond_timedwait64(tls *libc.TLS, cond, mutex, abstime uintptr) int32 {
	return libc.Xpthread_cond_timedwait(tls, cond, mutex, abstime)
}

func strncasecmp(_ *libc.TLS, s1, s2 uintptr, n uint64) int32 {
	for i := uint64(0); i < n; i++ {
		c1 := *(*byte)(unsafe.Pointer(s1 + uintptr(i)))
		c2 := *(*byte)(unsafe.Pointer(s2 + uintptr(i)))
		if c1 >= 'A' && c1 <= 'Z' {
			c1 += 'a' - 'A'
		}
		if c2 >= 'A' && c2 <= 'Z' {
			c2 += 'a' - 'A'
		}
		if c1 != c2 || c1 == 0 {
			return int32(c1) - int32(c2)
		}
	}
	return 0
}
