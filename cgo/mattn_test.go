//go:build cgo

package multiwriter_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	sqlite3 "github.com/litesql/go-sqlite3"

	multiwriter "github.com/litesql/sqlite-multiwriter/cgo"
)

func runTxWithRetry(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) (int, error) {
	retries := 0
	for {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			if multiwriter.IsBusy(err) && retries < 500 {
				retries++
				continue
			}
			return retries, err
		}
		if err := fn(tx); err != nil {
			_ = tx.Rollback()
			if multiwriter.IsBusy(err) && retries < 500 {
				retries++
				continue
			}
			return retries, err
		}
		if err := tx.Commit(); err != nil {
			_ = tx.Rollback()
			if multiwriter.IsBusy(err) && retries < 500 {
				retries++
				continue
			}
			return retries, err
		}
		return retries, nil
	}
}

func TestVersionAndHelpers(t *testing.T) {
	wantVer := multiwriter.Version()
	if wantVer == "" {
		t.Fatal("Version() returned empty string")
	}

	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	var gotVer string
	if err := db.QueryRow(`SELECT mw_version()`).Scan(&gotVer); err != nil {
		t.Fatalf("SELECT mw_version(): %v", err)
	}
	if gotVer != wantVer {
		t.Fatalf("mw_version() = %q, want %q", gotVer, wantVer)
	}

	var gotNum int
	if err := db.QueryRow(`SELECT mw_version_number()`).Scan(&gotNum); err != nil {
		t.Fatalf("SELECT mw_version_number(): %v", err)
	}
	if gotNum <= 0 {
		t.Fatalf("mw_version_number() = %d, want > 0", gotNum)
	}

	if multiwriter.IsBusy(nil) {
		t.Fatal("IsBusy(nil) = true, want false")
	}
	if !multiwriter.IsBusy(sqlite3.Error{Code: sqlite3.ErrBusy, ExtendedCode: sqlite3.ErrBusySnapshot}) {
		t.Fatal("IsBusy(ErrBusySnapshot) = false, want true")
	}
	if !multiwriter.IsBusy(fmt.Errorf("wrapped: %w", sqlite3.ErrBusySnapshot)) {
		t.Fatal("IsBusy(wrapped ErrBusySnapshot) = false, want true")
	}
	if !multiwriter.IsBusy(fmt.Errorf("wrapped: %w", sqlite3.ErrBusy)) {
		t.Fatal("IsBusy(wrapped ErrBusy) = false, want true")
	}
	if multiwriter.IsBusy(errors.New("constraint failed")) {
		t.Fatal("IsBusy(non-busy error) = true, want false")
	}
}

func TestConcurrentWritersMattnSQLite(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "concurrent.db")
	dsn := fmt.Sprintf("file:%s?vfs=multiwriter&mw_rebase=1&_busy_timeout=0", filepath.ToSlash(dbPath))

	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	const workers = 16
	const txPerWorker = 40
	db.SetMaxOpenConns(workers + 4)
	db.SetMaxIdleConns(workers + 4)

	var version string
	if err := db.QueryRow("SELECT mw_version()").Scan(&version); err != nil {
		t.Fatalf("SELECT mw_version(): %v", err)
	}
	if version == "" {
		t.Fatal("mw_version() returned empty string")
	}

	if _, err := db.Exec(`
		CREATE TABLE events (
			id INTEGER PRIMARY KEY,
			worker INT NOT NULL,
			seq INT NOT NULL,
			payload TEXT NOT NULL
		);
		CREATE TABLE accounts (
			id INTEGER PRIMARY KEY,
			balance INT NOT NULL
		);
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	for i := 0; i < workers; i++ {
		if _, err := db.Exec(`INSERT INTO accounts(id, balance) VALUES (?, 0)`, i); err != nil {
			t.Fatalf("seed account %d: %v", i, err)
		}
	}
	if _, err := db.Exec(`INSERT INTO accounts(id, balance) VALUES (999, 0)`); err != nil {
		t.Fatalf("seed hot account: %v", err)
	}

	ctx := context.Background()
	var wg sync.WaitGroup
	var totalRetries atomic.Int64
	errCh := make(chan error, workers*2)

	// Phase 1: concurrent inserts + shared-page updates with mw_rebase=1
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := 0; s < txPerWorker; s++ {
				retries, err := runTxWithRetry(ctx, db, func(tx *sql.Tx) error {
					id := w*10000 + s + 1
					if _, err := tx.Exec(`INSERT INTO events(id, worker, seq, payload) VALUES (?, ?, ?, ?)`, id, w, s, "hello-multiwriter"); err != nil {
						return err
					}
					if _, err := tx.Exec(`UPDATE accounts SET balance = balance + 10 WHERE id = ?`, w); err != nil {
						return err
					}
					return nil
				})
				totalRetries.Add(int64(retries))
				if err != nil {
					errCh <- fmt.Errorf("worker %d seq %d: %w", w, s, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Phase 2: concurrent updates contending on the same hot row (id = 999)
	errCh2 := make(chan error, workers)
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := 0; s < 15; s++ {
				retries, err := runTxWithRetry(ctx, db, func(tx *sql.Tx) error {
					_, err := tx.Exec(`UPDATE accounts SET balance = balance + 1 WHERE id = 999`)
					return err
				})
				totalRetries.Add(int64(retries))
				if err != nil {
					errCh2 <- fmt.Errorf("hot worker %d seq %d: %w", w, s, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh2)
	for err := range errCh2 {
		t.Fatal(err)
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&count); err != nil {
		t.Fatalf("COUNT(events): %v", err)
	}
	if want := workers * txPerWorker; count != want {
		t.Fatalf("events count = %d, want %d", count, want)
	}

	var hotBalance int
	if err := db.QueryRow(`SELECT balance FROM accounts WHERE id = 999`).Scan(&hotBalance); err != nil {
		t.Fatalf("hot balance: %v", err)
	}
	if want := workers * 15; hotBalance != want {
		t.Fatalf("hot balance = %d, want %d", hotBalance, want)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen with stock github.com/litesql/go-sqlite3 (plain path, no multiwriter VFS) and verify integrity.
	stockDB, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		t.Fatalf("stock sql.Open: %v", err)
	}
	defer stockDB.Close()

	var integrity string
	if err := stockDB.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil {
		t.Fatalf("integrity_check: %v", err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check = %q, want ok", integrity)
	}
	var stockCount int
	if err := stockDB.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&stockCount); err != nil {
		t.Fatalf("stock COUNT(events): %v", err)
	}
	if want := workers * txPerWorker; stockCount != want {
		t.Fatalf("stock events count = %d, want %d", stockCount, want)
	}
}

func TestCompactionAndMultiProcess(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mw_mp=1 is not supported on Windows")
	}
	if dbPath := os.Getenv("MW_CHILD_DB"); dbPath != "" {
		var procID int
		fmt.Sscanf(os.Getenv("MW_CHILD_ID"), "%d", &procID)
		dsn := fmt.Sprintf("file:%s?vfs=multiwriter&mw_mp=1&mw_rebase=1&_busy_timeout=0", filepath.ToSlash(dbPath))
		db, err := sql.Open("sqlite3", dsn)
		if err != nil {
			t.Fatalf("child open: %v", err)
		}
		defer db.Close()
		ctx := context.Background()
		for i := 0; i < 30; i++ {
			_, err := runTxWithRetry(ctx, db, func(tx *sql.Tx) error {
				_, err := tx.Exec(`INSERT INTO mp_events(proc, seq) VALUES (?, ?)`, procID, i)
				return err
			})
			if err != nil {
				t.Fatalf("child %d seq %d: %v", procID, i, err)
			}
		}
		return
	}

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "mp.db")
	dsn := fmt.Sprintf("file:%s?vfs=multiwriter&mw_mp=1&mw_rebase=1&mw_compact_ms=20&mw_log_max_mb=1&_busy_timeout=0", filepath.ToSlash(dbPath))
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE mp_events(id INTEGER PRIMARY KEY, proc INT, seq INT)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	const procs = 4
	cmds := make([]*exec.Cmd, procs)
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	for p := 0; p < procs; p++ {
		cmd := exec.Command(exe, "-test.run=^TestCompactionAndMultiProcess$")
		cmd.Env = append(os.Environ(),
			"MW_CHILD_DB="+dbPath,
			fmt.Sprintf("MW_CHILD_ID=%d", p),
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start child %d: %v", p, err)
		}
		cmds[p] = cmd
	}
	for p, cmd := range cmds {
		if err := cmd.Wait(); err != nil {
			t.Fatalf("child %d failed: %v", p, err)
		}
	}

	stockDB, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		t.Fatalf("stock open: %v", err)
	}
	defer stockDB.Close()

	var n int
	if err := stockDB.QueryRow(`SELECT COUNT(*) FROM mp_events`).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if want := procs * 30; n != want {
		t.Fatalf("mp_events count = %d, want %d", n, want)
	}
	var integrity string
	if err := stockDB.QueryRow(`PRAGMA integrity_check`).Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatalf("integrity_check = %q, err = %v", integrity, err)
	}
}

func TestSharedPageRebaseZeroRetries(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "rebase.db")
	dsn := fmt.Sprintf("file:%s?vfs=multiwriter&mw_rebase=1&_txlock=immediate&_busy_timeout=0", filepath.ToSlash(dbPath))

	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	const workers = 8
	const txPerWorker = 25
	db.SetMaxOpenConns(workers + 2)
	db.SetMaxIdleConns(workers + 2)

	if _, err := db.Exec(`CREATE TABLE ct(id INTEGER PRIMARY KEY, a INT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for i := 0; i < workers; i++ {
		if _, err := db.Exec(`INSERT INTO ct(id, a) VALUES (?, 0)`, i); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	ctx := context.Background()
	var wg sync.WaitGroup
	var totalRetries atomic.Int64
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := 0; s < txPerWorker; s++ {
				retries, err := runTxWithRetry(ctx, db, func(tx *sql.Tx) error {
					_, err := tx.Exec(`UPDATE ct SET a = a + 1 WHERE id = ?`, w)
					return err
				})
				totalRetries.Add(int64(retries))
				if err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if got := totalRetries.Load(); got != 0 {
		t.Fatalf("expected 0 application retries with mw_rebase=1 on disjoint shared-page rows, got %d", got)
	}
}

func TestRegisterMakeDefaultVFS(t *testing.T) {
	if os.Getenv("MW_TEST_DEFAULT_VFS") == "1" {
		if err := multiwriter.Register(true); err != nil {
			t.Fatalf("Register(true): %v", err)
		}
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "default_vfs.db")
		// Without vfs=multiwriter in URI, mw=1 uses the default VFS (promoted to multiwriter).
		dsn := fmt.Sprintf("file:%s?mw=1&mw_rebase=1&_txlock=immediate&_busy_timeout=0", filepath.ToSlash(dbPath))
		db, err := sql.Open("sqlite3", dsn)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		defer db.Close()
		db.SetMaxOpenConns(8)

		if _, err := db.Exec(`CREATE TABLE t(id INTEGER PRIMARY KEY, v INT NOT NULL)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		for i := 0; i < 4; i++ {
			if _, err := db.Exec(`INSERT INTO t(id, v) VALUES (?, 0)`, i); err != nil {
				t.Fatalf("seed %d: %v", i, err)
			}
		}

		ctx := context.Background()
		var wg sync.WaitGroup
		var retries atomic.Int64
		for w := 0; w < 4; w++ {
			w := w
			wg.Add(1)
			go func() {
				defer wg.Done()
				for s := 0; s < 15; s++ {
					r, err := runTxWithRetry(ctx, db, func(tx *sql.Tx) error {
						_, err := tx.Exec(`UPDATE t SET v = v + 1 WHERE id = ?`, w)
						return err
					})
					if err != nil {
						t.Errorf("worker %d: %v", w, err)
						return
					}
					retries.Add(int64(r))
				}
			}()
		}
		wg.Wait()
		if got := retries.Load(); got != 0 {
			t.Fatalf("expected 0 retries with default multiwriter VFS and mw=1&mw_rebase=1, got %d", got)
		}
		return
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmd := exec.Command(exe, "-test.run=^TestRegisterMakeDefaultVFS$")
	cmd.Env = append(os.Environ(), "MW_TEST_DEFAULT_VFS=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child TestRegisterMakeDefaultVFS failed: %v\n%s", strings.TrimSpace(string(out)), err)
	}
}
