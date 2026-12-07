//go:build linux && amd64

package multiwriter_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	_ "github.com/litesql/sqlite-multiwriter/ccgo"
)

type benchVariant struct {
	name string
	dsn  func(dbPath, syncMode string) string
}

var benchVariants = []benchVariant{
	{
		name: "default",
		dsn: func(dbPath, syncMode string) string {
			return fmt.Sprintf("file:%s?_txlock=immediate&_busy_timeout=0&_synchronous=%s", dbPath, syncMode)
		},
	},
	{
		name: "multiwriter",
		dsn: func(dbPath, syncMode string) string {
			return fmt.Sprintf("file:%s?vfs=multiwriter&_txlock=immediate&_busy_timeout=0&_synchronous=%s", dbPath, syncMode)
		},
	},
	{
		name: "multiwriter-rebase",
		dsn: func(dbPath, syncMode string) string {
			return fmt.Sprintf("file:%s?vfs=multiwriter&mw_rebase=1&_txlock=immediate&_busy_timeout=0&_synchronous=%s", dbPath, syncMode)
		},
	},
}

func benchWriterCounts() []int {
	if raw := strings.TrimSpace(os.Getenv("MW_BENCH_WRITERS")); raw != "" {
		parts := strings.Split(raw, ",")
		out := make([]int, 0, len(parts))
		for _, p := range parts {
			n, err := strconv.Atoi(strings.TrimSpace(p))
			if err == nil && n > 0 {
				out = append(out, n)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return []int{1, 4, 16}
}

func benchSyncMode() string {
	if s := strings.TrimSpace(os.Getenv("MW_BENCH_SYNC")); s != "" {
		return strings.ToUpper(s)
	}
	return "FULL"
}

const tmpfsMagic = 0x01021994

func benchTempDir(b *testing.B) string {
	b.Helper()
	base := strings.TrimSpace(os.Getenv("MW_BENCH_DIR"))
	if base == "" {
		// On many Linux distributions /tmp is tmpfs (RAM), where fsync is a no-op
		// and PRAGMA synchronous=FULL does not measure real disk durability or
		// group commit. Fall back to the working directory when os.TempDir() is tmpfs.
		var st syscall.Statfs_t
		if err := syscall.Statfs(os.TempDir(), &st); err == nil && st.Type == tmpfsMagic {
			base = "."
		}
	}
	if base != "" {
		if err := os.MkdirAll(base, 0o755); err != nil {
			b.Fatalf("MkdirAll(%q): %v", base, err)
		}
		dir, err := os.MkdirTemp(base, ".mw-bench-*")
		if err != nil {
			b.Fatalf("MkdirTemp(%q): %v", base, err)
		}
		absDir, err := filepath.Abs(dir)
		if err != nil {
			_ = os.RemoveAll(dir)
			b.Fatalf("filepath.Abs(%q): %v", dir, err)
		}
		b.Cleanup(func() { _ = os.RemoveAll(absDir) })
		return absDir
	}
	return b.TempDir()
}

func isBenchRetryable(err error) bool {
	if isBusy(err) {
		return true
	}
	var serr *sqlite.Error
	if errors.As(err, &serr) {
		primary := serr.Code() & 0xff
		if primary == sqlite3.SQLITE_BUSY || primary == sqlite3.SQLITE_LOCKED {
			return true
		}
	}
	msg := err.Error()
	return strings.Contains(msg, "SQLITE_LOCKED") || strings.Contains(msg, "database table is locked")
}

const maxBenchRetries = 2000

func retryBenchOp(fn func() error) (int, error) {
	retries := 0
	backoff := 5 * time.Microsecond
	for {
		err := fn()
		if err == nil {
			return retries, nil
		}
		if !isBenchRetryable(err) || retries >= maxBenchRetries {
			return retries, err
		}
		retries++
		if retries == 1 {
			runtime.Gosched()
			continue
		}
		jitter := time.Duration(rand.Int64N(int64(backoff) + 1))
		time.Sleep(backoff + jitter)
		if backoff < time.Millisecond {
			backoff *= 2
		}
	}
}

func retryBenchTx(ctx context.Context, conn *sql.Conn, fn func(*sql.Tx) error) (int, error) {
	return retryBenchOp(func() error {
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			_ = tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			_ = tx.Rollback()
			return err
		}
		return nil
	})
}

type benchEnv struct {
	dbPath string
	db     *sql.DB
	conns  []*sql.Conn
}

func setupBenchEnv(
	b *testing.B,
	variant benchVariant,
	writers int,
	initSchema func(setupDB *sql.DB) error,
) *benchEnv {
	b.Helper()
	dir := benchTempDir(b)
	dbPath := filepath.Join(dir, "bench.db")

	// Initialize schema and enable WAL on a plain stock SQLite connection first,
	// matching bench/mw_bench.c setup.
	setupDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		b.Fatalf("setup open: %v", err)
	}
	if _, err := setupDB.Exec(`PRAGMA journal_mode=WAL`); err != nil {
		_ = setupDB.Close()
		b.Fatalf("PRAGMA journal_mode=WAL: %v", err)
	}
	if err := initSchema(setupDB); err != nil {
		_ = setupDB.Close()
		b.Fatalf("initSchema: %v", err)
	}
	if err := setupDB.Close(); err != nil {
		b.Fatalf("setup close: %v", err)
	}

	syncMode := benchSyncMode()
	dsn := variant.dsn(dbPath, syncMode)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		b.Fatalf("open benchmark db (%s): %v", variant.name, err)
	}
	db.SetMaxOpenConns(writers + 4)
	db.SetMaxIdleConns(writers + 4)

	ctx := context.Background()
	conns := make([]*sql.Conn, writers)
	for i := 0; i < writers; i++ {
		c, err := db.Conn(ctx)
		if err != nil {
			for j := 0; j < i; j++ {
				_ = conns[j].Close()
			}
			_ = db.Close()
			b.Fatalf("open worker conn %d: %v", i, err)
		}
		if _, err := c.ExecContext(ctx, `PRAGMA wal_autocheckpoint=1000`); err != nil {
			for j := 0; j <= i; j++ {
				_ = conns[j].Close()
			}
			_ = db.Close()
			b.Fatalf("PRAGMA wal_autocheckpoint worker %d: %v", i, err)
		}
		// Warm up schema cache on each connection prior to timed section.
		var dummy int
		if err := c.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master`).Scan(&dummy); err != nil {
			for j := 0; j <= i; j++ {
				_ = conns[j].Close()
			}
			_ = db.Close()
			b.Fatalf("warmup worker %d: %v", i, err)
		}
		conns[i] = c
	}

	return &benchEnv{
		dbPath: dbPath,
		db:     db,
		conns:  conns,
	}
}

func (e *benchEnv) closeAndVerify(b *testing.B, verify func(stockDB *sql.DB) error) {
	b.Helper()
	for _, c := range e.conns {
		if err := c.Close(); err != nil {
			b.Fatalf("conn close: %v", err)
		}
	}
	if err := e.db.Close(); err != nil {
		b.Fatalf("db close: %v", err)
	}
	if verify == nil {
		return
	}
	stockDB, err := sql.Open("sqlite", e.dbPath)
	if err != nil {
		b.Fatalf("verify open: %v", err)
	}
	defer stockDB.Close()
	if err := verify(stockDB); err != nil {
		b.Fatalf("verify failed: %v", err)
	}
}

func runConcurrentBench(
	b *testing.B,
	writers int,
	workerFn func(ctx context.Context, workerID int, opIndex int) (int, error),
) {
	b.Helper()
	ctx := context.Background()
	var nextOp atomic.Int64
	var totalRetries atomic.Int64
	var firstErr atomic.Pointer[error]

	var wg sync.WaitGroup
	wg.Add(writers)

	b.ResetTimer()
	for w := 0; w < writers; w++ {
		w := w
		go func() {
			defer wg.Done()
			for {
				if firstErr.Load() != nil {
					return
				}
				op := int(nextOp.Add(1)) - 1
				if op >= b.N {
					return
				}
				retries, err := workerFn(ctx, w, op)
				totalRetries.Add(int64(retries))
				if err != nil {
					e := fmt.Errorf("worker %d op %d: %w", w, op, err)
					firstErr.CompareAndSwap(nil, &e)
					return
				}
			}
		}()
	}
	wg.Wait()
	b.StopTimer()

	if ep := firstErr.Load(); ep != nil {
		b.Fatal(*ep)
	}

	if elapsed := b.Elapsed(); elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "tx/s")
	}
	if b.N > 0 {
		b.ReportMetric(float64(totalRetries.Load())*100.0/float64(b.N), "retries/100tx")
	}
}

// BenchmarkBulkInsert benchmarks concurrent batch inserts (50 rows per transaction)
// where each writer inserts into a disjoint primary-key range.
func BenchmarkBulkInsert(b *testing.B) {
	const rowsPerTx = 50
	payload := strings.Repeat("0123456789abcdef", 4) // 64 bytes

	var sb strings.Builder
	sb.WriteString("INSERT INTO bk(id, v) VALUES ")
	for i := 0; i < rowsPerTx; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString("(?,?)")
	}
	insertSQL := sb.String()

	for _, writers := range benchWriterCounts() {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			for _, variant := range benchVariants {
				b.Run("vfs="+variant.name, func(b *testing.B) {
					env := setupBenchEnv(b, variant, writers, func(setupDB *sql.DB) error {
						_, err := setupDB.Exec(`CREATE TABLE bk(id INTEGER PRIMARY KEY, v TEXT NOT NULL)`)
						return err
					})

					ctx := context.Background()
					stmts := make([]*sql.Stmt, writers)
					workerSeq := make([]uint64, writers)
					workerArgs := make([][]any, writers)
					for w := 0; w < writers; w++ {
						st, err := env.conns[w].PrepareContext(ctx, insertSQL)
						if err != nil {
							b.Fatalf("prepare worker %d: %v", w, err)
						}
						stmts[w] = st
						args := make([]any, rowsPerTx*2)
						for i := 0; i < rowsPerTx; i++ {
							args[i*2+1] = payload
						}
						workerArgs[w] = args
					}

					runConcurrentBench(b, writers, func(ctx context.Context, w int, _ int) (int, error) {
						seq := workerSeq[w]
						workerSeq[w]++
						baseKey := (int64(w) << 32) | int64(seq*rowsPerTx)
						args := workerArgs[w]
						for i := 0; i < rowsPerTx; i++ {
							args[i*2] = baseKey + int64(i)
						}
						return retryBenchOp(func() error {
							_, err := stmts[w].ExecContext(ctx, args...)
							return err
						})
					})

					for _, st := range stmts {
						_ = st.Close()
					}
					env.closeAndVerify(b, func(stockDB *sql.DB) error {
						var got int
						if err := stockDB.QueryRow(`SELECT COUNT(*) FROM bk`).Scan(&got); err != nil {
							return err
						}
						if want := b.N * rowsPerTx; got != want {
							return fmt.Errorf("row count = %d, want %d", got, want)
						}
						return nil
					})
				})
			}
		})
	}
}

// BenchmarkIndependentUpdates benchmarks writers updating their own row where each row
// occupies a separate 4 KB page (3000-byte zero blob padding), eliminating page sharing.
func BenchmarkIndependentUpdates(b *testing.B) {
	for _, writers := range benchWriterCounts() {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			for _, variant := range benchVariants {
				b.Run("vfs="+variant.name, func(b *testing.B) {
					rows := max(writers+1, 8)
					env := setupBenchEnv(b, variant, writers, func(setupDB *sql.DB) error {
						if _, err := setupDB.Exec(`CREATE TABLE t(id INTEGER PRIMARY KEY, v INT NOT NULL, pad BLOB NOT NULL)`); err != nil {
							return err
						}
						_, err := setupDB.Exec(
							`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < ?) INSERT INTO t(id, v, pad) SELECT i, 0, zeroblob(3000) FROM n`,
							rows,
						)
						return err
					})

					ctx := context.Background()
					stmts := make([]*sql.Stmt, writers)
					for w := 0; w < writers; w++ {
						st, err := env.conns[w].PrepareContext(ctx, `UPDATE t SET v = v + 1 WHERE id = ?`)
						if err != nil {
							b.Fatalf("prepare worker %d: %v", w, err)
						}
						stmts[w] = st
					}

					runConcurrentBench(b, writers, func(ctx context.Context, w int, _ int) (int, error) {
						rowID := w + 1
						return retryBenchOp(func() error {
							_, err := stmts[w].ExecContext(ctx, rowID)
							return err
						})
					})

					for _, st := range stmts {
						_ = st.Close()
					}
					env.closeAndVerify(b, func(stockDB *sql.DB) error {
						var sum int
						if err := stockDB.QueryRow(`SELECT SUM(v) FROM t`).Scan(&sum); err != nil {
							return err
						}
						if sum != b.N {
							return fmt.Errorf("SUM(v) = %d, want %d", sum, b.N)
						}
						return nil
					})
				})
			}
		})
	}
}

// BenchmarkSharedPageUpdates benchmarks writers updating distinct rows packed onto the
// same leaf page. Stock SQLite serializes writers and non-rebase multiwriter retries
// page-level false conflicts, while multiwriter-rebase merges them without retries.
func BenchmarkSharedPageUpdates(b *testing.B) {
	for _, writers := range benchWriterCounts() {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			for _, variant := range benchVariants {
				b.Run("vfs="+variant.name, func(b *testing.B) {
					rows := max(writers+1, 8)
					env := setupBenchEnv(b, variant, writers, func(setupDB *sql.DB) error {
						if _, err := setupDB.Exec(`CREATE TABLE ct(id INTEGER PRIMARY KEY, a INT NOT NULL, pad TEXT NOT NULL)`); err != nil {
							return err
						}
						_, err := setupDB.Exec(
							`WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i < ?) INSERT INTO ct(id, a, pad) SELECT i, 0, 'p' FROM n`,
							rows,
						)
						return err
					})

					ctx := context.Background()
					stmts := make([]*sql.Stmt, writers)
					for w := 0; w < writers; w++ {
						st, err := env.conns[w].PrepareContext(ctx, `UPDATE ct SET a = a + 1 WHERE id = ?`)
						if err != nil {
							b.Fatalf("prepare worker %d: %v", w, err)
						}
						stmts[w] = st
					}

					runConcurrentBench(b, writers, func(ctx context.Context, w int, _ int) (int, error) {
						return retryBenchOp(func() error {
							_, err := stmts[w].ExecContext(ctx, w)
							return err
						})
					})

					for _, st := range stmts {
						_ = st.Close()
					}
					env.closeAndVerify(b, func(stockDB *sql.DB) error {
						var sum int
						if err := stockDB.QueryRow(`SELECT SUM(a) FROM ct`).Scan(&sum); err != nil {
							return err
						}
						if sum != b.N {
							return fmt.Errorf("SUM(a) = %d, want %d", sum, b.N)
						}
						return nil
					})
				})
			}
		})
	}
}

// BenchmarkHotRowUpdates benchmarks true row-level conflicts where all writers
// concurrently increment the same 4 hot rows.
func BenchmarkHotRowUpdates(b *testing.B) {
	for _, writers := range benchWriterCounts() {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			for _, variant := range benchVariants {
				b.Run("vfs="+variant.name, func(b *testing.B) {
					env := setupBenchEnv(b, variant, writers, func(setupDB *sql.DB) error {
						if _, err := setupDB.Exec(`CREATE TABLE ct(id INTEGER PRIMARY KEY, a INT NOT NULL, pad TEXT NOT NULL)`); err != nil {
							return err
						}
						_, err := setupDB.Exec(
							`WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i < 7) INSERT INTO ct(id, a, pad) SELECT i, 0, 'p' FROM n`,
						)
						return err
					})

					ctx := context.Background()
					stmts := make([]*sql.Stmt, writers)
					for w := 0; w < writers; w++ {
						st, err := env.conns[w].PrepareContext(ctx, `UPDATE ct SET a = a + 1 WHERE id = ?`)
						if err != nil {
							b.Fatalf("prepare worker %d: %v", w, err)
						}
						stmts[w] = st
					}

					runConcurrentBench(b, writers, func(ctx context.Context, w int, op int) (int, error) {
						hotID := (w + op) & 3
						return retryBenchOp(func() error {
							_, err := stmts[w].ExecContext(ctx, hotID)
							return err
						})
					})

					for _, st := range stmts {
						_ = st.Close()
					}
					env.closeAndVerify(b, func(stockDB *sql.DB) error {
						var sum int
						if err := stockDB.QueryRow(`SELECT SUM(a) FROM ct`).Scan(&sum); err != nil {
							return err
						}
						if sum != b.N {
							return fmt.Errorf("SUM(a) = %d, want %d", sum, b.N)
						}
						return nil
					})
				})
			}
		})
	}
}

// BenchmarkMultiStmtTx benchmarks explicit multi-statement database/sql transactions
// (BEGIN IMMEDIATE -> INSERT event -> UPDATE per-worker account -> COMMIT).
func BenchmarkMultiStmtTx(b *testing.B) {
	for _, writers := range benchWriterCounts() {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			for _, variant := range benchVariants {
				b.Run("vfs="+variant.name, func(b *testing.B) {
					rows := max(writers+1, 8)
					env := setupBenchEnv(b, variant, writers, func(setupDB *sql.DB) error {
						if _, err := setupDB.Exec(`
							CREATE TABLE events (
								id INTEGER PRIMARY KEY,
								worker INT NOT NULL,
								payload TEXT NOT NULL
							);
							CREATE TABLE accounts (
								id INTEGER PRIMARY KEY,
								balance INT NOT NULL
							);
						`); err != nil {
							return err
						}
						_, err := setupDB.Exec(
							`WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i < ?) INSERT INTO accounts(id, balance) SELECT i, 0 FROM n`,
							rows,
						)
						return err
					})

					insertStmt, err := env.db.Prepare(`INSERT INTO events(id, worker, payload) VALUES (?, ?, 'hello-multiwriter')`)
					if err != nil {
						b.Fatalf("prepare insert: %v", err)
					}
					updateStmt, err := env.db.Prepare(`UPDATE accounts SET balance = balance + 10 WHERE id = ?`)
					if err != nil {
						b.Fatalf("prepare update: %v", err)
					}

					workerSeq := make([]uint64, writers)
					runConcurrentBench(b, writers, func(ctx context.Context, w int, _ int) (int, error) {
						seq := workerSeq[w]
						workerSeq[w]++
						eventID := (int64(w) << 32) | int64(seq+1)
						return retryBenchTx(ctx, env.conns[w], func(tx *sql.Tx) error {
							if _, err := tx.StmtContext(ctx, insertStmt).ExecContext(ctx, eventID, w); err != nil {
								return err
							}
							if _, err := tx.StmtContext(ctx, updateStmt).ExecContext(ctx, w); err != nil {
								return err
							}
							return nil
						})
					})

					_ = insertStmt.Close()
					_ = updateStmt.Close()
					env.closeAndVerify(b, func(stockDB *sql.DB) error {
						var count, totalBalance int
						if err := stockDB.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&count); err != nil {
							return err
						}
						if count != b.N {
							return fmt.Errorf("events count = %d, want %d", count, b.N)
						}
						if err := stockDB.QueryRow(`SELECT SUM(balance) FROM accounts`).Scan(&totalBalance); err != nil {
							return err
						}
						if want := b.N * 10; totalBalance != want {
							return fmt.Errorf("SUM(balance) = %d, want %d", totalBalance, want)
						}
						return nil
					})
				})
			}
		})
	}
}
