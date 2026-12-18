#include <stdlib.h>
#include "multiwriter.h"
#include "mw_cgo.h"

static void mw_cgo_sql_version(sqlite3_context *ctx, int argc, sqlite3_value **argv) {
	(void)argc;
	(void)argv;
	sqlite3_result_text(ctx, MW_VERSION, -1, SQLITE_STATIC);
}

static void mw_cgo_sql_version_number(sqlite3_context *ctx, int argc, sqlite3_value **argv) {
	(void)argc;
	(void)argv;
	sqlite3_result_int(ctx, MW_VERSION_NUMBER);
}

static int mw_cgo_auto_init(sqlite3 *db, char **err, const sqlite3_api_routines *api) {
	(void)err;
	(void)api;
	int rc = sqlite3_create_function(db, "mw_version", 0, SQLITE_UTF8 | SQLITE_DETERMINISTIC, NULL, mw_cgo_sql_version, NULL, NULL);
	if (rc == SQLITE_OK) {
		rc = sqlite3_create_function(db, "mw_version_number", 0, SQLITE_UTF8 | SQLITE_DETERMINISTIC, NULL, mw_cgo_sql_version_number, NULL, NULL);
	}
	return rc;
}

int mw_cgo_register(int make_default) {
	// Workaround for admit_mu vs gate_closing deadlock in sqlite-multiwriter
	// when synchronous < FULL and concurrent writers > admit_cap (min(nproc, 16)).
	// github.com/litesql/go-sqlite3 sets PRAGMA synchronous = NORMAL by default.
	if (getenv("MW_ADMIT") == NULL) {
#ifdef _WIN32
		_putenv_s("MW_ADMIT", "0");
#else
		setenv("MW_ADMIT", "0", 0);
#endif
	}

	int rc = sqlite3_initialize();
	if (rc != SQLITE_OK) {
		return rc;
	}

	rc = mw_vfs_register(make_default);
	if (rc != SQLITE_OK) {
		return rc;
	}

	return sqlite3_auto_extension((void (*)(void))mw_cgo_auto_init);
}

const char *mw_cgo_version(void) {
	return mw_version();
}
