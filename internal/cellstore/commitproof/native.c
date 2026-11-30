#include "../../sqliteheaders/sqlite3.h"
#include <string.h>

/* Opt-in experimental bridge, using public SQLite APIs only. No Go pointers
 * cross the boundary. Function lifetime owns the native hook state. */
typedef struct {
  sqlite3 *db;
  sqlite3_int64 sequence;
  int frames;
  int installed;
  int invalid;
  unsigned char identity[16];
} ProofState;

static int committed(void *arg, sqlite3 *db, const char *schema, int frames) {
  ProofState *s = arg;
  (void)db;
  if (strcmp(schema, "main") == 0) {
    if (s->sequence == 0x7fffffffffffffffLL) s->invalid = 1;
    else s->sequence++;
    s->frames = frames;
  }
  /* Reporting a hook error would misrepresent an already committed write. */
  return SQLITE_OK;
}

static void destroy(void *arg) {
  ProofState *s = arg;
  if (s->installed) sqlite3_wal_hook(s->db, 0, 0);
  sqlite3_free(s);
}

static void state(sqlite3_context *ctx, int argc, sqlite3_value **argv) {
  ProofState *s = sqlite3_user_data(ctx);
  int op = sqlite3_value_int(argv[0]);
  (void)argc;
  if (!sqlite3_get_autocommit(s->db)) {
    sqlite3_result_error(ctx, "commitproof: transaction still active", -1);
    return;
  }
  if (op == 0 && !s->installed) {
    sqlite3_wal_hook(s->db, committed, s);
    s->installed = 1;
  } else if (!s->installed) {
    sqlite3_result_error(ctx, "commitproof: not enabled", -1);
    return;
  } else if (sqlite3_wal_hook(s->db, committed, s) != s) {
    /* wal_autocheckpoint also replaces this hook. Never silently lose events. */
    s->invalid = 1;
  }
  if (s->invalid) sqlite3_result_error(ctx, "commitproof: hook provenance lost", -1);
  else if (op == 4) {
    /* Host-only observation-era boundary. The caller must have proved all
     * preceding writes while holding the exclusive writer connection. */
    s->sequence = 0;
    s->frames = 0;
    sqlite3_randomness(sizeof(s->identity), s->identity);
    sqlite3_result_int(ctx, 0);
  }
  else if (op == 0 || op == 1) sqlite3_result_int64(ctx, s->sequence);
  else if (op == 2) sqlite3_result_int(ctx, s->frames);
  else if (op == 3) sqlite3_result_blob(ctx, s->identity, sizeof(s->identity), SQLITE_TRANSIENT);
  else sqlite3_result_error(ctx, "commitproof: invalid operation", -1);
}

static int initialize(sqlite3 *db, char **err, const sqlite3_api_routines *api) {
  ProofState *s = sqlite3_malloc(sizeof(*s));
  (void)err; (void)api;
  if (!s) return SQLITE_NOMEM;
  memset(s, 0, sizeof(*s));
  s->db = db;
  sqlite3_randomness(sizeof(s->identity), s->identity);
  return sqlite3_create_function_v2(db, "_cf_commitproof", 1,
      SQLITE_UTF8 | SQLITE_DIRECTONLY, s, state, 0, 0, destroy);
}

int cellhive_commitproof_register(void) {
  return sqlite3_auto_extension((void (*)(void))initialize);
}
