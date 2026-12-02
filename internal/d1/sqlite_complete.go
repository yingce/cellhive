package d1

/*
#include <stdlib.h>
int sqlite3_complete(const char *);
*/
import "C"

import "unsafe"

// The SQLite driver already links the SQLite library used to execute D1 SQL.
func sqliteStatementComplete(sql string) bool {
	text := C.CString(sql)
	defer C.free(unsafe.Pointer(text))
	return C.sqlite3_complete(text) != 0
}
