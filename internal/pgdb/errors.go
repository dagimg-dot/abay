package pgdb

import (
	"errors"
	"io"
	"net"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5/pgconn"
)

// SQLSTATE codes abay branches on.
const (
	CodeUniqueViolation     = "23505"
	CodeForeignKeyViolation = "23503"
	CodeCheckViolation      = "23514"
	CodeUndefinedTable      = "42P01"
	CodeLockNotAvailable    = "55P03"
	CodeDivisionByZero      = "22012"
	CodeDeadlockDetected    = "40P01"
	CodeSerialization       = "40001"
)

// IsTransient reports whether err is worth running again unchanged: a connection error (see
// IsConnectionError, which covers server shutdown), a deadlock (40P01) or a serialization failure
// (40001).
func IsTransient(err error) bool {
	switch SQLState(err) {
	case CodeDeadlockDetected, CodeSerialization:
		return true
	}
	return IsConnectionError(err)
}

// SQLState returns the SQLSTATE of the first PostgreSQL error in err's chain, or "" when err did
// not come from the server.
func SQLState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

// PgError returns the first PostgreSQL error in err's chain, or nil.
func PgError(err error) *pgconn.PgError {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr
	}
	return nil
}

// IsUniqueViolation reports whether err is a unique_violation (23505).
func IsUniqueViolation(err error) bool { return SQLState(err) == CodeUniqueViolation }

// IsForeignKeyViolation reports whether err is a foreign_key_violation (23503).
func IsForeignKeyViolation(err error) bool { return SQLState(err) == CodeForeignKeyViolation }

// IsCheckViolation reports whether err is a check_violation (23514). An insert into a partition
// whose constraint excludes the row reports this code too.
func IsCheckViolation(err error) bool { return SQLState(err) == CodeCheckViolation }

// IsUndefinedTable reports whether err is an undefined_table (42P01).
func IsUndefinedTable(err error) bool { return SQLState(err) == CodeUndefinedTable }

// IsLockNotAvailable reports whether err is a lock_not_available (55P03), raised by a NOWAIT lock
// that was busy and by a lock wait that exceeded lock_timeout.
func IsLockNotAvailable(err error) bool { return SQLState(err) == CodeLockNotAvailable }

// connectionSQLStates are the server's admin_shutdown, crash_shutdown and cannot_connect_now.
// Class 08 (connection_exception) is matched by prefix.
var connectionSQLStates = map[string]bool{"57P01": true, "57P02": true, "57P03": true}

// IsConnectionError reports whether err says the connection went away or could not be made, so
// the statement can be run again on another connection. It matches pg-boss's list: SQLSTATE class
// 08 and 57P01-57P03 from the server, and on the client side refused, reset or broken sockets, a
// closed connection, an unexpected EOF and a failed connect. A cancelled or expired context is not
// a connection error.
func IsConnectionError(err error) bool {
	if err == nil {
		return false
	}
	if code := SQLState(err); code != "" {
		return connectionSQLStates[code] || strings.HasPrefix(code, "08")
	}
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return true
	}
	for _, target := range []error{
		syscall.ECONNRESET,
		syscall.ECONNREFUSED,
		syscall.EPIPE,
		syscall.ETIMEDOUT,
		syscall.ENOTCONN,
		pgconn.ErrConnClosed,
		net.ErrClosed,
		io.EOF,
		io.ErrUnexpectedEOF,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}
