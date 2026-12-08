package schema

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/dagimg-dot/abay/internal/pgdb"
)

// DefaultName is the schema abay installs into when none is configured.
const DefaultName = "abay"

// ErrInvalidName is wrapped by every error the name validators return.
var ErrInvalidName = errors.New("invalid name")

// maxNameBytes is the longest resolved schema name accepted. Postgres silently truncates
// identifiers at 63 bytes; 50 leaves room and matches pg-boss.
const maxNameBytes = 50

var (
	queueNameRE = regexp.MustCompile(`^[\w.\-/]+$`)
	tableNameRE = regexp.MustCompile(`^(job_common|j[0-9a-f]{56})$`)
	nonWordRE   = regexp.MustCompile(`\W`)
	controlRE   = regexp.MustCompile("[\x00-\x1f\x7f]")
	bareLower   = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)
)

// isQuoted reports whether a configured schema string is written in double quotes.
func isQuoted(s string) bool {
	return len(s) > 1 && strings.HasPrefix(s, `"`) && strings.HasSuffix(s, `"`)
}

// ValidateName checks a configured schema string by pg-boss's rule. A bare name may hold only
// ASCII letters, digits and underscores and may not start with a digit; Postgres folds it to lower
// case. A name written in double quotes is used verbatim and may hold anything except double and
// single quotes, percent and dollar signs, periods, backslashes and control characters. Either
// way the resolved name is 1 to 50 bytes. The configured string is interpolated into SQL as an
// identifier, which is why these rules are strict.
func ValidateName(name string) error {
	quoted := isQuoted(name)
	resolved := name
	if quoted {
		resolved = name[1 : len(name)-1]
	}
	if resolved == "" {
		return fmt.Errorf("%w: schema name cannot be empty", ErrInvalidName)
	}
	if len(resolved) > maxNameBytes {
		return fmt.Errorf("%w: schema name cannot exceed %d bytes", ErrInvalidName, maxNameBytes)
	}
	if quoted {
		if problem := quotedNameProblem(resolved); problem != "" {
			return fmt.Errorf("%w: quoted schema name %s", ErrInvalidName, problem)
		}
		return nil
	}
	remedy := ` Pass it quoted to use it verbatim: "\"` + name + `\""`
	if problem := quotedNameProblem(name); problem != "" {
		remedy = " Quoting will not help: a quoted name " + problem + "."
	}
	if nonWordRE.MatchString(name) {
		return fmt.Errorf("%w: schema name %q can only contain alphanumeric characters or underscores when unquoted.%s", ErrInvalidName, name, remedy)
	}
	if name[0] >= '0' && name[0] <= '9' {
		return fmt.Errorf("%w: schema name %q cannot start with a number when unquoted.%s", ErrInvalidName, name, remedy)
	}
	return nil
}

func quotedNameProblem(resolved string) string {
	switch {
	case strings.Contains(resolved, `"`):
		return "cannot contain double quotes"
	case strings.Contains(resolved, "'"):
		return "cannot contain single quotes"
	case strings.Contains(resolved, "%"):
		return "cannot contain percent signs"
	case strings.Contains(resolved, "$"):
		return "cannot contain dollar signs"
	case strings.Contains(resolved, "."):
		return "cannot contain periods"
	case strings.Contains(resolved, `\`):
		return "cannot contain backslashes"
	case controlRE.MatchString(resolved):
		return "cannot contain control characters"
	}
	return ""
}

// Resolve returns the name Postgres stores in the catalog for a configured schema string: the
// contents of a quoted name verbatim, a bare name folded to lower case. Use it wherever a name is
// compared with pg_namespace.nspname.
func Resolve(name string) string {
	if isQuoted(name) {
		return name[1 : len(name)-1]
	}
	return strings.ToLower(name)
}

// ValidateQueueName checks a queue name: non-empty, made of ASCII letters, digits, underscores,
// periods, hyphens and forward slashes. The same rule applies to a dead letter queue name.
func ValidateQueueName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: queue name is required", ErrInvalidName)
	}
	if !queueNameRE.MatchString(name) {
		return fmt.Errorf("%w: queue name %q can only contain alphanumeric characters, underscores, hyphens, periods, or forward slashes", ErrInvalidName, name)
	}
	return nil
}

// ValidateTableName checks a physical job table name read from queue.table_name before it is
// interpolated into SQL: the shared default partition job_common, or a per-queue partition named
// 'j' followed by the 56 hex digits of sha224(queue name).
func ValidateTableName(name string) error {
	if !tableNameRE.MatchString(name) {
		return fmt.Errorf("%w: %q is not a job table name", ErrInvalidName, name)
	}
	return nil
}

// Qualify returns schema.object for interpolation into SQL. schema must be a configured schema
// string that passed ValidateName, and object a constant or a name that passed ValidateTableName.
func Qualify(schema, object string) string {
	return schema + "." + object
}

// SQLLiteral returns s as an escape string literal (E'...') for the few statements that cannot take bind
// parameters, such as DO blocks. Backslashes and quotes are doubled, so the literal reads the same
// whatever standard_conforming_strings is set to.
func SQLLiteral(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `''`)
	return "E'" + s + "'"
}

// ScheduleNotifyPayload is the payload of the NOTIFY a statement that stores, changes or removes a
// schedule sends on the schema's channel, so the instance holding the scheduler's lease reads its
// schedules again. It holds a colon, which no queue name may hold, so it never reads as the queue
// name every other payload on the channel is.
const ScheduleNotifyPayload = "schedules:changed"

// FlowNotifyPrefix starts the payload of the NOTIFY a complete statement sends on the schema's
// channel when it completed a flow parent (a job with blocking set). The parent's queue name
// follows the prefix, for example "flows:resolve:extract", so the flow resolver of every listening
// instance runs a pass over that queue at once instead of at its next interval. The prefix holds a
// colon, which no queue name may hold, so the payload never reads as a queue name. abay addition.
const FlowNotifyPrefix = "flows:resolve:"

// NotifyChannelSQL returns the SQL expression for the LISTEN/NOTIFY channel of a schema: 'abay_'
// followed by the first 24 hex digits of sha224 of the normalized schema name. Channels share one
// namespace per database and are limited to 63 bytes, hence the hash. Producers and listeners must
// both use this expression so they agree.
func NotifyChannelSQL(schema string) string {
	return "('abay_' || left(encode(sha224('" + pgdb.NormalizeSchemaName(schema) + "'::bytea), 'hex'), 24))"
}
