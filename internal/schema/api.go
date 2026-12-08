package schema

import (
	"errors"
	"fmt"
)

// The SQL API (DESIGN D7) is four functions, <schema>.send, <schema>.send_batch, <schema>.publish
// and <schema>.upsert, installed with the tables as part of every schema version. Their bodies are
// generated from the statement builders in package plans, so they run the same statements as Go's
// Send, Insert, Publish and Upsert. plans imports this package for names and qualification, so the
// dependency is inverted: plans registers its generator here when it is initialized, and every
// program that installs a schema through abay links plans.

// apiFunctions builds the CREATE OR REPLACE FUNCTION statements of the SQL API for a configured
// schema string. Set once, by package plans at init.
var apiFunctions func(schema string) []string

// ErrAPINotRegistered means no SQL API generator was registered, so a schema cannot be installed
// or migrated. Linking package plans registers it.
var ErrAPINotRegistered = errors.New("the SQL API generator is not registered: import github.com/dagimg-dot/abay/internal/plans")

// RegisterAPIFunctions sets the generator of the SQL API functions. Package plans calls it from
// init; nothing else should.
func RegisterAPIFunctions(f func(schema string) []string) { apiFunctions = f }

// APIFunctions returns the CREATE OR REPLACE FUNCTION statements of the SQL API for schema, a
// configured schema string that passed ValidateName. A migration step that changes the job table
// includes them, so the functions are replaced in the same step and never go stale.
func APIFunctions(schema string) ([]string, error) {
	if apiFunctions == nil {
		return nil, fmt.Errorf("install schema %s: %w", schema, ErrAPINotRegistered)
	}
	return apiFunctions(schema), nil
}

// migration upgrades a schema from version from to from+1. Its statements run in order inside the
// transaction that holds the install advisory lock, after every earlier step and before the version
// row is updated, so an upgrade is all or nothing.
type migration struct {
	from       int
	statements func(schema string) ([]string, error)
}

// migrations is abay's ordered list of schema upgrades, one step per version, keyed by the version
// each step starts from. It is empty: version 1 is the first abay schema. A step that changes the
// job table returns APIFunctions(schema) among its statements.
var migrations = []migration{}

// migrationPath returns the steps that take a schema from version from to target, in order, or an
// error naming the first version no step starts from.
func migrationPath(steps []migration, from, target int) ([]migration, error) {
	byFrom := make(map[int]migration, len(steps))
	for _, s := range steps {
		byFrom[s.from] = s
	}
	var path []migration
	for v := from; v < target; v++ {
		s, ok := byFrom[v]
		if !ok {
			return nil, fmt.Errorf("no migration from schema version %d", v)
		}
		path = append(path, s)
	}
	return path, nil
}
