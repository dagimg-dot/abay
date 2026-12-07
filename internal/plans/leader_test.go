package plans

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	holderA = "0b6f1e1c-6d0e-4c55-9a4c-6f5f2a7b1a01"
	holderB = "0b6f1e1c-6d0e-4c55-9a4c-6f5f2a7b1a02"
)

type leaderClaim struct {
	held      bool
	expiresOn *time.Time
	remaining *float64
}

func claimLeader(t *testing.T, pool *pgxpool.Pool, s, name, holder string, ttlMs float64) leaderClaim {
	t.Helper()
	var c leaderClaim
	if err := pool.QueryRow(context.Background(), ClaimLeader(s), name, holder, ttlMs).Scan(&c.held, &c.expiresOn, &c.remaining); err != nil {
		t.Fatalf("claim %s for %s: %v", name, holder, err)
	}
	return c
}

// The claim inserts a missing row, renews the holder's own row, refuses a live lease held by
// another holder while reporting its expiry, and takes over a lease that ran out by job_now(). The
// release deletes the row only for its holder. All time is job_now(), frozen here.
func TestLeaderClaimAndRelease(t *testing.T) {
	t.Parallel()
	pool, s := installed(t)
	ctx := context.Background()
	exec(t, pool, `CREATE OR REPLACE FUNCTION `+s+`.job_now() RETURNS timestamp with time zone AS $$ SELECT '2026-06-15 12:00:00+00'::timestamptz $$ LANGUAGE sql STABLE`)
	frozen := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

	got := claimLeader(t, pool, s, "loop", holderA, 5000)
	if !got.held || got.expiresOn == nil || !got.expiresOn.Equal(frozen.Add(5*time.Second)) || got.remaining == nil || *got.remaining != 5000 {
		t.Fatalf("first claim = held %v, expires %v, remaining %v; want held at +5s", got.held, got.expiresOn, got.remaining)
	}

	got = claimLeader(t, pool, s, "loop", holderB, 5000)
	if got.held || got.expiresOn == nil || !got.expiresOn.Equal(frozen.Add(5*time.Second)) || *got.remaining != 5000 {
		t.Fatalf("claim by another holder = held %v, expires %v, remaining %v; want refused, A's expiry", got.held, got.expiresOn, got.remaining)
	}

	// A renewal sets a new expiry from job_now() and the bound TTL.
	got = claimLeader(t, pool, s, "loop", holderA, 1500)
	if !got.held || !got.expiresOn.Equal(frozen.Add(1500*time.Millisecond)) {
		t.Fatalf("renewal = held %v, expires %v; want held at +1.5s", got.held, got.expiresOn)
	}

	// Once the lease has run out by job_now(), anyone takes it; exactly at expiry counts as run out.
	exec(t, pool, `UPDATE `+s+`.leader SET expires_on = `+s+`.job_now() WHERE name = 'loop'`)
	got = claimLeader(t, pool, s, "loop", holderB, 5000)
	if !got.held {
		t.Fatal("claim of an expired lease was refused")
	}
	if got := claimLeader(t, pool, s, "loop", holderA, 5000); got.held {
		t.Fatal("old holder renewed a lease taken over by another")
	}

	// Names are independent.
	if got := claimLeader(t, pool, s, "other", holderA, 5000); !got.held {
		t.Fatal("claim of a second name was refused")
	}

	tag, err := pool.Exec(ctx, ReleaseLeader(s), "loop", holderA)
	if err != nil || tag.RowsAffected() != 0 {
		t.Fatalf("release by a non-holder deleted %d rows, %v", tag.RowsAffected(), err)
	}
	tag, err = pool.Exec(ctx, ReleaseLeader(s), "loop", holderB)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("release by the holder deleted %d rows, %v", tag.RowsAffected(), err)
	}
	got = claimLeader(t, pool, s, "loop", holderA, 5000)
	if !got.held {
		t.Fatal("claim after release was refused")
	}
}
