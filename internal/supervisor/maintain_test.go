package supervisor_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/supervisor"
)

// deleteTest: "should delete a completed job via maintenance", "... - cascade config from queue",
// "should never delete a completed job when deleteAfterSeconds is 0" and its cascade variant. The
// retention sweep deletes completed, failed and cancelled jobs past their deleteAfter and queued
// jobs past their retention, and nothing else: not a recent finished job, not one with deleteAfter
// 0, not an active job, and not a job of another queue in the same table that the manual pass was
// not asked about. A full walk records the retained count.
func TestRetention(t *testing.T) {
	t.Parallel()
	sharedOrPartitioned(t, func(t *testing.T, partition bool) {
		e := newEnv(t)
		e.queue("q", abay.QueueOptions{Partition: partition, RetryLimit: abay.Ptr(0)})
		e.queue("keep", abay.QueueOptions{Partition: partition, DeleteAfter: abay.Ptr(time.Duration(0))})
		e.queue("other", abay.QueueOptions{})
		s, log := e.sup(supervisor.Config{})

		completedOld := e.completed("q", 1)[0]
		completedRecent := e.completed("q", 1)[0]
		failedOld := e.active("q", abay.SendOptions{})
		if res, err := e.c.FailByID(bg, "q", []string{failedOld}, nil, abay.SettleOptions{}); err != nil || res.Affected != 1 {
			t.Fatalf("Fail = %+v, %v", res, err)
		}
		cancelledOld := e.send("q", abay.SendOptions{})
		if res, err := e.c.CancelByID(bg, "q", []string{cancelledOld}, abay.SettleOptions{}); err != nil || res.Affected != 1 {
			t.Fatalf("Cancel = %+v, %v", res, err)
		}
		zeroOld := e.completed("q", 1)[0]
		e.exec(`UPDATE `+e.schema+`.job SET deletion_seconds = 0 WHERE id = $1`, zeroOld)
		cascadeZero := e.completed("keep", 1)[0]
		activeOld := e.active("q", abay.SendOptions{})
		queuedExpired := e.send("q", abay.SendOptions{})
		queuedFresh := e.send("q", abay.SendOptions{})
		otherOld := e.completed("other", 1)[0]

		e.ageFinished(completedOld, failedOld, cancelledOld, zeroOld, cascadeZero, otherOld)
		e.exec(`UPDATE `+e.schema+`.job SET keep_until = now() - interval '1 second' WHERE id = ANY($1::uuid[])`, []string{queuedExpired, activeOld})

		supervise(t, s, "q", "keep")

		e.wantState("", completedOld, failedOld, cancelledOld, queuedExpired)
		e.wantState("completed", completedRecent, zeroOld, cascadeZero, otherOld)
		e.wantState("active", activeOld)
		e.wantState("created", queuedFresh)
		if errs := log.errors(); len(errs) != 0 {
			t.Fatalf("OnError got %v", errs)
		}

		// zeroOld finished before the watermark and stays; completedRecent finished after it. The
		// monitor counted the live jobs before the sweep deleted queuedExpired and failedOld, so
		// total_count adds its 2 queued, 1 active and 1 failed until the next monitor pass, as in
		// pg-boss.
		counts := func() (retained, total int) {
			t.Helper()
			if err := e.pool.QueryRow(bg, `SELECT retained_count, total_count FROM `+e.schema+`.queue WHERE name = 'q'`).Scan(&retained, &total); err != nil {
				t.Fatal(err)
			}
			return retained, total
		}
		if retained, total := counts(); retained != 1 || total != 6 {
			t.Fatalf("retained_count %d, total_count %d; want 1 and 6", retained, total)
		}
		e.dueMonitor("q")
		supervise(t, s, "q")
		if retained, total := counts(); retained != 1 || total != 4 {
			t.Fatalf("after a monitor pass: retained_count %d, total_count %d; want 1 and 4 (queuedFresh, activeOld, zeroOld, completedRecent)", retained, total)
		}
		if e.claimed("maintain_on", "other") || e.claimed("monitor_claim_on", "other") {
			t.Fatal("a pass for q and keep claimed other")
		}
	})
}

// deleteTest: "should delete every expired job when the sweep spans several batches".
func TestRetentionBatches(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	s, _ := e.sup(supervisor.Config{WalkBatchSize: 2})
	var batches atomic.Int32
	supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
		if op == supervisor.OpRetention {
			batches.Add(1)
		}
		return nil
	})

	expiring := e.completed("q", 5)
	e.ageFinished(expiring...)
	kept := e.completed("q", 2)
	e.exec(`UPDATE `+e.schema+`.job SET deletion_seconds = 0 WHERE id = ANY($1::uuid[])`, kept)
	e.ageFinished(kept...)
	queued := e.send("q", abay.SendOptions{})

	supervise(t, s, "q")
	e.wantState("", expiring...)
	e.wantState("completed", kept...)
	e.wantState("created", queued)
	// Eight keys in batches of two: four full batches and the one that finds no edge.
	if n := batches.Load(); n != 5 {
		t.Fatalf("%d retention batches, want 5", n)
	}
	if n := e.int(`SELECT retained_count FROM ` + e.schema + `.queue WHERE name = 'q'`); n != 2 {
		t.Fatalf("retained_count %d, want 2", n)
	}
}

// deleteTest: "should take the jobs deleted so far off the counts when stop() lands between
// deletion batches" and "... when a later batch fails among deletion batches". The walk is cut short
// after one batch of two; the two jobs it deleted come off retained_count and total_count, and the
// queue's maintenance claim is handed back.
func TestPartialWalkReducesCounts(t *testing.T) {
	t.Parallel()
	for _, interruption := range []string{"stop", "error"} {
		t.Run(interruption, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			e.queue("q", abay.QueueOptions{})
			ids := e.completed("q", 5)
			e.ageFinished(ids...)
			e.exec(`UPDATE ` + e.schema + `.queue SET retained_count = 5, retained_on = now(), total_count = 5 WHERE name = 'q'`)

			s, log := e.sup(supervisor.Config{WalkBatchSize: 2})
			var batches atomic.Int32
			batchFailed := errors.New("batch failed")
			supervisor.SetBeforeStatement(s, func(ctx context.Context, op, _ string, _ []string) error {
				if op != supervisor.OpRetention || batches.Add(1) != 2 {
					return nil
				}
				if interruption == "error" {
					return batchFailed
				}
				go s.Stop()
				<-ctx.Done()
				return ctx.Err()
			})

			err := s.Supervise(bg, "q")
			if interruption == "stop" {
				if !errors.Is(err, supervisor.ErrStopped) {
					t.Fatalf("Supervise = %v, want ErrStopped", err)
				}
			} else {
				var se *supervisor.Error
				if !errors.Is(err, batchFailed) || !errors.As(err, &se) || se.Op != supervisor.OpRetention || !slices.Equal(se.Queues, []string{"q"}) {
					t.Fatalf("Supervise = %v, want the retention error of q", err)
				}
			}
			if errs := log.errors(); len(errs) != 0 {
				t.Fatalf("OnError got %v", errs)
			}

			if n := e.int(`SELECT count(*) FROM ` + e.schema + `.job WHERE name = 'q'`); n != 3 {
				t.Fatalf("%d jobs left, want 3", n)
			}
			var retained, total int
			if err := e.pool.QueryRow(bg, `SELECT retained_count, total_count FROM `+e.schema+`.queue WHERE name = 'q'`).Scan(&retained, &total); err != nil {
				t.Fatal(err)
			}
			if retained != 3 || total != 3 {
				t.Fatalf("retained_count %d, total_count %d; want 3 and 3", retained, total)
			}
			if e.claimed("maintain_on", "q") {
				t.Fatal("the unfinished queue kept its maintenance claim")
			}
		})
	}
}

// deleteTest: "should hand back the maintenance claim on the queues a stopped pass did not finish"
// and "should leave a claim another instance took since in place when a stopped pass hands back its
// own". The stop lands in the second queue's first batch: the first queue keeps its claim, the
// others are handed back unless another instance claimed them since.
func TestStoppedPassHandsBackClaims(t *testing.T) {
	t.Parallel()
	for _, reclaimed := range []bool{false, true} {
		t.Run(map[bool]string{false: "released", true: "reclaimed"}[reclaimed], func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			names := []string{"a", "b", "c"}
			for _, name := range names {
				e.queue(name, abay.QueueOptions{})
				e.insert(name, 3)
			}
			s, _ := e.sup(supervisor.Config{WalkBatchSize: 2})
			var batches atomic.Int32
			supervisor.SetBeforeStatement(s, func(ctx context.Context, op, _ string, _ []string) error {
				if op != supervisor.OpRetention || batches.Add(1) != 3 {
					return nil
				}
				if reclaimed {
					e.exec(`UPDATE ` + e.schema + `.queue SET maintain_on = maintain_on + interval '1 second' WHERE name = 'c'`)
				}
				go s.Stop()
				<-ctx.Done()
				return ctx.Err()
			})

			if err := s.Supervise(bg); !errors.Is(err, supervisor.ErrStopped) {
				t.Fatalf("Supervise = %v, want ErrStopped", err)
			}
			got := []bool{e.claimed("maintain_on", "a"), e.claimed("maintain_on", "b"), e.claimed("maintain_on", "c")}
			if want := []bool{true, false, reclaimed}; !slices.Equal(got, want) {
				t.Fatalf("claimed a, b, c = %v, want %v", got, want)
			}
		})
	}
}

// deleteTest: "should hand back the maintenance claim when a walk fails, and report a release that
// fails". Unlike pg-boss, the failure of one queue's walk does not end the pass: the next queue is
// still maintained.
func TestFailedWalkHandsBackAndContinues(t *testing.T) {
	t.Parallel()
	for _, failRelease := range []bool{false, true} {
		t.Run(map[bool]string{false: "release", true: "failed release"}[failRelease], func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			e.queue("a", abay.QueueOptions{})
			e.queue("b", abay.QueueOptions{})
			aOld := e.completed("a", 1)
			bOld := e.completed("b", 1)
			e.ageFinished(append(aOld, bOld...)...)

			s, log := e.sup(supervisor.Config{})
			batchFailed, releaseFailed := errors.New("batch failed"), errors.New("release failed")
			supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, queues []string) error {
				switch {
				case op == supervisor.OpRetention && slices.Equal(queues, []string{"a"}):
					return batchFailed
				case op == supervisor.OpReleaseMaintain && failRelease:
					return releaseFailed
				}
				return nil
			})

			err := s.Supervise(bg)
			var se *supervisor.Error
			if !errors.Is(err, batchFailed) || !errors.As(err, &se) || !slices.Equal(se.Queues, []string{"a"}) {
				t.Fatalf("Supervise = %v, want a's retention error", err)
			}
			errs := log.errors()
			if failRelease {
				if len(errs) != 1 || !errors.Is(errs[0], releaseFailed) {
					t.Fatalf("OnError got %v, want the release failure", errs)
				}
			} else if len(errs) != 0 {
				t.Fatalf("OnError got %v", errs)
			}
			if e.claimed("maintain_on", "a") != failRelease {
				t.Fatalf("a claimed = %v, want %v", !failRelease, failRelease)
			}
			e.wantState("completed", aOld...)
			e.wantState("", bOld...)
			if !e.claimed("maintain_on", "b") {
				t.Fatal("b lost its claim")
			}
		})
	}
}

// The dependency cleanup removes job_dependency rows whose job on either side is gone and keeps
// the rows whose jobs both exist.
func TestDependencyCleanup(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	child := e.send("q", abay.SendOptions{})
	parent := e.send("q", abay.SendOptions{})
	var gone string
	if err := e.pool.QueryRow(bg, `SELECT gen_random_uuid()::text`).Scan(&gone); err != nil {
		t.Fatal(err)
	}
	insert := `INSERT INTO ` + e.schema + `.job_dependency (child_name, child_id, parent_name, parent_id) VALUES ('q', $1, 'q', $2)`
	e.exec(insert, child, parent)
	e.exec(insert, child, gone)
	e.exec(insert, gone, parent)

	s, _ := e.sup(supervisor.Config{WalkBatchSize: 2})
	supervise(t, s, "q")
	rows, err := e.pool.Query(bg, `SELECT child_id::text || '>' || parent_id::text FROM `+e.schema+`.job_dependency`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var dep string
		if err := rows.Scan(&dep); err != nil {
			t.Fatal(err)
		}
		got = append(got, dep)
	}
	if want := []string{child + ">" + parent}; !slices.Equal(got, want) {
		t.Fatalf("dependencies %v, want %v", got, want)
	}
}
