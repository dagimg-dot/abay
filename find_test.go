package abay

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

// getJobTest.
func TestGetJob(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustCreate(t, c, "other", QueueOptions{Partition: true})
	id := mustSend(t, c, "q", map[string]string{"a": "b"}, SendOptions{SingletonKey: "k"})

	j, err := c.GetJob(bg, "q", strings.ToUpper(id), GetJobOptions{})
	if err != nil || j == nil || j.ID != id || !j.HasMetadata || j.State != JobCreated || j.SingletonKey != "k" ||
		string(j.Data) != `{"a": "b"}` {
		t.Fatalf("GetJob = %+v, %v", j, err)
	}
	// Another queue's job, an unknown id: nil, no error.
	if j, err := c.GetJob(bg, "other", id, GetJobOptions{}); err != nil || j != nil {
		t.Fatalf("GetJob from another queue = %v, %v", j, err)
	}
	if j, err := c.GetJob(bg, "q", "00000000-0000-0000-0000-000000000000", GetJobOptions{}); err != nil || j != nil {
		t.Fatalf("GetJob of an unknown id = %v, %v", j, err)
	}
	if _, err := c.GetJob(bg, "q", "nope", GetJobOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("GetJob of a bad id: %v", err)
	}
	if _, err := c.GetJob(bg, "missing", id, GetJobOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("GetJob on a missing queue: %v", err)
	}
}

// findJobsTest: filters, order and paging.
func TestFindJobs(t *testing.T) {
	t.Parallel()
	for _, partition := range []bool{false, true} {
		t.Run(map[bool]string{false: "shared", true: "partitioned"}[partition], func(t *testing.T) {
			t.Parallel()
			c := jobsClient(t, QueueOptions{Partition: partition})
			var all []string
			for i := range 5 {
				all = append(all, mustSend(t, c, "q", map[string]any{"i": i, "even": i%2 == 0}, SendOptions{SingletonKey: []string{"a", "b"}[i%2]}))
			}
			fetchOne(t, c, "q", all[0])

			find := func(o FindJobsOptions) []string {
				t.Helper()
				jobs, err := c.FindJobs(bg, "q", o)
				if err != nil {
					t.Fatalf("FindJobs(%+v): %v", o, err)
				}
				for _, j := range jobs {
					if !j.HasMetadata {
						t.Fatalf("job %s without metadata", j.ID)
					}
				}
				return jobIDs(jobs)
			}
			if got := find(FindJobsOptions{}); !slices.Equal(got, all) {
				t.Fatalf("all = %v, want %v in creation order", got, all)
			}
			if got := find(FindJobsOptions{ID: strings.ToUpper(all[2])}); !slices.Equal(got, all[2:3]) {
				t.Fatalf("by id = %v", got)
			}
			if got := find(FindJobsOptions{Key: "b"}); !slices.Equal(got, []string{all[1], all[3]}) {
				t.Fatalf("by key = %v", got)
			}
			if got := find(FindJobsOptions{Data: map[string]bool{"even": true}}); !slices.Equal(got, []string{all[0], all[2], all[4]}) {
				t.Fatalf("by data = %v", got)
			}
			if got := find(FindJobsOptions{Data: map[string]any{"even": true}, Key: "a", Queued: true}); !slices.Equal(got, []string{all[2], all[4]}) {
				t.Fatalf("by data, key and queued = %v", got)
			}

			// Paging with After walks the whole list once.
			var paged []string
			after := ""
			for {
				page := find(FindJobsOptions{Limit: 2, After: after})
				if len(page) == 0 {
					break
				}
				paged = append(paged, page...)
				after = page[len(page)-1]
			}
			if !slices.Equal(paged, all) {
				t.Fatalf("paged = %v, want %v", paged, all)
			}

			// Jobs inserted together share created_on; id orders them.
			ids, err := c.Insert(bg, "q", []JobInsert{{}, {}, {}}, InsertOptions{})
			if err != nil {
				t.Fatal(err)
			}
			slices.Sort(ids)
			if got := find(FindJobsOptions{After: all[4]}); !slices.Equal(got, ids) {
				t.Fatalf("after the last single send = %v, want %v", got, ids)
			}
			if got := find(FindJobsOptions{After: ids[0], Limit: 1}); !slices.Equal(got, ids[1:2]) {
				t.Fatalf("after the first of a batch = %v, want %s", got, ids[1])
			}

			// A deleted anchor is an error, not a silently short list.
			if _, err := c.DeleteJobByID(bg, "q", []string{all[1]}, SettleOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := c.FindJobs(bg, "q", FindJobsOptions{After: all[1]}); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("After a deleted job: %v", err)
			}
			for _, o := range []FindJobsOptions{{Limit: -1}, {Limit: 100001}, {ID: "x"}, {After: "x"}, {Data: func() {}}} {
				if _, err := c.FindJobs(bg, "q", o); !errors.Is(err, ErrInvalidArgument) {
					t.Fatalf("FindJobs(%+v): %v, want ErrInvalidArgument", o, err)
				}
			}
			if _, err := c.FindJobs(bg, "missing", FindJobsOptions{}); !errors.Is(err, ErrQueueNotFound) {
				t.Fatalf("FindJobs on a missing queue: %v", err)
			}
		})
	}
}
