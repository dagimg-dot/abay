package abay_test

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"github.com/dagimg-dot/abay"
)

// Schedule stores a cron schedule in the database. Whichever started client holds the scheduler's
// claim sends its jobs, once per occurrence across every instance.
func ExampleClient_Schedule() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	abayClient, err := abay.New(abay.Config{ConnString: url, Schema: schema})
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)

	if err := abayClient.CreateQueue(ctx, "digest", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}

	// 07:00 on weekdays, Berlin time. If every instance is down at 07:00, one job is sent for the
	// missed occurrences when scheduling resumes.
	err = abayClient.Schedule(ctx, "digest", "0 7 * * 1-5", map[string]string{"edition": "morning"}, abay.ScheduleOptions{
		Key:      "weekday-morning",
		TimeZone: "Europe/Berlin",
		Missed:   abay.MissedOnce,
	})
	if err != nil {
		log.Fatal(err)
	}

	schedules, err := abayClient.GetSchedules(ctx, abay.GetSchedulesOptions{Queue: "digest"})
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range schedules {
		fmt.Printf("%s/%s: %q in %s, missed: %s\n", s.Queue, s.Key, s.Cron, s.TimeZone, s.Options.Missed)
	}

	// Output:
	// digest/weekday-morning: "0 7 * * 1-5" in Europe/Berlin, missed: once
}

// PreviewSchedule lists the next occurrences of a cron expression or an RRULE without storing
// anything or reading the database, so it works before Start. Passing the last occurrence back as
// From lists the next page.
func ExampleClient_PreviewSchedule() {
	abayClient, err := abay.New(abay.Config{ConnString: "postgres://localhost/app"})
	if err != nil {
		log.Fatal(err)
	}
	from := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

	// 03:00 Chicago time. March 8 is the first day of daylight saving time there.
	daily, err := abayClient.PreviewSchedule("0 3 * * *", abay.PreviewScheduleOptions{
		TimeZone: "America/Chicago",
		From:     from.AddDate(0, 0, 6),
		Count:    3,
	})
	if err != nil {
		log.Fatal(err)
	}
	// 17:00 on the last Friday of each month, Chicago time.
	monthly, err := abayClient.PreviewSchedule("FREQ=MONTHLY;BYDAY=-1FR;BYHOUR=17", abay.PreviewScheduleOptions{
		TimeZone: "America/Chicago",
		From:     from,
		Count:    2,
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, t := range append(daily, monthly...) {
		fmt.Println(t.Format(time.RFC3339))
	}

	// Output:
	// 2026-03-07T09:00:00Z
	// 2026-03-08T08:00:00Z
	// 2026-03-09T08:00:00Z
	// 2026-03-27T22:00:00Z
	// 2026-04-24T22:00:00Z
}

// Schedule also takes an RFC 5545 recurrence rule, for calendars cron cannot express: here 17:00
// on the last weekday of every month, New York time. GetSchedules reports it as an RRULE.
func ExampleClient_Schedule_rrule() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	abayClient, err := abay.New(abay.Config{ConnString: url, Schema: schema})
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)

	if err := abayClient.CreateQueue(ctx, "invoices", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}

	err = abayClient.Schedule(ctx, "invoices", "FREQ=MONTHLY;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-1;BYHOUR=17;BYMINUTE=0", nil, abay.ScheduleOptions{
		Key:      "month-end",
		TimeZone: "America/New_York",
	})
	if err != nil {
		log.Fatal(err)
	}

	schedules, err := abayClient.GetSchedules(ctx, abay.GetSchedulesOptions{Queue: "invoices"})
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range schedules {
		fmt.Printf("%s/%s: %s %q in %s\n", s.Queue, s.Key, s.Kind, s.Cron, s.TimeZone)
	}

	// Output:
	// invoices/month-end: rrule "FREQ=MONTHLY;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-1;BYHOUR=17;BYMINUTE=0" in America/New_York
}

// ScheduleEvery sends a job at every multiple of an interval. The queue needs Notify, so workers
// are woken at once, and PolicyShort, so a slow tick drops the next job instead of queueing it.
func ExampleClient_ScheduleEvery() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	abayClient, err := abay.New(abay.Config{
		ConnString: url,
		Schema:     schema,
		// The scheduler reads new schedules at each claim. One second instead of the default 30s
		// lets the first tick arrive quickly.
		CronMonitorInterval: time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)

	err = abayClient.CreateQueue(ctx, "dispatch.tick", abay.QueueOptions{Policy: abay.PolicyShort, Notify: true})
	if err != nil {
		log.Fatal(err)
	}

	ticks := make(chan struct{}, 1)
	_, err = abayClient.WorkJob(ctx, "dispatch.tick", func(ctx context.Context, job *abay.Job) error {
		select {
		case ticks <- struct{}{}:
		case <-ctx.Done():
		}
		return nil
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}

	if err := abayClient.ScheduleEvery(ctx, "dispatch.tick", 200*time.Millisecond, nil, abay.ScheduleOptions{}); err != nil {
		log.Fatal(err)
	}
	for range 3 {
		<-ticks
	}
	fmt.Println("worked 3 ticks")

	// Output:
	// worked 3 ticks
}

// Leader runs a function in process, every interval, on whichever client holds a named lease. It
// writes no job rows.
func ExampleClient_Leader() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	abayClient, err := abay.New(abay.Config{ConnString: url, Schema: schema})
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)

	var runs atomic.Int32
	third := make(chan struct{})
	l, err := abayClient.Leader(ctx, "dispatcher", 50*time.Millisecond, func(ctx context.Context) error {
		// Re-read current state and act on it. ctx is cancelled if the lease is lost.
		if runs.Add(1) == 3 {
			close(third)
		}
		return nil
	}, abay.LeaderOptions{})
	if err != nil {
		log.Fatal(err)
	}

	<-third
	fmt.Println("leading:", l.IsLeader())
	// Stop waits for a running call to return and releases the lease.
	if err := l.Stop(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("leading after Stop:", l.IsLeader())

	// Output:
	// leading: true
	// leading after Stop: false
}
