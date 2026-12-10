package abay_test

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
)

// The three Configs of the operations page's process roles, started together on one schema: the API
// server and the command-line tool send, and only the worker process runs the jobs.
func ExampleConfig_roles() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	databaseURL := url

	// docs:begin api
	// An API server that sends jobs, often inside its own pgx.Tx, and runs no workers.
	api := abay.Config{
		Pool:         pool,            // the server's own *pgxpool.Pool
		InstanceName: "api",           // its row in GetInstances
		Supervise:    abay.Ptr(false), // leave the upkeep to the workers
		Schedule:     abay.Ptr(false), // and the schedules
		ResolveFlows: abay.Ptr(false), // and the flow resolver
		ListenNotify: abay.Ptr(false), // no workers here, so no LISTEN connection
	}
	// docs:end api

	// docs:begin worker
	// A worker process: everything on, with errors and warnings logged.
	worker := abay.Config{
		ConnString:   databaseURL,
		InstanceName: "billing-worker",
		// Kubernetes kills a pod 30 s after SIGTERM by default. Stop lets handlers run 20 s, then
		// fails their jobs and waits at most abay.StopHandlerWait (3 s) more.
		StopTimeout: 20 * time.Second,
		OnError:     func(err error) { slog.Error("abay", "err", err) },
		OnWarning: func(w abay.Warning) {
			slog.Warn("abay", "type", w.Type, "msg", w.Message, "data", w.Data)
		},
	}
	// docs:end worker

	// docs:begin cli
	// A command-line tool or cron job that sends a few jobs and exits.
	cli := abay.Config{
		ConnString:       databaseURL,
		Supervise:        abay.Ptr(false),
		Schedule:         abay.Ptr(false),
		ResolveFlows:     abay.Ptr(false),
		ListenNotify:     abay.Ptr(false),
		RegisterInstance: abay.Ptr(false), // its short-lived rows would read as crashed instances
	}
	// docs:end cli

	clients := map[string]*abay.Client{}
	for _, role := range []struct {
		name string
		cfg  abay.Config
	}{{"worker", worker}, {"api", api}, {"cli", cli}} {
		role.cfg.Schema = schema
		c, err := abay.New(role.cfg)
		if err != nil {
			log.Fatal(err)
		}
		if err := c.Start(ctx); err != nil {
			log.Fatal(err)
		}
		defer c.Stop(ctx)
		clients[role.name] = c
	}

	type report struct {
		From string `json:"from"`
	}
	if err := clients["worker"].CreateQueue(ctx, "reports", abay.QueueOptions{Notify: true}); err != nil {
		log.Fatal(err)
	}
	ran := make(chan string)
	_, err = clients["worker"].WorkJob(ctx, "reports", func(ctx context.Context, job *abay.Job) error {
		var r report
		if err := job.Unmarshal(&r); err != nil {
			return err
		}
		ran <- r.From
		return nil
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}
	for _, from := range []string{"api", "cli"} {
		if _, err := clients[from].Send(ctx, "reports", report{From: from}, abay.SendOptions{}); err != nil {
			log.Fatal(err)
		}
		fmt.Println("the worker ran a job sent by", <-ran)
	}

	// Output:
	// the worker ran a job sent by api
	// the worker ran a job sent by cli
}
