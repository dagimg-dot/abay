package abay_test

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
)

// enqueueOrderSQL is the trigger the "Creating jobs from SQL" guide shows, byte for byte, for the
// default schema abay. The example runs it in its throwaway schema.
const enqueueOrderSQL = `CREATE FUNCTION enqueue_order() RETURNS trigger AS $$
BEGIN
  PERFORM abay.send('orders.assign', jsonb_build_object('orderId', NEW.id),
                    jsonb_build_object('singletonKey', NEW.id::text));
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER enqueue_order AFTER INSERT ON orders
  FOR EACH ROW EXECUTE FUNCTION enqueue_order();
`

type orderAssignment struct {
	OrderID int `json:"orderId"`
}

// A trigger calls the SQL function send, so inserting a row creates a job in the same transaction,
// and a Go worker picks the job up like any other.
func Example_sqlTrigger() {
	url, schema, cleanup := exampleDB() // the test database and a throwaway schema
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

	if err := abayClient.CreateQueue(ctx, "orders.assign", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}

	// The application's own pool, with the throwaway schema standing in for both the application's
	// schema and abay's.
	poolCfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		log.Fatal(err)
	}
	poolCfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `CREATE TABLE orders (id bigint PRIMARY KEY, item text NOT NULL)`); err != nil {
		log.Fatal(err)
	}
	if _, err := pool.Exec(ctx, strings.ReplaceAll(enqueueOrderSQL, "abay.", schema+".")); err != nil {
		log.Fatal(err)
	}

	// docs:begin sql
	// The trigger sends an orders.assign job in the same transaction as the row.
	_, err = pool.Exec(ctx, `INSERT INTO orders (id, item) VALUES ($1, $2)`, 42, "desk lamp")
	if err != nil {
		log.Fatal(err)
	}

	// A Go worker handles it like any other job.
	assigned := make(chan int, 1)
	_, err = abayClient.WorkJob(ctx, "orders.assign", func(ctx context.Context, job *abay.Job) error {
		var o orderAssignment
		if err := job.Unmarshal(&o); err != nil {
			return err
		}
		assigned <- o.OrderID
		return nil
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("assigned order", <-assigned)
	// docs:end sql

	// Output:
	// assigned order 42
}
