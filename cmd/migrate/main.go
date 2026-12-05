package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/gocql/gocql"
	"github.com/twmb/franz-go/pkg/kadm"

	"notification-service/internal/app"
	"notification-service/internal/blob"
	"notification-service/internal/config"
	"notification-service/internal/kafkax"
	"notification-service/internal/store/dynamo"
)

type cfg struct {
	config.Base
	config.Kafka
	config.Dynamo
	config.S3
	Replication int16    `env:"KAFKA_REPLICATION" envDefault:"3"`
	ScyllaHosts []string `env:"SCYLLA_HOSTS" envSeparator:","`
	ScyllaCQL   string   `env:"SCYLLA_SCHEMA" envDefault:"deploy/db/scylla/live.cql"`
}

// main creates DynamoDB tables and Kafka topics idempotently.
func main() {
	c, err := config.Load[cfg]()
	if err != nil {
		panic(err)
	}
	c.ServiceName = "migrate"
	c.AdminAddr = ""

	app.Run(c.Base, nil, func(rt app.Runtime) error {
		awsCfg, err := dynamo.LoadAWS(rt.Ctx, c.Dynamo)
		if err != nil {
			return err
		}
		db := dynamo.NewClient(awsCfg, c.Dynamo)
		if err := retry(rt.Ctx, func() error { return dynamo.EnsureTables(rt.Ctx, db, dynamo.NewTables(c.TablePrefix)) }); err != nil {
			return fmt.Errorf("dynamo: %w", err)
		}
		rt.Log.Info("dynamodb tables ready")

		if c.S3.Endpoint != "" {
			if err := retry(rt.Ctx, func() error { return blob.New(awsCfg, c.S3.Endpoint, c.S3.Bucket).EnsureBucket(rt.Ctx) }); err != nil {
				return fmt.Errorf("s3: %w", err)
			}
			rt.Log.Info("s3 bucket ready", "bucket", c.S3.Bucket)
		}

		kc, err := kafkax.NewClient(c.Brokers)
		if err != nil {
			return err
		}
		defer kc.Close()
		adm := kadm.NewClient(kc)
		specs := kafkax.AllTopics()
		if err := retry(rt.Ctx, func() error { return kafkax.EnsureTopics(rt.Ctx, adm, specs, c.Replication) }); err != nil {
			return fmt.Errorf("kafka: %w", err)
		}
		rt.Log.Info("kafka topics ready", "count", len(specs))
		if diff, err := kafkax.PartitionMismatches(rt.Ctx, adm, specs); err == nil {
			for name, d := range diff {
				rt.Log.Warn("existing topic has a different partition count; recreate it to apply", "topic", name, "existing", d[0], "wanted", d[1])
			}
		}

		if len(c.ScyllaHosts) > 0 {
			if err := retry(rt.Ctx, func() error { return applyCQL(c.ScyllaHosts, c.ScyllaCQL) }); err != nil {
				return fmt.Errorf("scylla: %w", err)
			}
			rt.Log.Info("scylla schema ready", "file", c.ScyllaCQL)
		}
		return nil
	})
}

// retry runs fn with linear backoff while dependencies are starting up.
func retry(ctx context.Context, fn func() error) error {
	var err error
	for i := 1; i <= 15; i++ {
		if err = fn(); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(i) * time.Second):
		}
	}
	return err
}

// applyCQL runs every statement of a CQL file against the cluster without a default keyspace.
func applyCQL(hosts []string, path string) error {
	raw, err := os.ReadFile(path) //nolint:gosec // operator-provided schema path
	if err != nil {
		return err
	}
	cluster := gocql.NewCluster(hosts...)
	cluster.Timeout = 30 * time.Second
	cluster.DisableInitialHostLookup = true
	sess, err := cluster.CreateSession()
	if err != nil {
		return err
	}
	defer sess.Close()
	for _, stmt := range strings.Split(string(raw), ";") {
		var lines []string
		for _, l := range strings.Split(stmt, "\n") {
			if t := strings.TrimSpace(l); t != "" && !strings.HasPrefix(t, "--") {
				lines = append(lines, l)
			}
		}
		if len(lines) == 0 {
			continue
		}
		if err := sess.Query(strings.Join(lines, "\n")).Exec(); err != nil {
			return fmt.Errorf("%s: %w", strings.TrimSpace(lines[0]), err)
		}
	}
	return nil
}
