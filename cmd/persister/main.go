package main

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/gocql/gocql"
	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/app"
	"notification-service/internal/config"
	"notification-service/internal/kafkax"
	"notification-service/internal/persister"
	"notification-service/internal/store/scylla"
)

type cfg struct {
	config.Base
	config.Kafka
	config.Scylla
	MaxBatch int           `env:"PERSIST_BATCH" envDefault:"500"`
	MaxWait  time.Duration `env:"PERSIST_WAIT" envDefault:"50ms"`
}

// main runs the write-behind persister that stores accepted notifications from Kafka in ScyllaDB.
func main() {
	c, err := config.Load[cfg]()
	if err != nil {
		panic(err)
	}
	c.ServiceName = "persister"
	if c.AdminAddr == "" {
		c.AdminAddr = ":9116"
	}

	var live atomic.Pointer[gocql.Session]
	ready := func(ctx context.Context) error {
		sess := live.Load()
		if sess == nil {
			return context.Canceled
		}
		return sess.Query("SELECT now() FROM system.local").WithContext(ctx).Exec()
	}

	app.Run(c.Base, ready, func(rt app.Runtime) error {
		sess, err := scylla.ConnectLive(c.Hosts, c.Keyspace, c.DisableDiscovery)
		if err != nil {
			return err
		}
		defer sess.Close()
		live.Store(sess)

		kc, err := kafkax.NewClient(c.Brokers,
			kgo.ConsumerGroup("persister"),
			kgo.ConsumeTopics(kafkax.TopicRequested),
			kgo.DisableAutoCommit(),
			kgo.BlockRebalanceOnPoll(),
			kgo.FetchMaxWait(50*time.Millisecond),
		)
		if err != nil {
			return err
		}
		defer kafkax.Close(kc, 10*time.Second)

		p := &persister.Persister{Client: kc, Writer: scylla.NewHot(sess), Log: rt.Log, MaxBatch: c.MaxBatch, MaxWait: c.MaxWait}
		return p.Run(rt.Ctx)
	})
}
