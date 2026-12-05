package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc"

	"notification-service/internal/app"
	"notification-service/internal/auth"
	"notification-service/internal/blob"
	"notification-service/internal/cache"
	"notification-service/internal/config"
	"notification-service/internal/ingest"
	"notification-service/internal/kafkax"
	"notification-service/internal/overload"
	"notification-service/internal/store/dynamo"
	"notification-service/internal/store/scylla"
	"notification-service/internal/transport/grpcapi"
	"notification-service/internal/transport/rest"
	"notification-service/internal/users"
)

type cfg struct {
	config.Base
	config.Dynamo
	config.Kafka
	config.CacheRedis
	config.Scylla
	config.S3
	AcceptMode  string  `env:"ACCEPT_MODE" envDefault:"kafka"`
	ListenAddr  string  `env:"API_ADDR" envDefault:":8081"`
	GRPCAddr    string  `env:"GRPC_ADDR" envDefault:":50051"`
	APIKeys     string  `env:"API_KEYS" envDefault:"demo:demo-key"`
	ProducerRPS float64 `env:"PRODUCER_RPS" envDefault:"5000"`
	ProducerBst int     `env:"PRODUCER_BURST" envDefault:"10000"`
}

// main runs the public REST and gRPC APIs.
func main() {
	c, err := config.Load[cfg]()
	if err != nil {
		panic(err)
	}
	c.ServiceName = "api"
	if c.AdminAddr == "" {
		c.AdminAddr = ":9101"
	}

	keys := map[string]string{}
	for _, pair := range strings.Split(c.APIKeys, ",") {
		producer, key, ok := strings.Cut(strings.TrimSpace(pair), ":")
		if !ok || producer == "" || key == "" {
			panic("API_KEYS must be producer:key pairs")
		}
		keys[key] = producer
	}

	var ready func(ctx context.Context) error

	app.Run(c.Base, ready, func(rt app.Runtime) error {
		awsCfg, err := dynamo.LoadAWS(rt.Ctx, c.Dynamo)
		if err != nil {
			return err
		}
		db := dynamo.NewClient(awsCfg, c.Dynamo)
		tables := dynamo.NewTables(c.TablePrefix)
		kc, err := kafkax.NewClient(c.Brokers, kafkax.ProducerOpts()...)
		if err != nil {
			return fmt.Errorf("kafka: %w", err)
		}
		defer kafkax.Close(kc, 10*time.Second)
		ready = func(ctx context.Context) error { return kc.Ping(ctx) }
		sess, err := scylla.ConnectLive(c.Hosts, c.Keyspace, c.DisableDiscovery)
		if err != nil {
			return fmt.Errorf("scylla: %w", err)
		}
		defer sess.Close()
		hot := scylla.NewHot(sess)
		crdb := cache.NewClient(c.CacheAddr)
		defer func() { _ = crdb.Close() }()
		userSvc := users.NewService(dynamo.NewUsers(db, tables), crdb, 5*time.Minute)
		go userSvc.Subscribe(rt.Ctx)

		var pub ingest.Publisher = ingest.NewKafkaPublisher(kc)
		if c.AcceptMode == "sync-scylla" {
			pub = &ingest.SyncPublisher{Writer: hot, Next: pub}
		}
		authn := auth.New(keys, c.ProducerRPS, c.ProducerBst)
		svc := ingest.New(pub, hot, cache.NewRecent(crdb, 10*time.Minute))
		rt.Log.Info("accept mode", "mode", c.AcceptMode)
		restSrv := rest.NewServer(rest.Deps{
			Ingest:    svc,
			Users:     userSvc,
			Templates: dynamo.NewTemplates(db, tables),
			Inbox:     hot,
			Campaigns: dynamo.NewCampaigns(db, tables),
			Blob:      blob.New(awsCfg, c.S3.Endpoint, c.S3.Bucket),
			Auth:      authn,
		})
		srv := &http.Server{Addr: c.ListenAddr, Handler: restSrv.Router(), ReadHeaderTimeout: 5 * time.Second}
		grpcSrv := grpcapi.New(svc, authn, grpc.ChainUnaryInterceptor(overload.UnaryInterceptor(overload.New())), grpcapi.KeepaliveFromEnv())
		lis, err := net.Listen("tcp", c.GRPCAddr)
		if err != nil {
			return fmt.Errorf("grpc listen: %w", err)
		}
		go func() {
			<-rt.Ctx.Done()
			shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutdown)
			grpcSrv.GracefulStop()
		}()
		errs := make(chan error, 2)
		go func() { errs <- grpcSrv.Serve(lis) }()
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs <- err
				return
			}
			errs <- nil
		}()
		rt.Log.Info("listening", "rest", c.ListenAddr, "grpc", c.GRPCAddr)
		for range 2 {
			if err := <-errs; err != nil {
				_ = srv.Close()
				grpcSrv.Stop()
				return fmt.Errorf("serve: %w", err)
			}
		}
		return nil
	})
}
