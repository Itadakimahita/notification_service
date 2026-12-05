package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"notification-service/internal/auth"
	"notification-service/internal/domain"
	"notification-service/internal/ingest"
	"notification-service/internal/store/dynamo"
	"notification-service/internal/store/postgres"
	"notification-service/internal/store/scylla"
	"notification-service/internal/transport/grpcapi"
	"notification-service/internal/transport/rest"
)

const shards = 64

type shard struct {
	mu   sync.RWMutex
	byID map[string]*domain.Notification
	idem map[string]string
}

// memStore is a sharded in-memory ingest.Store with an optional fixed delay to stand in for DynamoDB.
// It retains only the first `retain` notifications, plus any created with an idempotency key (the Get seeds),
// so heap size and GC cost stay flat during long runs.
type memStore struct {
	shards [shards]shard
	delay  time.Duration
	retain int64
	count  atomic.Int64
}

func newMemStore(delay time.Duration, retain int64) *memStore {
	m := &memStore{delay: delay, retain: retain}
	for i := range m.shards {
		m.shards[i] = shard{byID: map[string]*domain.Notification{}, idem: map[string]string{}}
	}
	return m
}

func (m *memStore) shard(key string) *shard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &m.shards[h.Sum32()%shards]
}

func (m *memStore) Create(_ context.Context, n *domain.Notification, key string) (string, bool, error) {
	if m.delay > 0 {
		time.Sleep(m.delay)
	}
	if key != "" {
		s := m.shard(n.Producer + "#" + key)
		s.mu.Lock()
		if id, ok := s.idem[n.Producer+"#"+key]; ok {
			s.mu.Unlock()
			return id, false, nil
		}
		s.idem[n.Producer+"#"+key] = n.ID
		s.mu.Unlock()
	}
	if c := m.count.Add(1); key != "" || c <= m.retain {
		s := m.shard(n.ID)
		s.mu.Lock()
		s.byID[n.ID] = n
		s.mu.Unlock()
	}
	return n.ID, true, nil
}

func (m *memStore) Get(_ context.Context, id string) (*domain.Notification, error) {
	if m.delay > 0 {
		time.Sleep(m.delay)
	}
	s := m.shard(id)
	s.mu.RLock()
	defer s.mu.RUnlock()
	if n, ok := s.byID[id]; ok {
		return n, nil
	}
	return nil, dynamo.ErrNotFound
}

type serverStats struct {
	Stored     int64  `json:"stored"`
	CPUNanos   int64  `json:"cpu_ns"`
	Mallocs    uint64 `json:"mallocs"`
	AllocBytes uint64 `json:"alloc_bytes"`
	NumGC      uint32 `json:"num_gc"`
}

func cpuNanos() int64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return ru.Utime.Nano() + ru.Stime.Nano()
}

type benchStore interface {
	Create(ctx context.Context, n *domain.Notification, idemKey string) (string, bool, error)
	Get(ctx context.Context, id string) (*domain.Notification, error)
}

type countingStore interface {
	benchStore
	stored() int64
}

// storePublisher lets the synchronous SIS #3 stores sit behind the Kafka-first ingest API.
type storePublisher struct{ benchStore }

// Publish stores the notification synchronously, keyed by its deterministic id.
func (p storePublisher) Publish(ctx context.Context, n *domain.Notification) error {
	_, _, err := p.Create(ctx, n, n.ID)
	return err
}

func (m *memStore) stored() int64 { return m.count.Load() }

// counted wraps a database store so the client can verify stored == acknowledged.
type counted struct {
	benchStore
	n atomic.Int64
}

func (c *counted) Create(ctx context.Context, n *domain.Notification, key string) (string, bool, error) {
	id, created, err := c.benchStore.Create(ctx, n, key)
	if err == nil && created {
		c.n.Add(1)
	}
	return id, created, err
}

func (c *counted) stored() int64 { return c.n.Load() }

// openStore picks the backing store for the bench server.
func openStore(kind string, delay time.Duration, retain int64, pgDSN string, pgLevel, pgConns int, scyllaHosts string) (countingStore, error) {
	switch kind {
	case "mem":
		return newMemStore(delay, retain), nil
	case "postgres":
		pool, err := postgres.Connect(context.Background(), pgDSN, int32(pgConns)) //nolint:gosec // small flag value
		if err != nil {
			return nil, err
		}
		return &counted{benchStore: postgres.New(pool, nil, pgLevel)}, nil
	case "scylla":
		s, err := scylla.Connect(strings.Split(scyllaHosts, ","), 2)
		if err != nil {
			return nil, err
		}
		return &counted{benchStore: &scylla.Store{S: s, LWT: true}}, nil
	}
	return nil, fmt.Errorf("unknown store %q", kind)
}

// runServer serves the real REST router and gRPC server over the chosen store, plus stats and metrics.
func runServer(args []string) error {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	restAddr := fs.String("rest", "127.0.0.1:18081", "REST listen address")
	grpcAddr := fs.String("grpc", "127.0.0.1:19090", "gRPC listen address")
	adminAddr := fs.String("admin", ":9111", "stats and /metrics address")
	delay := fs.Duration("store-delay", 0, "artificial store latency per call")
	retain := fs.Int64("retain", 20000, "notifications kept in memory; later ones are only counted")
	storeKind := fs.String("store", "mem", "mem, postgres or scylla")
	pgDSN := fs.String("pg-dsn", "postgres://postgres:postgres@localhost:5433/nb_step", "postgres DSN")
	pgLevel := fs.Int("pg-level", postgres.SchemaPartitioned, "postgres schema level")
	pgConns := fs.Int("pg-conns", 32, "postgres pool size")
	scyllaHosts := fs.String("scylla-hosts", "127.0.0.1:9042", "scylla hosts")
	_ = fs.Parse(args)

	store, err := openStore(*storeKind, *delay, *retain, *pgDSN, *pgLevel, *pgConns, *scyllaHosts)
	if err != nil {
		return err
	}
	svc := ingest.New(storePublisher{store}, store, nil)
	authn := auth.New(map[string]string{benchKey: "bench"}, 1e9, 1e9)

	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		return err
	}
	go func() { _ = grpcapi.New(svc, authn).Serve(lis) }()

	admin := http.NewServeMux()
	admin.Handle("/metrics", promhttp.Handler())
	admin.HandleFunc("/debug/pprof/", pprof.Index)
	admin.HandleFunc("/debug/pprof/profile", pprof.Profile)
	admin.HandleFunc("/stats", func(w http.ResponseWriter, _ *http.Request) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		_ = json.NewEncoder(w).Encode(serverStats{Stored: store.stored(), CPUNanos: cpuNanos(), Mallocs: ms.Mallocs, AllocBytes: ms.TotalAlloc, NumGC: ms.NumGC})
	})
	go func() {
		_ = (&http.Server{Addr: *adminAddr, Handler: admin, ReadHeaderTimeout: 5 * time.Second}).ListenAndServe()
	}()

	return (&http.Server{Addr: *restAddr, Handler: rest.NewServer(rest.Deps{Ingest: svc, Auth: authn}).Router(), ReadHeaderTimeout: 5 * time.Second}).ListenAndServe()
}
