package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	pb "notification-service/gen/go/notification/api/v1"
	"notification-service/internal/domain"
)

const benchKey = "bench-key"

var (
	wireBytes atomic.Int64

	clientLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "protobench_client_request_duration_seconds",
		Help:    "Client-observed latency per call, including encode, network and decode.",
		Buckets: prometheus.ExponentialBucketsRange(0.00005, 0.5, 24),
	}, []string{"proto", "op"})
	clientRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "protobench_client_requests_total",
		Help: "Client calls by result.",
	}, []string{"proto", "op", "result"})
)

type countingConn struct{ net.Conn }

func (c countingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	wireBytes.Add(int64(n))
	return n, err
}

func (c countingConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	wireBytes.Add(int64(n))
	return n, err
}

func dialCounting(ctx context.Context, addr string) (net.Conn, error) {
	c, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return countingConn{c}, nil
}

type caller interface {
	create(ctx context.Context) error
	batch(ctx context.Context, n int) error
	get(ctx context.Context, id string) error
	seed(ctx context.Context, n int) ([]string, error)
}

type restItem struct {
	UserID     string            `json:"user_id"`
	TemplateID string            `json:"template_id"`
	Category   string            `json:"category"`
	Channels   []string          `json:"channels"`
	Data       map[string]string `json:"data"`
}

func randN(n int) int { return rand.IntN(n) }

func sampleData() (string, map[string]string) {
	u := fmt.Sprintf("user-%06d", randN(1_000_000))
	return u, map[string]string{
		"name": "Dias", "code": fmt.Sprintf("%06d", randN(1_000_000)), "order_id": "ord-7f3a9c21",
		"amount": "12 990 KZT", "link": "https://example.com/orders/ord-7f3a9c21",
	}
}

func restSample() restItem {
	u, d := sampleData()
	return restItem{UserID: u, TemplateID: "order_shipped", Category: "transactional", Channels: []string{"push", "email", "inapp"}, Data: d}
}

func protoSample() *pb.CreateNotificationRequest {
	u, d := sampleData()
	return &pb.CreateNotificationRequest{UserId: u, TemplateId: "order_shipped", Category: "transactional", Channels: []string{"push", "email", "inapp"}, Data: d}
}

// seedKey gives Get seeds a unique idempotency key so the bench store always retains them.
func seedKey(i int) string { return fmt.Sprintf("seed-%d-%d", time.Now().UnixNano(), i) }

type restCaller struct {
	base string
	http *http.Client
}

func newREST(addr string, conc int) *restCaller {
	tr := &http.Transport{DialContext: func(ctx context.Context, _, a string) (net.Conn, error) { return dialCounting(ctx, a) },
		MaxIdleConns: conc, MaxIdleConnsPerHost: conc, MaxConnsPerHost: conc, DisableCompression: true}
	return &restCaller{base: "http://" + addr, http: &http.Client{Transport: tr, Timeout: 10 * time.Second}}
}

func (c *restCaller) do(ctx context.Context, method, path string, body any, want int, out any, idem ...string) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "ApiKey "+benchKey)
	req.Header.Set("Content-Type", "application/json")
	if len(idem) > 0 {
		req.Header.Set("Idempotency-Key", idem[0])
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != want {
		_, _ = io.Copy(io.Discard, resp.Body)
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

type restCreated struct {
	NotificationID string `json:"notification_id"`
	Duplicate      bool   `json:"duplicate"`
}

func (c *restCaller) create(ctx context.Context) error {
	var out restCreated
	return c.do(ctx, http.MethodPost, "/v1/notifications", restSample(), http.StatusAccepted, &out)
}

func (c *restCaller) batch(ctx context.Context, n int) error {
	items := make([]restItem, n)
	for i := range items {
		items[i] = restSample()
	}
	var out struct {
		Results []struct {
			NotificationID string `json:"notification_id"`
			Error          string `json:"error"`
		} `json:"results"`
	}
	if err := c.do(ctx, http.MethodPost, "/v1/notifications/batch", map[string]any{"items": items}, http.StatusMultiStatus, &out); err != nil {
		return err
	}
	for _, r := range out.Results {
		if r.Error != "" {
			return errors.New(r.Error)
		}
	}
	return nil
}

func (c *restCaller) get(ctx context.Context, id string) error {
	var out domain.Notification
	return c.do(ctx, http.MethodGet, "/v1/notifications/"+id, nil, http.StatusOK, &out)
}

func (c *restCaller) seed(ctx context.Context, n int) ([]string, error) {
	ids := make([]string, 0, n)
	for i := range n {
		var out restCreated
		if err := c.do(ctx, http.MethodPost, "/v1/notifications", restSample(), http.StatusAccepted, &out, seedKey(i)); err != nil {
			return nil, err
		}
		ids = append(ids, out.NotificationID)
	}
	return ids, nil
}

type grpcCaller struct {
	clients []pb.NotificationServiceClient
	next    atomic.Uint64
	md      metadata.MD
}

func newGRPC(addr string, conns int) (*grpcCaller, error) {
	g := &grpcCaller{md: metadata.Pairs("authorization", "ApiKey "+benchKey)}
	for range conns {
		cc, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(dialCounting))
		if err != nil {
			return nil, err
		}
		g.clients = append(g.clients, pb.NewNotificationServiceClient(cc))
	}
	return g, nil
}

func (g *grpcCaller) client() pb.NotificationServiceClient {
	return g.clients[g.next.Add(1)%uint64(len(g.clients))]
}

func (g *grpcCaller) ctx(ctx context.Context) context.Context {
	return metadata.NewOutgoingContext(ctx, g.md)
}

func (g *grpcCaller) create(ctx context.Context) error {
	_, err := g.client().CreateNotification(g.ctx(ctx), protoSample())
	return err
}

func (g *grpcCaller) batch(ctx context.Context, n int) error {
	req := &pb.BatchCreateNotificationsRequest{Items: make([]*pb.CreateNotificationRequest, n)}
	for i := range req.Items {
		req.Items[i] = protoSample()
	}
	resp, err := g.client().BatchCreateNotifications(g.ctx(ctx), req)
	if err != nil {
		return err
	}
	for _, r := range resp.GetResults() {
		if r.GetError() != "" {
			return errors.New(r.GetError())
		}
	}
	return nil
}

func (g *grpcCaller) get(ctx context.Context, id string) error {
	_, err := g.client().GetNotification(g.ctx(ctx), &pb.GetNotificationRequest{NotificationId: id})
	return err
}

func (g *grpcCaller) seed(ctx context.Context, n int) ([]string, error) {
	ids := make([]string, 0, n)
	for i := range n {
		req := protoSample()
		req.IdempotencyKey = seedKey(i)
		resp, err := g.client().CreateNotification(g.ctx(ctx), req)
		if err != nil {
			return nil, err
		}
		ids = append(ids, resp.GetNotificationId())
	}
	return ids, nil
}

type result struct {
	Label        string  `json:"label"`
	Proto        string  `json:"proto"`
	Op           string  `json:"op"`
	Mode         string  `json:"mode"`
	Conc         int     `json:"conc"`
	Rate         int     `json:"rate"`
	Batch        int     `json:"batch"`
	Rep          int     `json:"rep"`
	Requests     int64   `json:"requests"`
	Errors       int64   `json:"errors"`
	Seconds      float64 `json:"seconds"`
	RPS          float64 `json:"rps"`
	ItemsPerSec  float64 `json:"items_per_sec"`
	P50          float64 `json:"p50_ms"`
	P95          float64 `json:"p95_ms"`
	P99          float64 `json:"p99_ms"`
	P999         float64 `json:"p999_ms"`
	Max          float64 `json:"max_ms"`
	WirePerReq   float64 `json:"wire_bytes_per_req"`
	SrvCPUPerReq float64 `json:"server_cpu_us_per_req"`
	CliCPUPerReq float64 `json:"client_cpu_us_per_req"`
	SrvAllocs    float64 `json:"server_allocs_per_req"`
	SrvBytes     float64 `json:"server_alloc_bytes_per_req"`
	Verified     bool    `json:"verified"`
}

func fetchStats(ctx context.Context, admin string) (serverStats, error) {
	var s serverStats
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+admin+"/stats", nil)
	if err != nil {
		return s, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return s, err
	}
	defer func() { _ = resp.Body.Close() }()
	return s, json.NewDecoder(resp.Body).Decode(&s)
}

type worker struct {
	lat  []time.Duration
	ok   int64
	errs int64
}

// runLoad drives closed-loop (rate 0) or open-loop load; open-loop latency is measured from the intended send time.
func runLoad(ctx context.Context, conc, rate int, d time.Duration, call func(context.Context) error, observe func(time.Duration, error)) []*worker {
	workers := make([]*worker, conc)
	var wg sync.WaitGroup
	deadline := time.Now().Add(d)
	var jobs chan time.Time
	if rate > 0 {
		jobs = make(chan time.Time, rate*int(d/time.Second+1))
		go func() {
			defer close(jobs)
			start, iv := time.Now(), time.Second/time.Duration(rate)
			for i := 0; ; i++ {
				at := start.Add(time.Duration(i) * iv)
				if at.After(deadline) {
					return
				}
				time.Sleep(time.Until(at))
				jobs <- at
			}
		}()
	}
	for i := range workers {
		w := &worker{lat: make([]time.Duration, 0, 1<<14)}
		workers[i] = w
		wg.Add(1)
		go func() {
			defer wg.Done()
			record := func(from time.Time) {
				err := call(ctx)
				took := time.Since(from)
				w.lat = append(w.lat, took)
				if observe != nil {
					observe(took, err)
				}
				if err != nil {
					w.errs++
				} else {
					w.ok++
				}
			}
			if jobs != nil {
				for at := range jobs {
					record(at)
				}
				return
			}
			for time.Now().Before(deadline) {
				record(time.Now())
			}
		}()
	}
	wg.Wait()
	return workers
}

func pct(sorted []time.Duration, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return float64(sorted[min(len(sorted)-1, int(float64(len(sorted))*p))].Microseconds()) / 1000
}

// runClient runs one benchmark scenario and appends a JSON result line to -out.
func runClient(args []string) error {
	fs := flag.NewFlagSet("client", flag.ExitOnError)
	proto := fs.String("proto", "rest", "rest or grpc")
	op := fs.String("op", "create", "create, batch or get")
	conc := fs.Int("c", 64, "concurrent workers (REST connections)")
	rate := fs.Int("rate", 0, "open-loop requests per second; 0 means closed loop")
	dur := fs.Duration("d", 15*time.Second, "measured duration")
	warm := fs.Duration("warmup", 3*time.Second, "discarded warm-up duration")
	batchN := fs.Int("batch", 100, "items per batch request")
	conns := fs.Int("conns", 1, "gRPC connections")
	restAddr := fs.String("rest", "127.0.0.1:18081", "REST address")
	grpcAddr := fs.String("grpc", "127.0.0.1:19090", "gRPC address")
	admin := fs.String("admin", "127.0.0.1:9111", "server stats address")
	label := fs.String("label", "", "scenario label")
	rep := fs.Int("rep", 1, "repetition number")
	out := fs.String("out", "", "append JSON result to this file")
	metricsAddr := fs.String("metrics", "", "serve client Prometheus metrics on this address")
	linger := fs.Duration("linger", 7*time.Second, "keep serving metrics after the run so the last scrape lands")
	_ = fs.Parse(args)

	var observe func(time.Duration, error)
	if *metricsAddr != "" {
		promauto.NewCounterFunc(prometheus.CounterOpts{
			Name: "protobench_client_wire_bytes_total", Help: "Bytes read and written on client sockets.",
			ConstLabels: prometheus.Labels{"proto": *proto, "op": *op},
		}, func() float64 { return float64(wireBytes.Load()) })
		lat := clientLatency.WithLabelValues(*proto, *op)
		ok, failed := clientRequests.WithLabelValues(*proto, *op, "ok"), clientRequests.WithLabelValues(*proto, *op, "error")
		observe = func(d time.Duration, err error) {
			lat.Observe(d.Seconds())
			if err != nil {
				failed.Inc()
			} else {
				ok.Inc()
			}
		}
		srv := &http.Server{Addr: *metricsAddr, Handler: promhttp.Handler(), ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = srv.ListenAndServe() }()
		defer time.Sleep(*linger)
	}

	ctx := context.Background()
	var c caller
	switch *proto {
	case "rest":
		c = newREST(*restAddr, *conc)
	case "grpc":
		g, err := newGRPC(*grpcAddr, *conns)
		if err != nil {
			return err
		}
		c = g
	default:
		return fmt.Errorf("unknown proto %q", *proto)
	}

	var call func(context.Context) error
	items := int64(1)
	switch *op {
	case "create":
		call = c.create
	case "batch":
		items = int64(*batchN)
		call = func(ctx context.Context) error { return c.batch(ctx, *batchN) }
	case "get":
		ids, err := c.seed(ctx, 1000)
		if err != nil {
			return fmt.Errorf("seed: %w", err)
		}
		call = func(ctx context.Context) error { return c.get(ctx, ids[randN(len(ids))]) }
	default:
		return fmt.Errorf("unknown op %q", *op)
	}

	if *warm > 0 {
		runLoad(ctx, *conc, *rate, *warm, call, observe)
	}
	before, err := fetchStats(ctx, *admin)
	if err != nil {
		return fmt.Errorf("stats: %w", err)
	}
	cpu0, wire0, start := cpuNanos(), wireBytes.Load(), time.Now()
	workers := runLoad(ctx, *conc, *rate, *dur, call, observe)
	elapsed := time.Since(start).Seconds()
	cpu1, wire1 := cpuNanos(), wireBytes.Load()
	after, err := fetchStats(ctx, *admin)
	if err != nil {
		return fmt.Errorf("stats: %w", err)
	}

	var lat []time.Duration
	var ok, errs int64
	for _, w := range workers {
		lat = append(lat, w.lat...)
		ok += w.ok
		errs += w.errs
	}
	slices.Sort(lat)
	total := float64(ok + errs)
	r := result{
		Label: *label, Proto: *proto, Op: *op, Mode: map[bool]string{true: "open", false: "closed"}[*rate > 0],
		Conc: *conc, Rate: *rate, Batch: int(items), Rep: *rep, Requests: ok + errs, Errors: errs, Seconds: elapsed,
		RPS: float64(ok) / elapsed, ItemsPerSec: float64(ok*items) / elapsed,
		P50: pct(lat, .50), P95: pct(lat, .95), P99: pct(lat, .99), P999: pct(lat, .999), Max: pct(lat, 1),
		WirePerReq:   float64(wire1-wire0) / total,
		SrvCPUPerReq: float64(after.CPUNanos-before.CPUNanos) / 1e3 / total,
		CliCPUPerReq: float64(cpu1-cpu0) / 1e3 / total,
		SrvAllocs:    float64(after.Mallocs-before.Mallocs) / total,
		SrvBytes:     float64(after.AllocBytes-before.AllocBytes) / total,
	}
	stored := after.Stored - before.Stored
	r.Verified = errs == 0 && (*op == "get" && stored == 0 || *op != "get" && stored == ok*items)

	fmt.Printf("%-6s %-6s %-6s c=%-4d rate=%-6d rps=%9.0f items/s=%9.0f p50=%7.3f p95=%7.3f p99=%7.3f ms wire=%6.0fB srvCPU=%6.1fus cliCPU=%6.1fus allocs=%6.0f err=%d verified=%v\n",
		r.Proto, r.Op, r.Mode, r.Conc, r.Rate, r.RPS, r.ItemsPerSec, r.P50, r.P95, r.P99, r.WirePerReq, r.SrvCPUPerReq, r.CliCPUPerReq, r.SrvAllocs, r.Errors, r.Verified)
	if *out != "" {
		f, err := os.OpenFile(*out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		if err := json.NewEncoder(f).Encode(r); err != nil {
			_ = f.Close()
			return err
		}
		return f.Close()
	}
	return nil
}
