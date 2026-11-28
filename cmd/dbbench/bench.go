package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"notification-service/internal/domain"
	"notification-service/internal/store/postgres"
)

type target interface {
	create(ctx context.Context, x row) error
	get(ctx context.Context, x row) error
	status(ctx context.Context, x row, channel, status string, rank int) error
	inbox(ctx context.Context, user string) error
	unread(ctx context.Context, user string) error
}

type pgTarget struct{ s *postgres.Store }

func (t pgTarget) create(ctx context.Context, x row) error {
	n := &domain.Notification{ID: x.ID.String(), Producer: "bench", UserID: x.User, TemplateID: x.Template,
		Category: domain.Category(x.Category), Priority: domain.Priority(x.Priority), Data: x.Data, Status: domain.StatusAccepted}
	for _, c := range x.Channels {
		n.Channels = append(n.Channels, domain.Channel(c))
	}
	_, _, err := t.s.Create(ctx, n, "")
	return err
}

func (t pgTarget) get(ctx context.Context, x row) error {
	_, err := t.s.Get(ctx, x.ID.String())
	return err
}

func (t pgTarget) status(ctx context.Context, x row, channel, status string, rank int) error {
	return t.s.ApplyStatus(ctx, x.ID, channel, status, rank, "")
}

func (t pgTarget) inbox(ctx context.Context, user string) error {
	_, err := t.s.Inbox(ctx, user, 20)
	return err
}

func (t pgTarget) unread(ctx context.Context, user string) error {
	_, err := t.s.Unread(ctx, user)
	return err
}

// statusSteps are the events that advance an in-flight notification; most apply, late ones are rejected by rank.
var statusSteps = []domain.Status{domain.StatusSent, domain.StatusDelivered}

// mixWeights is the per-notification traffic shape: 1 create, ~8 status events, 2 inbox reads, 1 get.
var mixWeights = []struct {
	op string
	w  int
}{{"create", 1}, {"status", 8}, {"inbox", 2}, {"get", 1}}

func pickMixed(r *rand.Rand) string {
	n := r.IntN(12)
	for _, m := range mixWeights {
		if n < m.w {
			return m.op
		}
		n -= m.w
	}
	return "status"
}

type sample struct {
	op  string
	lat time.Duration
	err bool
}

// do runs one operation against the dataset; creates use fresh rows timestamped now.
func do(ctx context.Context, t target, d dataset, r *rand.Rand, op string) error {
	switch op {
	case "create":
		x := d.row(r.IntN(d.N))
		x.ID = uuidV7At(time.Now(), r)
		return t.create(ctx, x)
	case "get":
		return t.get(ctx, d.row(d.hotIndex(r)))
	case "status":
		x := d.row(d.hotIndex(r))
		st := statusSteps[r.IntN(len(statusSteps))]
		return t.status(ctx, x, x.Channels[r.IntN(len(x.Channels))], string(st), st.Rank())
	case "inbox":
		return t.inbox(ctx, d.zipfUser(r))
	case "unread":
		return t.unread(ctx, d.zipfUser(r))
	}
	return fmt.Errorf("unknown op %q", op)
}

// runLoad drives closed-loop (rate 0) or open-loop load and returns per-operation samples.
func runLoad(ctx context.Context, t target, d dataset, op string, conc, rate int, dur time.Duration, observe func(string, time.Duration, error)) []sample {
	var mu sync.Mutex
	var all []sample
	var wg sync.WaitGroup
	deadline := time.Now().Add(dur)
	var jobs chan time.Time
	if rate > 0 {
		jobs = make(chan time.Time, rate*int(dur/time.Second+1))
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
	for w := range conc {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(w))) //nolint:gosec // load generation
			local := make([]sample, 0, 4096)
			one := func(from time.Time) {
				o := op
				if o == "mixed" {
					o = pickMixed(r)
				}
				err := do(ctx, t, d, r, o)
				took := time.Since(from)
				local = append(local, sample{op: o, lat: took, err: err != nil})
				if observe != nil {
					observe(o, took, err)
				}
			}
			if jobs != nil {
				for at := range jobs {
					one(at)
				}
			} else {
				for time.Now().Before(deadline) {
					one(time.Now())
				}
			}
			mu.Lock()
			all = append(all, local...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return all
}

func pctMs(sorted []time.Duration, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return float64(sorted[min(len(sorted)-1, int(float64(len(sorted))*p))].Microseconds()) / 1000
}

// cpuSampler averages docker CPU% of the named containers while a run is in progress.
type cpuSampler struct {
	mu   sync.Mutex
	sum  map[string]float64
	n    map[string]int
	stop chan struct{}
	done chan struct{}
}

func startCPU(containers []string) *cpuSampler {
	c := &cpuSampler{sum: map[string]float64{}, n: map[string]int{}, stop: make(chan struct{}), done: make(chan struct{})}
	if len(containers) == 0 {
		close(c.done)
		return c
	}
	go func() {
		defer close(c.done)
		for {
			select {
			case <-c.stop:
				return
			default:
			}
			args := append([]string{"stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}}"}, containers...)
			out, err := exec.Command("docker", args...).Output() //nolint:gosec // fixed binary, container names from flag
			if err != nil {
				continue
			}
			c.mu.Lock()
			for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
				f := strings.Fields(line)
				if len(f) == 2 {
					v, _ := strconv.ParseFloat(strings.TrimSuffix(f[1], "%"), 64)
					c.sum[f[0]] += v
					c.n[f[0]]++
				}
			}
			c.mu.Unlock()
		}
	}()
	return c
}

func (c *cpuSampler) result() map[string]float64 {
	select {
	case <-c.done:
	default:
		close(c.stop)
		<-c.done
	}
	out := map[string]float64{}
	for k, v := range c.sum {
		out[k] = v / float64(c.n[k])
	}
	return out
}

type pgCounters struct {
	lsn         string
	upd, hotUpd int64
}

func readCounters(ctx context.Context, p *pgxpool.Pool) pgCounters {
	var c pgCounters
	_ = p.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text, coalesce(sum(n_tup_upd),0)::bigint, coalesce(sum(n_tup_hot_upd),0)::bigint FROM pg_stat_user_tables`).Scan(&c.lsn, &c.upd, &c.hotUpd)
	return c
}

// lagSampler records replica replay lag while writes flow.
func lagSampler(ctx context.Context, p *pgxpool.Pool, stop <-chan struct{}) <-chan []float64 {
	out := make(chan []float64, 1)
	go func() {
		var v []float64
		for {
			select {
			case <-stop:
				out <- v
				return
			case <-time.After(200 * time.Millisecond):
			}
			var lag float64
			if err := p.QueryRow(ctx, `SELECT coalesce(extract(epoch FROM now() - pg_last_xact_replay_timestamp()), 0)::float8`).Scan(&lag); err == nil {
				v = append(v, lag*1000)
			}
		}
	}()
	return out
}

// runBench runs one scenario and appends one JSON line per operation.
func runBench(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	store := fs.String("store", "postgres", "postgres or scylla")
	dsn := fs.String("dsn", "postgres://postgres:postgres@localhost:5433/nb_step", "primary DSN (or PgBouncer)")
	metaDSN := fs.String("meta-dsn", "", "direct primary DSN for WAL/HOT counters (defaults to -dsn)")
	replica := fs.String("replica-dsn", "", "send reads to this replica")
	hosts := fs.String("hosts", "127.0.0.1:9042", "scylla hosts")
	lwt := fs.Bool("lwt", true, "scylla: use LWT for rank-conditional status (false = timestamp ordering)")
	scanUnread := fs.Bool("scan-unread", false, "scylla: count the inbox partition instead of reading the counter")
	level := fs.Int("level", 0, "postgres schema level")
	naiveGet := fs.Bool("naive-get", false, "step 3: use the run-time-pruned Get (before the fix)")
	op := fs.String("op", "get", "create, get, status, inbox, unread or mixed")
	conc := fs.Int("c", 32, "workers")
	conns := fs.Int("conns", 0, "pool size (default = workers)")
	rate := fs.Int("rate", 0, "open-loop ops/s; 0 = closed loop")
	dur := fs.Duration("d", 10*time.Second, "measured duration")
	warm := fs.Duration("warmup", 2*time.Second, "warm-up")
	label := fs.String("label", "", "scenario label")
	rep := fs.Int("rep", 1, "repetition")
	out := fs.String("out", "", "append JSON results")
	containers := fs.String("containers", "", "comma-separated containers to sample CPU")
	metricsAddr := fs.String("metrics", "", "serve Prometheus metrics on this address while running")
	linger := fs.Duration("linger", 7*time.Second, "keep serving metrics after the run so the last scrape lands")
	grafana := fs.String("annotate", "", "Grafana URL to post a start annotation to")
	_ = fs.Parse(args)
	observe := startMetrics(*metricsAddr, *store, strconv.Itoa(*level), *label)
	if observe != nil {
		defer time.Sleep(*linger)
	}
	annotate(*grafana, fmt.Sprintf("%s %s", *store, *label))
	ctx := context.Background()
	if *conns == 0 {
		*conns = *conc
	}

	var (
		t        target
		d        dataset
		meta     *pgxpool.Pool
		lagPool  *pgxpool.Pool
		closeAll []func()
	)
	switch *store {
	case "postgres":
		primary, err := postgres.Connect(ctx, *dsn, int32(*conns)) //nolint:gosec // small flag value
		if err != nil {
			return err
		}
		closeAll = append(closeAll, primary.Close)
		reader := primary
		if *replica != "" {
			if reader, err = postgres.Connect(ctx, *replica, int32(*conns)); err != nil { //nolint:gosec // small flag value
				return err
			}
			closeAll = append(closeAll, reader.Close)
			lagPool = reader
		}
		md := *metaDSN
		if md == "" {
			md = *dsn
		}
		if meta, err = postgres.Connect(ctx, md, 2); err != nil {
			return err
		}
		closeAll = append(closeAll, meta.Close)
		if d, err = loadMeta(ctx, meta); err != nil {
			return fmt.Errorf("bench_meta: %w", err)
		}
		st := postgres.New(primary, reader, *level)
		if *naiveGet {
			st.Q.Get = postgres.NaivePartitionedGet
		}
		t = pgTarget{s: st}
	case "scylla":
		st, sd, err := openScylla(*hosts, *conns, *lwt)
		if err != nil {
			return err
		}
		closeAll = append(closeAll, st.close)
		st.scanUnread = *scanUnread
		t, d = st, sd
	default:
		return fmt.Errorf("unknown store %q", *store)
	}
	defer func() {
		for _, f := range closeAll {
			f()
		}
	}()

	if *warm > 0 {
		runLoad(ctx, t, d, *op, *conc, *rate, *warm, observe)
	}
	var before pgCounters
	if meta != nil {
		before = readCounters(ctx, meta)
	}
	var cs []string
	if *containers != "" {
		cs = strings.Split(*containers, ",")
	}
	cpu := startCPU(cs)
	var lagStop chan struct{}
	var lagOut <-chan []float64
	if lagPool != nil {
		lagStop = make(chan struct{})
		lagOut = lagSampler(ctx, lagPool, lagStop)
	}
	start := time.Now()
	run0 := start.UnixMilli()
	samples := runLoad(ctx, t, d, *op, *conc, *rate, *dur, observe)
	elapsed := time.Since(start).Seconds()
	cpuAvg := cpu.result()
	var lags []float64
	if lagStop != nil {
		close(lagStop)
		lags = <-lagOut
	}

	run := map[string]any{"cpu_pct": cpuAvg, "start_ms": run0, "end_ms": time.Now().UnixMilli()}
	if meta != nil {
		time.Sleep(1500 * time.Millisecond)
		after := readCounters(ctx, meta)
		var wal int64
		_ = meta.QueryRow(ctx, "SELECT pg_wal_lsn_diff($1::pg_lsn, $2::pg_lsn)::bigint", after.lsn, before.lsn).Scan(&wal)
		run["wal_bytes"] = wal
		run["wal_bytes_per_op"] = float64(wal) / float64(max(1, len(samples)))
		if du := after.upd - before.upd; du > 0 {
			run["hot_update_ratio"] = float64(after.hotUpd-before.hotUpd) / float64(du)
		}
	}
	if len(lags) > 0 {
		slices.Sort(lags)
		run["replica_lag_ms_p50"] = lags[len(lags)/2]
		run["replica_lag_ms_max"] = lags[len(lags)-1]
	}

	byOp := map[string][]sample{}
	for _, s := range samples {
		byOp[s.op] = append(byOp[s.op], s)
	}
	ops := make([]string, 0, len(byOp))
	for k := range byOp {
		ops = append(ops, k)
	}
	slices.Sort(ops)
	for _, o := range ops {
		ss := byOp[o]
		lat := make([]time.Duration, len(ss))
		var errs int
		for i, s := range ss {
			lat[i] = s.lat
			if s.err {
				errs++
			}
		}
		slices.Sort(lat)
		res := map[string]any{
			"label": *label, "store": *store, "level": *level, "scenario": *op, "op": o, "c": *conc, "conns": *conns, "rate": *rate,
			"rep": *rep, "requests": len(ss), "errors": errs, "rps": float64(len(ss)-errs) / elapsed,
			"p50_ms": pctMs(lat, .50), "p95_ms": pctMs(lat, .95), "p99_ms": pctMs(lat, .99), "p999_ms": pctMs(lat, .999), "max_ms": pctMs(lat, 1),
			"run": run,
		}
		fmt.Printf("%-8s L%d %-7s %-6s c=%-4d rps=%9.0f p50=%8.3f p95=%8.3f p99=%8.3f ms err=%d %v\n",
			*store, *level, *op, o, *conc, res["rps"], res["p50_ms"], res["p95_ms"], res["p99_ms"], errs, run)
		if err := appendJSON(*out, res); err != nil {
			return err
		}
	}
	return nil
}
