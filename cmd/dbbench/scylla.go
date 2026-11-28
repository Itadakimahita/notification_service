package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"html"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gocql/gocql"

	"notification-service/internal/domain"
	"notification-service/internal/store/scylla"
)

type scyllaTarget struct {
	st         *scylla.Store
	scanUnread bool
}

func (t scyllaTarget) close() { t.st.S.Close() }

func (t scyllaTarget) create(ctx context.Context, x row) error {
	n := &domain.Notification{ID: x.ID.String(), Producer: "bench", UserID: x.User, TemplateID: x.Template,
		Category: domain.Category(x.Category), Priority: domain.Priority(x.Priority), Data: x.Data, Status: domain.StatusAccepted,
		CreatedAt: time.Now().Unix()}
	for _, c := range x.Channels {
		n.Channels = append(n.Channels, domain.Channel(c))
	}
	_, _, err := t.st.Create(ctx, n, "")
	return err
}

func (t scyllaTarget) get(ctx context.Context, x row) error {
	_, err := t.st.Get(ctx, x.ID.String())
	return err
}

func (t scyllaTarget) status(ctx context.Context, x row, channel, status string, rank int) error {
	return t.st.ApplyStatus(ctx, gocql.UUID(x.ID), channel, status, rank, "")
}

func (t scyllaTarget) inbox(ctx context.Context, user string) error {
	_, err := t.st.Inbox(ctx, user, 20)
	return err
}

func (t scyllaTarget) unread(ctx context.Context, user string) error {
	if t.scanUnread {
		_, err := t.st.UnreadScan(ctx, user)
		return err
	}
	_, err := t.st.Unread(ctx, user)
	return err
}

func openScylla(hosts string, conns int, lwt bool) (scyllaTarget, dataset, error) {
	s, err := scylla.Connect(strings.Split(hosts, ","), max(1, conns/16))
	if err != nil {
		return scyllaTarget{}, dataset{}, err
	}
	var raw string
	var d dataset
	if err := s.Query(`SELECT dataset FROM bench_meta WHERE k = 1`).Scan(&raw); err != nil {
		s.Close()
		return scyllaTarget{}, d, fmt.Errorf("bench_meta: %w", err)
	}
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		s.Close()
		return scyllaTarget{}, d, err
	}
	return scyllaTarget{st: &scylla.Store{S: s, LWT: lwt}}, d, nil
}

func cqlStatements(path string) ([]string, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // repo schema file
	if err != nil {
		return nil, err
	}
	var lines []string
	for _, l := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(strings.TrimSpace(l), "--") {
			lines = append(lines, l)
		}
	}
	var out []string
	for _, s := range strings.Split(strings.Join(lines, "\n"), ";") {
		if strings.TrimSpace(s) != "" {
			out = append(out, s)
		}
	}
	return out, nil
}

// scyllaSeed recreates the keyspace and loads the same deterministic dataset as pg-seed.
func scyllaSeed(args []string) error {
	fs := flag.NewFlagSet("scylla-seed", flag.ExitOnError)
	hosts := fs.String("hosts", "127.0.0.1:9042", "hosts")
	n := fs.Int("n", 2_000_000, "notifications")
	users := fs.Int("users", 200_000, "users")
	days := fs.Int("days", 30, "days")
	workers := fs.Int("workers", 512, "concurrent writers")
	_ = fs.Parse(args)

	boot := gocql.NewCluster(strings.Split(*hosts, ",")...)
	boot.Timeout = 60 * time.Second
	bs, err := boot.CreateSession()
	if err != nil {
		return err
	}
	if err := bs.Query(`DROP KEYSPACE IF EXISTS notif`).Exec(); err != nil {
		return err
	}
	stmts, err := cqlStatements("deploy/db/scylla/schema.cql")
	if err != nil {
		return err
	}
	for _, s := range stmts {
		if err := bs.Query(s).Exec(); err != nil {
			return fmt.Errorf("%s: %w", strings.TrimSpace(s)[:40], err)
		}
	}
	bs.Close()

	s, err := scylla.Connect(strings.Split(*hosts, ","), 4)
	if err != nil {
		return err
	}
	defer s.Close()
	d := dataset{N: *n, Users: *users, Days: *days, End: time.Now().UTC().Truncate(time.Second), Seed: 42}
	meta, _ := json.Marshal(d)
	if err := s.Query(`INSERT INTO bench_meta (k, dataset) VALUES (1, ?)`, string(meta)).Exec(); err != nil {
		return err
	}

	start := time.Now()
	var done, failed atomic.Int64
	unread := make([]map[string]int64, *workers)
	jobs := make(chan int, 4096)
	var wg sync.WaitGroup
	hotFrom := d.N - d.N/10
	for w := range *workers {
		unread[w] = map[string]int64{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				x := d.row(i)
				id := gocql.UUID(x.ID)
				q := []*gocql.Query{
					s.Query(`INSERT INTO notifications (id, producer, user_id, template_id, category, priority, channels, data, created_at, status, status_rank) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
						id, "bench", x.User, x.Template, x.Category, x.Priority, x.Channels, x.Data, x.Created, x.Status, x.Rank),
					s.Query(`INSERT INTO inbox (user_id, created_at, notification_id, title, body, read) VALUES (?, ?, ?, ?, ?, ?)`,
						x.User, x.Created, id, x.Title, x.Body, x.Read),
				}
				for ch, cs := range x.ChanStatus {
					q = append(q, s.Query(`INSERT INTO notification_channels (notification_id, channel, status, rank, detail) VALUES (?, ?, ?, ?, '')`, id, ch, cs.Status, cs.Rank))
					if i >= hotFrom {
						q = append(q, s.Query(`INSERT INTO notification_channels_ts (notification_id, channel, status, rank, detail) VALUES (?, ?, ?, ?, '') USING TIMESTAMP ?`,
							id, ch, cs.Status, cs.Rank, scylla.RankTimestamp(cs.Rank, x.Created)))
					}
				}
				if d.End.Sub(x.Created) < 24*time.Hour {
					q = append(q, s.Query(`INSERT INTO idempotency_keys (producer, key, notification_id) VALUES (?, ?, ?)`, "bench", x.ID.String(), id))
				}
				for _, qq := range q {
					if err := qq.Exec(); err != nil {
						if failed.Add(1) <= 3 {
							fmt.Printf("\nwrite failed: %v: %s\n", err, strings.Fields(qq.Statement())[2])
						}
					}
				}
				if !x.Read {
					unread[w][x.User]++
				}
				if v := done.Add(1); v%100_000 == 0 {
					fmt.Printf("\rloaded %d/%d (%.0f rows/s)", v, d.N, float64(v)/time.Since(start).Seconds())
				}
			}
		}()
	}
	for i := range d.N {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	totals := map[string]int64{}
	for _, m := range unread {
		for u, c := range m {
			totals[u] += c
		}
	}
	for u, c := range totals {
		if err := s.Query(`UPDATE inbox_unread SET unread = unread + ? WHERE user_id = ?`, c, u).Exec(); err != nil {
			failed.Add(1)
		}
	}
	fmt.Printf("\nloaded %d notifications in %s, failed writes: %d\n", d.N, time.Since(start).Round(time.Second), failed.Load())
	if failed.Load() > 0 {
		return fmt.Errorf("%d writes failed", failed.Load())
	}
	return nil
}

type traceQuery struct {
	name string
	cql  string
	args []any
	cas  bool
}

// scyllaTrace runs each store query with CQL tracing (Scylla's EXPLAIN ANALYZE equivalent) and renders a page.
func scyllaTrace(args []string) error {
	fs := flag.NewFlagSet("scylla-trace", flag.ExitOnError)
	hosts := fs.String("hosts", "127.0.0.1:9042", "hosts")
	outDir := fs.String("out", "docs/sis3/plans", "output directory")
	_ = fs.Parse(args)
	t, d, err := openScylla(*hosts, 16, true)
	if err != nil {
		return err
	}
	defer t.close()
	s := t.st.S
	hot := d.row(d.N - d.N/20)
	hid := gocql.UUID(hot.ID)
	fresh := uuidV7At(time.Now(), d.rng(3, 3))
	queries := []traceQuery{
		{name: "Get notification by id", cql: `SELECT producer, user_id, template_id, category, priority, channels, data, created_at, status FROM notifications WHERE id = ?`, args: []any{hid}},
		{name: "Get channel statuses", cql: `SELECT channel, status, detail FROM notification_channels WHERE notification_id = ?`, args: []any{hid}},
		{name: "Inbox page, heaviest user (user-000000)", cql: `SELECT created_at, notification_id, title, body, read FROM inbox WHERE user_id = ? LIMIT 20`, args: []any{"user-000000"}},
		{name: "Unread badge BEFORE tuning: count the partition", cql: `SELECT count(*) FROM inbox WHERE user_id = ? AND read = false ALLOW FILTERING`, args: []any{"user-000000"}},
		{name: "Unread badge AFTER tuning: counter", cql: `SELECT unread FROM inbox_unread WHERE user_id = ?`, args: []any{"user-000000"}},
		{name: "Status event BEFORE tuning: LWT (IF rank < ?)", cql: `UPDATE notification_channels SET status = ?, rank = ?, detail = '' WHERE notification_id = ? AND channel = ? IF rank < ?`,
			args: []any{"DELIVERED", 6, hid, "push", 6}, cas: true},
		{name: "Status event AFTER tuning: id-derived timestamp ordering (no read)", cql: `UPDATE notification_channels_ts USING TIMESTAMP ? SET status = ?, rank = ?, detail = '' WHERE notification_id = ? AND channel = ?`,
			args: []any{scylla.RankTimestamp(6, scylla.IDTime(hid)), "DELIVERED", 6, hid, "push"}},
		{name: "Create: claim idempotency key with LWT", cql: `INSERT INTO idempotency_keys (producer, key, notification_id) VALUES (?, ?, ?) IF NOT EXISTS`,
			args: []any{"bench", fresh.String(), gocql.UUID(fresh)}, cas: true},
		{name: "Sweeper without a table for it: ALLOW FILTERING scan", cql: `SELECT id FROM notifications WHERE status = 'SENT' LIMIT 500 ALLOW FILTERING`},
	}
	if err := os.MkdirAll(*outDir, 0o750); err != nil {
		return err
	}
	var text, body strings.Builder
	type sum struct{ name, total string }
	var sums []sum
	for _, q := range queries {
		var buf bytes.Buffer
		qq := s.Query(q.cql, q.args...).Trace(gocql.NewTraceWriter(s, &buf))
		var err error
		if q.cas {
			_, err = qq.MapScanCAS(map[string]any{})
		} else {
			err = qq.Iter().Close()
		}
		if err != nil {
			return fmt.Errorf("%s: %w", q.name, err)
		}
		time.Sleep(300 * time.Millisecond)
		tr := buf.String()
		if tr == "" {
			time.Sleep(time.Second)
			tr = buf.String()
		}
		total := traceTotal(tr)
		sums = append(sums, sum{q.name, total})
		fmt.Fprintf(&text, "=== %s\n%s\n\n%s\n\n", q.name, q.cql, tr)
		fmt.Fprintf(&body, "<h2>%s</h2><pre class=\"sql\">%s</pre><pre>%s</pre>", html.EscapeString(q.name), html.EscapeString(q.cql), colorTrace(tr))
		fmt.Printf("%-55s %s\n", q.name, total)
	}
	var page strings.Builder
	fmt.Fprintf(&page, `<!doctype html><html><head><meta charset="utf-8"><title>ScyllaDB traces</title><style>
body{background:#0f1115;color:#d7dae0;font:14px/1.45 -apple-system,Segoe UI,sans-serif;margin:24px;max-width:1500px}
h1{font-size:22px;margin:0 0 4px} .sub{color:#8b93a1;margin-bottom:18px}
table{border-collapse:collapse;margin:8px 0 22px;width:100%%} td,th{border-bottom:1px solid #262b35;padding:6px 10px;text-align:left} th{color:#8b93a1}
td.num{text-align:right} h2{font-size:16px;margin:22px 0 6px}
pre{background:#161a22;border:1px solid #262b35;border-radius:6px;padding:10px 12px;overflow:auto;font:12px/1.4 ui-monospace,Menlo,monospace;margin:4px 0}
.sql{color:#9aa4b2} .seq{color:#ff6b6b;font-weight:700} .idx{color:#5ad18a;font-weight:700} .warn{color:#f5c451;font-weight:700}
</style></head><body><h1>ScyllaDB 6.2: CQL tracing (EXPLAIN ANALYZE equivalent)</h1><div class="sub">Single node, 2 shards / 2 GB, %d notifications, %d users (Zipf). Each line is an internal step with its elapsed time in microseconds. %s</div>
<table><tr><th>Query</th><th class=num>Total traced time</th></tr>`, d.N, d.Users, time.Now().Format("2006-01-02 15:04"))
	for _, x := range sums {
		fmt.Fprintf(&page, "<tr><td>%s</td><td class=num>%s</td></tr>", html.EscapeString(x.name), x.total)
	}
	page.WriteString("</table>" + body.String() + "</body></html>")
	base := filepath.Join(*outDir, "scylla")
	if err := os.WriteFile(base+".txt", []byte(text.String()), 0o600); err != nil {
		return err
	}
	return os.WriteFile(base+".html", []byte(page.String()), 0o600)
}

var traceDuration = regexp.MustCompile(`duration: ([^)]+)\)`)

func traceTotal(tr string) string {
	if m := traceDuration.FindStringSubmatch(tr); m != nil {
		return m[1]
	}
	return ""
}

func colorTrace(tr string) string {
	s := html.EscapeString(tr)
	for _, r := range []struct{ word, class string }{
		{"Paxos", "warn"}, {"paxos", "warn"}, {"CAS", "warn"}, {"filtering", "seq"}, {"Scanning", "seq"},
		{"Reading", "idx"}, {"Querying", "idx"}, {"memtable", "idx"}, {"sstable", "warn"},
	} {
		s = strings.ReplaceAll(s, r.word, `<span class="`+r.class+`">`+r.word+`</span>`)
	}
	return s
}
