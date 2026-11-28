package main

import (
	"context"
	"flag"
	"fmt"
	"html"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"notification-service/internal/store/postgres"
)

type planQuery struct {
	name  string
	sql   string
	args  []any
	write bool
}

var stepTitles = map[int]string{
	0: "Step 0: baseline (naive schema, primary keys only)",
	1: "Step 1: indexes designed from the queries",
	2: "Step 2: write-path schema (narrow channel table, fillfactor)",
	3: "Step 3: daily range partitioning",
}

func planQueries(level int, d dataset) []planQuery {
	q := postgres.New(nil, nil, level).Q
	hot := d.row(d.N - d.N/20)
	fresh := d.row(7)
	fresh.ID = uuidV7At(time.Now(), d.rng(1, 7))
	day := d.start().Truncate(24 * time.Hour).Add(48 * time.Hour)
	getArgs := []any{hot.ID}
	statusArgs := []any{hot.ID, "push", "DELIVERED", 6, ""}
	if level >= postgres.SchemaPartitioned {
		getArgs = append(getArgs, postgres.IDTime(hot.ID))
		statusArgs = append(statusArgs, postgres.IDTime(hot.ID))
	}
	qs := []planQuery{{name: "Get notification by id", sql: q.Get, args: getArgs}}
	if level >= postgres.SchemaPartitioned {
		qs = append(qs, planQuery{name: "Get by id BEFORE the fix (subquery pruned at run time via n.created_at)", sql: postgres.NaivePartitionedGet, args: getArgs})
	}
	return append(qs, []planQuery{
		{name: "Inbox page, heaviest user (user-000000)", sql: q.Inbox, args: []any{"user-000000", 20}},
		{name: "Unread badge, heaviest user", sql: q.Unread, args: []any{"user-000000"}},
		{name: "Status event (rank-conditional update)", sql: q.Status, args: statusArgs, write: true},
		{name: "Create notification with idempotency key", sql: q.Create, write: true, args: []any{"bench", fresh.ID.String(), fresh.ID,
			fresh.User, fresh.Template, fresh.Category, fresh.Priority, fresh.Channels, `{"name":"Customer"}`, postgres.IDTime(fresh.ID), "ACCEPTED"}},
		{name: "Sweeper: stuck in SENT for over an hour", sql: q.Sweep, args: []any{time.Now().Add(-time.Hour), 500}},
		{name: "Range: count one day of notifications", sql: `SELECT count(*) FROM notifications WHERE created_at >= $1 AND created_at < $2`,
			args: []any{day, day.Add(24 * time.Hour)}},
	}...)
}

var execTime = regexp.MustCompile(`Execution Time: ([0-9.]+) ms`)

// explain runs EXPLAIN (ANALYZE, BUFFERS, WAL) for every store query, saves the plans and renders an HTML page.
func explain(args []string) error {
	fs := flag.NewFlagSet("explain", flag.ExitOnError)
	dsn := fs.String("dsn", "postgres://postgres:postgres@localhost:5433/nb_step", "step DSN")
	level := fs.Int("level", 0, "schema level")
	outDir := fs.String("out", "docs/sis3/plans", "output directory")
	_ = fs.Parse(args)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, *dsn)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	d, err := loadMeta(ctx, conn)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(*outDir, 0o750); err != nil {
		return err
	}

	var page strings.Builder
	var text strings.Builder
	title := stepTitles[*level]
	fmt.Fprintf(&page, `<!doctype html><html><head><meta charset="utf-8"><title>%s</title><style>
body{background:#0f1115;color:#d7dae0;font:14px/1.45 -apple-system,Segoe UI,sans-serif;margin:24px;max-width:1500px}
h1{font-size:22px;margin:0 0 4px} .sub{color:#8b93a1;margin-bottom:18px}
table{border-collapse:collapse;margin:8px 0 22px;width:100%%} td,th{border-bottom:1px solid #262b35;padding:6px 10px;text-align:left}
th{color:#8b93a1;font-weight:600} td.num{text-align:right;font-variant-numeric:tabular-nums}
h2{font-size:16px;margin:22px 0 6px} pre{background:#161a22;border:1px solid #262b35;border-radius:6px;padding:10px 12px;overflow:auto;font:12px/1.4 ui-monospace,Menlo,monospace;margin:4px 0}
.sql{color:#9aa4b2} .seq{color:#ff6b6b;font-weight:700} .idx{color:#5ad18a;font-weight:700} .warn{color:#f5c451;font-weight:700} .part{color:#6cb6ff} .t{color:#fff;font-weight:700}
</style></head><body><h1>%s</h1><div class="sub">PostgreSQL 17, 2 CPU / 3 GB, %d notifications, %d users (Zipf), %d days. EXPLAIN (ANALYZE, BUFFERS, WAL), warm cache. %s</div>`,
		html.EscapeString(title), html.EscapeString(title), d.N, d.Users, d.Days, time.Now().Format("2006-01-02 15:04"))

	type summary struct {
		name, node string
		ms         string
	}
	var sums []summary
	var bodies strings.Builder
	for _, pq := range planQueries(*level, d) {
		plan, err := runExplain(ctx, conn, pq)
		if err != nil {
			return fmt.Errorf("%s: %w", pq.name, err)
		}
		ms := ""
		if m := execTime.FindStringSubmatch(plan); m != nil {
			ms = m[1]
		}
		sums = append(sums, summary{name: pq.name, node: keyNode(plan), ms: ms})
		fmt.Fprintf(&text, "=== %s\n%s\n\n%s\n\n", pq.name, pq.sql, plan)
		fmt.Fprintf(&bodies, "<h2>%s</h2><pre class=\"sql\">%s</pre><pre>%s</pre>", html.EscapeString(pq.name), html.EscapeString(pq.sql), colorPlan(plan))
	}
	page.WriteString("<table><tr><th>Query</th><th>Top plan node</th><th class=num>Execution time (ms)</th></tr>")
	for _, s := range sums {
		fmt.Fprintf(&page, "<tr><td>%s</td><td>%s</td><td class=num>%s</td></tr>", html.EscapeString(s.name), colorPlan(s.node), s.ms)
	}
	page.WriteString("</table>")
	page.WriteString(bodies.String())
	page.WriteString("</body></html>")

	base := filepath.Join(*outDir, fmt.Sprintf("pg-step%d", *level))
	if err := os.WriteFile(base+".txt", []byte(text.String()), 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(base+".html", []byte(page.String()), 0o600); err != nil {
		return err
	}
	for _, s := range sums {
		fmt.Printf("%-48s %-60s %10s ms\n", s.name, s.node, s.ms)
	}
	fmt.Println("wrote", base+".txt", base+".html")
	return nil
}

func runExplain(ctx context.Context, conn *pgx.Conn, pq planQuery) (string, error) {
	once := func(sql string) ([]string, error) {
		tx, err := conn.Begin(ctx)
		if err != nil {
			return nil, err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		rows, err := tx.Query(ctx, sql, pq.args...)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, func(r pgx.CollectableRow) (string, error) {
			vals, err := r.Values()
			if err != nil || len(vals) == 0 {
				return "", err
			}
			return fmt.Sprint(vals[0]), nil
		})
	}
	if _, err := once(pq.sql); err != nil {
		return "", err
	}
	lines, err := once("EXPLAIN (ANALYZE, BUFFERS, WAL) " + pq.sql)
	if err != nil {
		return "", err
	}
	return strings.Join(lines, "\n"), nil
}

var nodeRe = regexp.MustCompile(`(Seq Scan|Parallel Seq Scan|Index Only Scan|Index Scan|Bitmap Heap Scan|Bitmap Index Scan|Sort|Merge Append|Append|Insert|Update|Limit|Aggregate|Nested Loop|Hash Join|Result)[^(]*`)

// keyNode picks the most telling scan node of a plan for the summary table.
func keyNode(plan string) string {
	for _, want := range []string{"Seq Scan", "Bitmap Heap Scan", "Index Only Scan", "Index Scan"} {
		for _, l := range strings.Split(plan, "\n") {
			if strings.Contains(l, want) {
				if m := nodeRe.FindString(strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(l), "->"))); m != "" {
					return strings.TrimSpace(m)
				}
			}
		}
	}
	return strings.TrimSpace(strings.SplitN(plan, "(", 2)[0])
}

func colorPlan(plan string) string {
	s := html.EscapeString(plan)
	for _, r := range []struct{ re, class string }{
		{`(Parallel Seq Scan|Seq Scan)`, "seq"},
		{`(Index Only Scan|Index Scan|Bitmap Index Scan)`, "idx"},
		{`(Bitmap Heap Scan|Sort Method: [a-z\- ]+|Sort|Rows Removed by Filter: \d+|Heap Fetches: \d+)`, "warn"},
		{`(Merge Append|Append|Subplans Removed: \d+)`, "part"},
		{`(Execution Time: [0-9.]+ ms|Planning Time: [0-9.]+ ms)`, "t"},
	} {
		s = regexp.MustCompile(r.re).ReplaceAllString(s, `<span class="`+r.class+`">$1</span>`)
	}
	return s
}
