package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"notification-service/internal/store/postgres"
)

const schemaDir = "deploy/db/postgres/schema"

// vacuumRe finds top-level VACUUM statements, which cannot run inside the implicit transaction of a multi-statement Exec.
var vacuumRe = regexp.MustCompile(`(?m)^VACUUM[^;]*;`)

func adminConn(ctx context.Context, dsn string) (*pgx.Conn, error) {
	return pgx.Connect(ctx, dsn)
}

func withDB(dsn, db string) string {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return dsn
	}
	return strings.Replace(dsn, "/"+cfg.Database, "/"+db, 1)
}

func schemaFiles(upTo int) ([]string, error) {
	files, err := filepath.Glob(filepath.Join(schemaDir, "*.sql"))
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	var out []string
	for _, f := range files {
		var n int
		if _, err := fmt.Sscanf(filepath.Base(f), "%02d_", &n); err == nil && n <= upTo {
			out = append(out, f)
		}
	}
	return out, nil
}

func applySchema(ctx context.Context, conn *pgx.Conn, from, to int) error {
	files, err := schemaFiles(to)
	if err != nil {
		return err
	}
	for _, f := range files {
		var n int
		_, _ = fmt.Sscanf(filepath.Base(f), "%02d_", &n)
		if n < from {
			continue
		}
		sql, err := os.ReadFile(f) //nolint:gosec // repo schema files
		if err != nil {
			return err
		}
		start := time.Now()
		vacuums := vacuumRe.FindAllString(string(sql), -1)
		if _, err := conn.Exec(ctx, vacuumRe.ReplaceAllString(string(sql), "")); err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
		for _, v := range vacuums {
			if _, err := conn.Exec(ctx, v); err != nil {
				return fmt.Errorf("%s: %w", f, err)
			}
		}
		fmt.Printf("applied %s in %s\n", filepath.Base(f), time.Since(start).Round(time.Millisecond))
	}
	return nil
}

// pgSeed creates the seed database at the baseline schema and loads the deterministic dataset with COPY.
func pgSeed(args []string) error {
	fs := flag.NewFlagSet("pg-seed", flag.ExitOnError)
	dsn := fs.String("dsn", "postgres://postgres:postgres@localhost:5433/notifications", "admin DSN")
	db := fs.String("db", "nb_seed", "seed database name")
	n := fs.Int("n", 2_000_000, "notifications")
	users := fs.Int("users", 200_000, "users")
	days := fs.Int("days", 30, "history window in days")
	_ = fs.Parse(args)
	ctx := context.Background()

	admin, err := adminConn(ctx, *dsn)
	if err != nil {
		return err
	}
	defer func() { _ = admin.Close(ctx) }()
	for _, q := range []string{"DROP DATABASE IF EXISTS " + *db + " WITH (FORCE)", "CREATE DATABASE " + *db} {
		if _, err := admin.Exec(ctx, q); err != nil {
			return err
		}
	}
	conn, err := pgx.Connect(ctx, withDB(*dsn, *db))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	if err := applySchema(ctx, conn, 0, 0); err != nil {
		return err
	}
	d := dataset{N: *n, Users: *users, Days: *days, End: time.Now().UTC().Truncate(time.Second), Seed: 42}
	meta, _ := json.Marshal(d)
	if _, err := conn.Exec(ctx, `CREATE TABLE bench_meta (dataset jsonb NOT NULL); INSERT INTO bench_meta VALUES ('`+string(meta)+`')`); err != nil {
		return err
	}

	start := time.Now()
	const chunk = 100_000
	for lo := 0; lo < d.N; lo += chunk {
		hi := min(d.N, lo+chunk)
		rows := make([]row, hi-lo)
		for i := range rows {
			rows[i] = d.row(lo + i)
		}
		if _, err := conn.CopyFrom(ctx, pgx.Identifier{"notifications"},
			[]string{"id", "producer", "user_id", "template_id", "category", "priority", "channels", "data", "created_at", "status", "status_rank", "channel_status"},
			pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
				x := rows[i]
				data, _ := json.Marshal(x.Data)
				cs, _ := json.Marshal(x.ChanStatus)
				return []any{x.ID, "bench", x.User, x.Template, x.Category, x.Priority, x.Channels, data, x.Created, x.Status, x.Rank, cs}, nil
			})); err != nil {
			return err
		}
		if _, err := conn.CopyFrom(ctx, pgx.Identifier{"inbox"},
			[]string{"user_id", "notification_id", "title", "body", "read", "created_at"},
			pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
				x := rows[i]
				return []any{x.User, x.ID, x.Title, x.Body, x.Read, x.Created}, nil
			})); err != nil {
			return err
		}
		var recent [][]any
		for _, x := range rows {
			if d.End.Sub(x.Created) < 24*time.Hour {
				recent = append(recent, []any{"bench", x.ID.String(), x.ID, x.Created})
			}
		}
		if _, err := conn.CopyFrom(ctx, pgx.Identifier{"idempotency_keys"}, []string{"producer", "key", "notification_id", "created_at"},
			pgx.CopyFromRows(recent)); err != nil {
			return err
		}
		fmt.Printf("\rloaded %d/%d", hi, d.N)
	}
	fmt.Printf("\nloaded in %s, analyzing\n", time.Since(start).Round(time.Second))
	_, err = conn.Exec(ctx, "VACUUM ANALYZE")
	return err
}

// pgStep clones the seed database and applies schema steps 1..level, so every step starts from identical data.
func pgStep(args []string) error {
	fs := flag.NewFlagSet("pg-step", flag.ExitOnError)
	dsn := fs.String("dsn", "postgres://postgres:postgres@localhost:5433/notifications", "admin DSN")
	seed := fs.String("seed", "nb_seed", "seed database")
	db := fs.String("db", "nb_step", "target database")
	level := fs.Int("level", 0, "schema level")
	_ = fs.Parse(args)
	ctx := context.Background()
	admin, err := adminConn(ctx, *dsn)
	if err != nil {
		return err
	}
	defer func() { _ = admin.Close(ctx) }()
	start := time.Now()
	for _, q := range []string{"DROP DATABASE IF EXISTS " + *db + " WITH (FORCE)", "CREATE DATABASE " + *db + " TEMPLATE " + *seed} {
		if _, err := admin.Exec(ctx, q); err != nil {
			return err
		}
	}
	fmt.Printf("cloned %s in %s\n", *seed, time.Since(start).Round(time.Millisecond))
	conn, err := pgx.Connect(ctx, withDB(*dsn, *db))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	if err := applySchema(ctx, conn, 1, *level); err != nil {
		return err
	}
	_, err = conn.Exec(ctx, "VACUUM ANALYZE")
	return err
}

func loadMeta(ctx context.Context, conn interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) (dataset, error) {
	var d dataset
	var raw []byte
	if err := conn.QueryRow(ctx, "SELECT dataset FROM bench_meta").Scan(&raw); err != nil {
		return d, err
	}
	return d, json.Unmarshal(raw, &d)
}

// pgRetention measures removing the oldest day: DELETE before partitioning, DROP TABLE after.
func pgRetention(args []string) error {
	fs := flag.NewFlagSet("retention", flag.ExitOnError)
	dsn := fs.String("dsn", "postgres://postgres:postgres@localhost:5433/nb_step", "step DSN")
	level := fs.Int("level", 0, "schema level")
	out := fs.String("out", "", "append JSON result")
	label := fs.String("label", "", "label")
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
	day := d.start().Truncate(24 * time.Hour)
	cutoff := day.Add(24 * time.Hour)
	var lsn0 string
	_ = conn.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&lsn0)
	start := time.Now()
	var rows int64
	if *level < postgres.SchemaPartitioned {
		tables := []string{"inbox", "notifications"}
		if *level >= postgres.SchemaWritePath {
			tables = []string{"inbox", "notification_channels", "notifications"}
		}
		for _, t := range tables {
			q := "DELETE FROM " + t + " WHERE created_at < $1"
			if t == "notification_channels" {
				q = "DELETE FROM notification_channels c USING notifications n WHERE n.id = c.notification_id AND n.created_at < $1"
			}
			tag, err := conn.Exec(ctx, q, cutoff)
			if err != nil {
				return err
			}
			rows += tag.RowsAffected()
		}
	} else {
		suffix := day.Format("20060102")
		for _, t := range []string{"inbox", "notification_channels", "notifications"} {
			var n int64
			_ = conn.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %s_p_%s", t, suffix)).Scan(&n)
			rows += n
		}
		lsn0Drop := ""
		_ = conn.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&lsn0Drop)
		lsn0 = lsn0Drop
		start = time.Now()
		for _, t := range []string{"inbox", "notification_channels", "notifications"} {
			if _, err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE %s_p_%s", t, suffix)); err != nil {
				return err
			}
		}
	}
	took := time.Since(start)
	var wal int64
	_ = conn.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)::bigint", lsn0).Scan(&wal)
	res := map[string]any{"label": *label, "level": *level, "op": "retention_1day", "seconds": took.Seconds(), "rows_deleted": rows, "wal_bytes": wal}
	fmt.Printf("retention level=%d took=%s rows=%d wal=%.1f MB\n", *level, took.Round(time.Millisecond), rows, float64(wal)/1e6)
	return appendJSON(*out, res)
}

func appendJSON(path string, v any) error {
	if path == "" {
		return nil
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // results file path from flag
	if err != nil {
		return err
	}
	if err := json.NewEncoder(f).Encode(v); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
