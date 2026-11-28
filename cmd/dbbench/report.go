package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
)

type resultLine struct {
	Label    string         `json:"label"`
	Store    string         `json:"store"`
	Op       string         `json:"op"`
	Scenario string         `json:"scenario"`
	RPS      float64        `json:"rps"`
	P50      float64        `json:"p50_ms"`
	P95      float64        `json:"p95_ms"`
	P99      float64        `json:"p99_ms"`
	Errors   int            `json:"errors"`
	Run      map[string]any `json:"run"`
	Seconds  float64        `json:"seconds"`
	Rows     float64        `json:"rows_deleted"`
	WAL      float64        `json:"wal_bytes"`
}

func med(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := slices.Clone(v)
	slices.Sort(s)
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}

func runNum(r resultLine, key string) (float64, bool) {
	v, ok := r.Run[key].(float64)
	return v, ok
}

func cpuOf(r resultLine) string {
	m, ok := r.Run["cpu_pct"].(map[string]any)
	if !ok {
		return ""
	}
	var parts []string
	for k, v := range m {
		if f, ok := v.(float64); ok {
			parts = append(parts, fmt.Sprintf("%s %.0f%%", strings.TrimPrefix(strings.TrimSuffix(k, "-1"), "notif-db-"), f))
		}
	}
	slices.Sort(parts)
	return strings.Join(parts, ", ")
}

// report prints markdown tables of medians across repetitions, grouped by run label and operation.
func report(args []string) error {
	fs := flag.NewFlagSet("report", flag.ExitOnError)
	in := fs.String("in", "", "JSONL results")
	_ = fs.Parse(args)
	f, err := os.Open(*in)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	type key struct{ label, op string }
	groups := map[key][]resultLine{}
	var order []key
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var r resultLine
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return err
		}
		k := key{r.Label, r.Op}
		if _, ok := groups[k]; !ok {
			order = append(order, k)
		}
		groups[k] = append(groups[k], r)
	}
	fmt.Println("| Run | Op | Reps | req/s (min–max) | p50 ms | p95 ms (min–max) | p99 ms (min–max) | WAL B/op | HOT % | DB CPU | Errors |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|---|")
	var retention []resultLine
	for _, k := range order {
		rs := groups[k]
		if k.op == "retention_1day" {
			retention = append(retention, rs...)
			continue
		}
		col := func(fn func(resultLine) float64) []float64 {
			out := make([]float64, len(rs))
			for i, r := range rs {
				out[i] = fn(r)
			}
			return out
		}
		rps, p95, p99 := col(func(r resultLine) float64 { return r.RPS }), col(func(r resultLine) float64 { return r.P95 }), col(func(r resultLine) float64 { return r.P99 })
		var wal, hot []float64
		errs := 0
		for _, r := range rs {
			if v, ok := runNum(r, "wal_bytes_per_op"); ok {
				wal = append(wal, v)
			}
			if v, ok := runNum(r, "hot_update_ratio"); ok {
				hot = append(hot, v*100)
			}
			errs += r.Errors
		}
		walS, hotS := "", ""
		if len(wal) > 0 {
			walS = fmt.Sprintf("%.0f", med(wal))
		}
		if len(hot) > 0 {
			hotS = fmt.Sprintf("%.0f", med(hot))
		}
		fmt.Printf("| %s | %s | %d | %.0f (%.0f–%.0f) | %.3f | %.3f (%.3f–%.3f) | %.3f (%.3f–%.3f) | %s | %s | %s | %d |\n",
			k.label, k.op, len(rs), med(rps), slices.Min(rps), slices.Max(rps), med(col(func(r resultLine) float64 { return r.P50 })),
			med(p95), slices.Min(p95), slices.Max(p95), med(p99), slices.Min(p99), slices.Max(p99), walS, hotS, cpuOf(rs[len(rs)/2]), errs)
	}
	if len(retention) > 0 {
		fmt.Println("\n| Retention run | Seconds | Rows removed | WAL MB |")
		fmt.Println("|---|---|---|---|")
		for _, r := range retention {
			fmt.Printf("| %s | %.3f | %.0f | %.1f |\n", r.Label, r.Seconds, r.Rows, r.WAL/1e6)
		}
	}
	return sc.Err()
}
