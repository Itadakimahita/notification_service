package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
)

func median(v []float64) float64 {
	s := slices.Clone(v)
	slices.Sort(s)
	if len(s) == 0 {
		return 0
	}
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}

// runReport groups result lines by label and protocol and prints a markdown table of medians across repetitions.
func runReport(args []string) error {
	fs := flag.NewFlagSet("report", flag.ExitOnError)
	in := fs.String("in", "", "JSONL results file")
	_ = fs.Parse(args)

	f, err := os.Open(*in)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	type key struct{ label, proto string }
	groups := map[key][]result{}
	var order []key
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var r result
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return err
		}
		k := key{r.Label, r.Proto}
		if _, ok := groups[k]; !ok {
			order = append(order, k)
		}
		groups[k] = append(groups[k], r)
	}
	labelPos := map[string]int{}
	for _, k := range order {
		if _, ok := labelPos[k.label]; !ok {
			labelPos[k.label] = len(labelPos)
		}
	}
	slices.SortStableFunc(order, func(a, b key) int {
		if a.label != b.label {
			return labelPos[a.label] - labelPos[b.label]
		}
		if a.proto == "rest" {
			return -1
		}
		return 1
	})

	fmt.Println("| Scenario | Proto | Reps | req/s (min–max) | items/s | p50 ms | p95 ms | p99 ms (min–max) | Wire B/req | Server CPU µs/req | Client CPU µs/req | Server allocs/req | Server KB/req | Errors | Verified |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
	for _, k := range order {
		rs := groups[k]
		col := func(f func(result) float64) []float64 {
			out := make([]float64, len(rs))
			for i, r := range rs {
				out[i] = f(r)
			}
			return out
		}
		rps, p99 := col(func(r result) float64 { return r.RPS }), col(func(r result) float64 { return r.P99 })
		var errs int64
		verified := true
		for _, r := range rs {
			errs += r.Errors
			verified = verified && r.Verified
		}
		fmt.Printf("| %s | %s | %d | %.0f (%.0f–%.0f) | %.0f | %.3f | %.3f | %.3f (%.3f–%.3f) | %.0f | %.1f | %.1f | %.0f | %.1f | %d | %v |\n",
			k.label, k.proto, len(rs), median(rps), slices.Min(rps), slices.Max(rps),
			median(col(func(r result) float64 { return r.ItemsPerSec })),
			median(col(func(r result) float64 { return r.P50 })), median(col(func(r result) float64 { return r.P95 })),
			median(p99), slices.Min(p99), slices.Max(p99),
			median(col(func(r result) float64 { return r.WirePerReq })),
			median(col(func(r result) float64 { return r.SrvCPUPerReq })), median(col(func(r result) float64 { return r.CliCPUPerReq })),
			median(col(func(r result) float64 { return r.SrvAllocs })), median(col(func(r result) float64 { return r.SrvBytes / 1024 })),
			errs, verified)
	}
	return sc.Err()
}
