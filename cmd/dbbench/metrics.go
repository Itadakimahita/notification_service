package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	opLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "dbbench_op_duration_seconds",
		Help:    "Client-observed latency of one database operation.",
		Buckets: prometheus.ExponentialBucketsRange(0.00005, 5, 30),
	}, []string{"store", "level", "label", "op"})
	opTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "dbbench_ops_total",
		Help: "Database operations by result.",
	}, []string{"store", "level", "label", "op", "result"})
)

// startMetrics serves Prometheus metrics and returns an observer, or nil when addr is empty.
func startMetrics(addr, store, level, label string) func(string, time.Duration, error) {
	if addr == "" {
		return nil
	}
	srv := &http.Server{Addr: addr, Handler: promhttp.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.ListenAndServe() }()
	return func(op string, d time.Duration, err error) {
		opLatency.WithLabelValues(store, level, label, op).Observe(d.Seconds())
		result := "ok"
		if err != nil {
			result = "error"
		}
		opTotal.WithLabelValues(store, level, label, op, result).Inc()
	}
}

// annotate marks the start of a run on every Grafana dashboard; failures are ignored.
func annotate(grafana, text string) {
	if grafana == "" {
		return
	}
	body, _ := json.Marshal(map[string]any{"time": time.Now().UnixMilli(), "tags": []string{"dbbench"}, "text": text})
	req, err := http.NewRequest(http.MethodPost, grafana+"/api/annotations", bytes.NewReader(body)) //nolint:noctx // fire and forget
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if resp, err := http.DefaultClient.Do(req); err == nil {
		_ = resp.Body.Close()
	}
}
