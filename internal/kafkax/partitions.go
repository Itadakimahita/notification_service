package kafkax

import (
	"context"
	"log/slog"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
)

var partitionInflight = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "kafkax_partition_inflight",
	Help: "Records being processed by per-partition pipelines.",
})

type tp struct {
	topic     string
	partition int32
}

type pipeline struct {
	recs   chan []*kgo.Record
	cancel context.CancelFunc
	done   chan struct{}
}

// Partitioned runs one goroutine per assigned partition so a slow record only delays its own partition.
type Partitioned struct {
	perPartition int
	handle       Handler
	log          *slog.Logger

	mu    sync.Mutex
	cl    *kgo.Client
	ctx   context.Context
	pipes map[tp]*pipeline
}

// NewPartitioned builds a per-partition consumer that handles up to perPartition records of one partition at once.
func NewPartitioned(perPartition int, handle Handler, log *slog.Logger) *Partitioned {
	return &Partitioned{perPartition: max(1, perPartition), handle: handle, log: log, pipes: map[tp]*pipeline{}, ctx: context.Background()}
}

// Opts returns the client options that wire partition assignment to pipelines and mark-based commits.
func (p *Partitioned) Opts() []kgo.Opt {
	return []kgo.Opt{
		kgo.AutoCommitMarks(),
		kgo.OnPartitionsAssigned(p.assigned),
		kgo.OnPartitionsRevoked(p.revoked),
		kgo.OnPartitionsLost(p.lost),
	}
}

// Run polls the client and dispatches every partition's records to its pipeline until ctx ends.
func (p *Partitioned) Run(ctx context.Context, cl *kgo.Client) error {
	p.mu.Lock()
	p.cl, p.ctx = cl, ctx
	p.mu.Unlock()
	for ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		fetches.EachError(func(t string, part int32, err error) {
			p.log.Error("fetch error", "topic", t, "partition", part, "err", err)
		})
		fetches.EachPartition(func(f kgo.FetchTopicPartition) {
			if len(f.Records) == 0 {
				return
			}
			p.mu.Lock()
			pipe := p.pipes[tp{f.Topic, f.Partition}]
			p.mu.Unlock()
			if pipe == nil {
				return
			}
			select {
			case pipe.recs <- f.Records:
			case <-pipe.done:
			case <-ctx.Done():
			}
		})
	}
	p.stopAll(nil)
	return nil
}

func (p *Partitioned) assigned(_ context.Context, cl *kgo.Client, assigned map[string][]int32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cl = cl
	for topic, parts := range assigned {
		for _, part := range parts {
			key := tp{topic, part}
			if _, ok := p.pipes[key]; ok {
				continue
			}
			ctx, cancel := context.WithCancel(p.ctx)
			pipe := &pipeline{recs: make(chan []*kgo.Record, 4), cancel: cancel, done: make(chan struct{})}
			p.pipes[key] = pipe
			go p.consume(ctx, cl, pipe)
		}
	}
}

func (p *Partitioned) revoked(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
	p.stopAll(revoked)
	if err := cl.CommitMarkedOffsets(ctx); err != nil {
		p.log.Warn("commit on revoke failed", "err", err)
	}
}

func (p *Partitioned) lost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	p.stopAll(lost)
}

// stopAll cancels and waits for the pipelines of the given partitions, or all of them when parts is nil.
func (p *Partitioned) stopAll(parts map[string][]int32) {
	p.mu.Lock()
	var stopping []*pipeline
	for key, pipe := range p.pipes {
		if parts != nil && !contains(parts[key.topic], key.partition) {
			continue
		}
		pipe.cancel()
		stopping = append(stopping, pipe)
		delete(p.pipes, key)
	}
	p.mu.Unlock()
	for _, pipe := range stopping {
		<-pipe.done
	}
}

func contains(s []int32, v int32) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// consume processes one partition's batches with bounded parallelism and marks the contiguous completed prefix.
func (p *Partitioned) consume(ctx context.Context, cl *kgo.Client, pipe *pipeline) {
	defer close(pipe.done)
	for {
		var recs []*kgo.Record
		select {
		case <-ctx.Done():
			return
		case recs = <-pipe.recs:
		}
		tr := newTracker(recs)
		var wg sync.WaitGroup
		sem := make(chan struct{}, p.perPartition)
		var mu sync.Mutex
	loop:
		for i, rec := range recs {
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				break loop
			}
			wg.Add(1)
			partitionInflight.Inc()
			go func() {
				defer wg.Done()
				defer func() { <-sem; partitionInflight.Dec() }()
				out := p.handle(ctx, rec)
				if ctx.Err() != nil {
					return
				}
				if len(out) > 0 {
					if err := cl.ProduceSync(ctx, out...).FirstErr(); err != nil {
						p.log.Error("produce outputs failed", "err", err)
						return
					}
				}
				mu.Lock()
				if done := tr.complete(i); done != nil {
					cl.MarkCommitRecords(done)
				}
				mu.Unlock()
			}()
		}
		wg.Wait()
		if ctx.Err() != nil {
			return
		}
	}
}

// tracker finds the highest completed record such that every earlier record of the batch also completed.
type tracker struct {
	recs []*kgo.Record
	done []bool
	next int
}

func newTracker(recs []*kgo.Record) *tracker {
	return &tracker{recs: recs, done: make([]bool, len(recs))}
}

// complete records index i as finished and returns the newest record of the contiguous finished prefix, if it advanced.
func (t *tracker) complete(i int) *kgo.Record {
	t.done[i] = true
	start := t.next
	for t.next < len(t.done) && t.done[t.next] {
		t.next++
	}
	if t.next == start {
		return nil
	}
	return t.recs[t.next-1]
}
