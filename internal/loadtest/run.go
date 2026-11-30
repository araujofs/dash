// Package loadtest drives a fixed-rate workload and records measurements.
package loadtest

import (
	"context"
	"crypto/rand"
	"dash/client"
	"dash/consts"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sync"
	"time"
)

const headerSize = 32

type Config struct {
	Seeds        []string      `json:"seeds"`
	Duration     time.Duration `json:"duration_ns"`
	Warmup       time.Duration `json:"warmup_ns"`
	Drain        time.Duration `json:"drain_ns"`
	Interval     time.Duration `json:"sample_interval_ns"`
	Timeout      time.Duration `json:"request_timeout_ns"`
	SetupTimeout time.Duration `json:"setup_timeout_ns"`
	MaxLag       time.Duration `json:"max_schedule_lag_ns"`
	Rate         int           `json:"target_messages_per_second"`
	Publishers   int           `json:"publishers"`
	Subscribers  int           `json:"subscribers"`
	Topics       int           `json:"topics"`
	PayloadBytes int           `json:"payload_bytes"`
	Queue        int           `json:"queue_per_publisher"`
	Output       string        `json:"output"`
}

func (c Config) Validate() error {
	if len(c.Seeds) == 0 || c.Duration <= 0 || c.Warmup < 0 || c.Drain < 0 || c.Interval <= 0 || c.Timeout <= 0 || c.SetupTimeout <= 0 || c.MaxLag < 0 {
		return fmt.Errorf("invalid seeds or timing configuration")
	}
	if c.Rate <= 0 || c.Rate > 1_000_000 || c.Publishers <= 0 || c.Subscribers <= 0 || c.Topics <= 0 || c.Queue < 0 {
		return fmt.Errorf("positive rate (up to 1000000), client/topic counts and nonnegative queue are required")
	}
	if c.PayloadBytes < headerSize || c.PayloadBytes > consts.MAX_DATA_PAYLOAD_SIZE {
		return fmt.Errorf("payload-bytes must be %d..%d (measurement header included)", headerSize, consts.MAX_DATA_PAYLOAD_SIZE)
	}
	if c.Output == "" {
		return fmt.Errorf("output directory is required")
	}
	return nil
}
func waitUntil(ctx context.Context, at time.Time) error {
	if delay := time.Until(at); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}
func waitCondition(ctx context.Context, condition func() bool) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if condition() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

type job struct {
	id uint64
	at time.Time
}

func phase(ctx context.Context, cfg Config, publishers []*client.Client, topics []string, tag uint64, start time.Time, duration time.Duration, stats *collector) error {
	end := start.Add(duration)
	phaseCtx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	queues := make([]chan job, len(publishers))
	var workers sync.WaitGroup
	for index, publisher := range publishers {
		queues[index] = make(chan job, cfg.Queue)
		workers.Add(1)
		go func(index int, publisher *client.Client) {
			defer workers.Done()
			for work := range queues[index] {
				now := time.Now()
				if phaseCtx.Err() != nil || cfg.MaxLag > 0 && now.Sub(work.at) > cfg.MaxLag {
					if stats != nil {
						stats.drop(work.at)
					}
					continue
				}
				topic := topics[int(work.id)%len(topics)]
				data := make([]byte, cfg.PayloadBytes)
				copy(data, "DASH")
				binary.BigEndian.PutUint64(data[4:12], tag)
				binary.BigEndian.PutUint32(data[12:16], uint32(index))
				binary.BigEndian.PutUint64(data[16:24], work.id)
				binary.BigEndian.PutUint64(data[24:32], uint64(now.UnixNano()))
				if stats != nil {
					stats.begin(work.id, index, topic, work.at, now)
				}
				err := publisher.Publish(phaseCtx, topic, string(data))
				if stats != nil {
					stats.finish(work.id, time.Now(), err)
				}
			}
		}(index, publisher)
	}
	total := int64(duration.Seconds() * float64(cfg.Rate))
	for i := int64(0); i < total; i++ {
		at := start.Add(time.Duration(float64(i) * float64(time.Second) / float64(cfg.Rate)))
		if err := waitUntil(phaseCtx, at); err != nil {
			if stats != nil && ctx.Err() == nil {
				stats.missed(start, i, total, cfg.Rate)
			}
			break
		}
		if stats != nil {
			stats.offer(at)
		}
		work := job{id: uint64(i), at: at}
		if cfg.MaxLag > 0 && time.Since(at) > cfg.MaxLag {
			if stats != nil {
				stats.drop(at)
			}
			continue
		}
		select {
		case queues[i%int64(len(queues))] <- work:
		default:
			if stats != nil {
				stats.drop(at)
			}
		}
	}
	for _, q := range queues {
		close(q)
	}
	workers.Wait()
	_ = waitUntil(ctx, end)
	return ctx.Err()
}

// Run writes a new output directory and never overwrites an earlier experiment.
// All subscribers subscribe to every topic: expected deliveries = successful
// local publish calls * subscribers, with no application retransmission.
func Run(ctx context.Context, cfg Config) (summary Summary, err error) {
	if err = cfg.Validate(); err != nil {
		return summary, err
	}
	if err = os.MkdirAll(filepath.Dir(cfg.Output), 0755); err != nil {
		return summary, err
	}
	if err = os.Mkdir(cfg.Output, 0755); err != nil {
		return summary, fmt.Errorf("create output (must not exist): %w", err)
	}
	var random [8]byte
	if _, err = rand.Read(random[:]); err != nil {
		return summary, err
	}
	tag := binary.BigEndian.Uint64(random[:])
	runID := fmt.Sprintf("%016x", tag)
	manifest := map[string]any{"config": cfg, "run_id": runID, "created_at": time.Now().UTC(), "go_version": runtime.Version(), "goos": runtime.GOOS, "goarch": runtime.GOARCH, "cpus": runtime.NumCPU()}
	if build, ok := debug.ReadBuildInfo(); ok {
		manifest["build"] = build
	}
	if err = writeJSON(filepath.Join(cfg.Output, "config.json"), manifest); err != nil {
		return summary, err
	}
	stats, err := newCollector(cfg.Output, cfg.Interval)
	if err != nil {
		return summary, err
	}
	stats.start = time.Now()
	status := "failed"
	defer func() {
		var saveErr error
		summary, saveErr = stats.close(cfg.Output, cfg.Duration, cfg.Subscribers, status, err)
		err = errors.Join(err, saveErr)
	}()
	var publishers, subscribers []*client.Client
	defer func() {
		for _, c := range append(publishers, subscribers...) {
			c.Close()
		}
	}()
	setupCtx, cancelSetup := context.WithTimeout(ctx, cfg.SetupTimeout)
	defer cancelSetup()
	clientCtx, cancelClients := context.WithCancel(ctx)
	defer cancelClients()
	stopSetupAbort := context.AfterFunc(setupCtx, cancelClients)
	defer stopSetupAbort()
	for _, kind := range []string{"pub", "sub"} {
		count := cfg.Publishers
		if kind == "sub" {
			count = cfg.Subscribers
		}
		for i := 0; i < count; i++ {
			c := client.New(fmt.Sprintf("load-%s-%s-%d", runID, kind, i), cfg.Seeds)
			c.Timeout = cfg.Timeout
			if e := c.Connect(clientCtx); e != nil {
				c.Close()
				return summary, fmt.Errorf("connect %s %d: %w", kind, i, e)
			}
			if kind == "pub" {
				publishers = append(publishers, c)
			} else {
				subscribers = append(subscribers, c)
			}
			if e := waitCondition(setupCtx, func() bool { return len(c.MetadataCursors()) == 3 }); e != nil {
				return summary, fmt.Errorf("discover three brokers: %w", e)
			}
		}
	}
	var topics []string
	for i := 0; i < cfg.Topics; i++ {
		key, e := publishers[0].CreateTopic(setupCtx, fmt.Sprintf("load-%s-%d", runID, i))
		if e != nil {
			return summary, fmt.Errorf("create topic %d (ID %q): %w", i, key, e)
		}
		topics = append(topics, key)
	}
	for _, c := range subscribers {
		for _, topic := range topics {
			if e := waitCondition(setupCtx, func() bool { _, e := c.Resolve(topic); return e == nil }); e != nil {
				return summary, e
			}
			if e := c.Subscribe(setupCtx, topic); e != nil {
				return summary, e
			}
		}
	}
	for _, c := range publishers {
		if e := waitCondition(setupCtx, func() bool {
			for _, key := range topics {
				if _, e := c.Resolve(key); e != nil {
					return false
				}
			}
			return true
		}); e != nil {
			return summary, e
		}
	}
	stopSetupAbort()
	if err = setupCtx.Err(); err != nil {
		return summary, err
	}
	// Drain receives in parallel before warmup so subscriber buffers are exercised.
	receiveCtx, cancelReceive := context.WithCancel(ctx)
	var receivers sync.WaitGroup
	defer func() { cancelReceive(); receivers.Wait() }()
	for index, c := range subscribers {
		receivers.Add(1)
		go func(index int, c *client.Client) {
			defer receivers.Done()
			for {
				msg, e := c.Receive(receiveCtx)
				if e != nil {
					if receiveCtx.Err() == nil && ctx.Err() == nil {
						stats.mu.Lock()
						stats.err = errors.Join(stats.err, fmt.Errorf("subscriber %d receiver stopped: %w", index, e))
						stats.mu.Unlock()
					}
					return
				}
				data := []byte(msg.Payload)
				if len(data) < headerSize || string(data[:4]) != "DASH" || binary.BigEndian.Uint64(data[4:12]) != tag {
					continue
				}
				stats.receive(binary.BigEndian.Uint64(data[16:24]), int(binary.BigEndian.Uint32(data[12:16])), index, msg.LogicalID, time.Now())
			}
		}(index, c)
	}
	if cfg.Warmup > 0 {
		if e := phase(ctx, cfg, publishers, topics, tag^1, time.Now(), cfg.Warmup, nil); e != nil {
			return summary, e
		}
	}
	start := time.Now().Add(250 * time.Millisecond)
	stats.mu.Lock()
	stats.start = start
	stats.mu.Unlock()
	ready := map[string]any{"run_id": runID, "measurement_start_unix_ns": start.UnixNano(), "topics": topics, "initial_routes": publishers[0].Routes()}
	temp := filepath.Join(cfg.Output, ".ready.json")
	if err = writeJSON(temp, ready); err != nil {
		return summary, err
	}
	if err = os.Rename(temp, filepath.Join(cfg.Output, "ready.json")); err != nil {
		return summary, err
	}
	if err = phase(ctx, cfg, publishers, topics, tag, start, cfg.Duration, stats); err != nil {
		status = "interrupted"
		return summary, err
	}
	if err = waitUntil(ctx, time.Now().Add(cfg.Drain)); err != nil {
		status = "interrupted"
		return summary, err
	}
	status = "complete"
	return summary, nil
}
