package loadtest

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"
)

type Distribution struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

func distribution(values []float64) Distribution {
	d := Distribution{Count: len(values)}
	if len(values) == 0 {
		return d
	}
	values = slices.Clone(values)
	slices.Sort(values)
	for _, v := range values {
		d.Mean += v
	}
	d.Mean /= float64(len(values))
	q := func(p float64) float64 { return values[max(0, int(math.Ceil(p*float64(len(values))))-1)] }
	d.P50, d.P95, d.P99, d.Max = q(.5), q(.95), q(.99), values[len(values)-1]
	return d
}

type publication struct {
	start     time.Time
	scheduled time.Time
	topic     string
	publisher int
	success   bool
	latencies map[int]float64
}
type bucket struct {
	offered, dropped, attempted, sent, errors, delivered, duplicates, reordered int64
	latencies                                                                   []float64
}
type Summary struct {
	Status           string       `json:"status"`
	Error            string       `json:"error,omitempty"`
	DurationSeconds  float64      `json:"measurement_seconds"`
	ObservedSeconds  float64      `json:"observed_seconds"`
	Offered          int64        `json:"offered"`
	GeneratorDropped int64        `json:"generator_dropped"`
	Attempted        int64        `json:"attempted"`
	Sent             int64        `json:"publish_success"`
	PublishErrors    int64        `json:"publish_errors"`
	Expected         int64        `json:"expected_deliveries"`
	Delivered        int64        `json:"unique_successful_deliveries"`
	Lost             int64        `json:"missing_deliveries_after_drain"`
	LossPercent      float64      `json:"loss_percent"`
	Duplicates       int64        `json:"duplicates"`
	Reordered        int64        `json:"reordered"`
	Invalid          int64        `json:"invalid_deliveries"`
	PublishRate      float64      `json:"publish_success_per_second"`
	DeliveryRate     float64      `json:"delivery_per_second"`
	Latency          Distribution `json:"end_to_end_latency"`
	PublishDuration  Distribution `json:"publish_call_duration"`
	ScheduleLag      Distribution `json:"schedule_lag"`
}
type collector struct {
	mu                             sync.Mutex
	start                          time.Time
	interval                       time.Duration
	publications                   map[uint64]*publication
	highest                        map[string]uint64
	buckets                        map[int]*bucket
	pubFile, deliveryFile          *os.File
	pubs, deliveries               *csv.Writer
	err                            error
	duplicates, reordered, invalid int64
	durations, lags                []float64
}

func newCollector(dir string, interval time.Duration) (*collector, error) {
	p, err := os.Create(filepath.Join(dir, "publications.csv"))
	if err != nil {
		return nil, err
	}
	d, err := os.Create(filepath.Join(dir, "deliveries.csv"))
	if err != nil {
		p.Close()
		return nil, err
	}
	c := &collector{interval: interval, publications: make(map[uint64]*publication), highest: make(map[string]uint64), buckets: make(map[int]*bucket), pubFile: p, deliveryFile: d, pubs: csv.NewWriter(p), deliveries: csv.NewWriter(d)}
	c.write(c.pubs, []string{"sequence", "publisher", "topic", "scheduled_seconds", "started_seconds", "finished_seconds", "success", "error"})
	c.write(c.deliveries, []string{"elapsed_seconds", "subscriber", "publisher", "sequence", "logical_id", "latency_ms", "duplicate", "reordered"})
	return c, nil
}
func (c *collector) write(w *csv.Writer, row []string) {
	if err := w.Write(row); err != nil && c.err == nil {
		c.err = err
	}
}
func number(v float64) string { return strconv.FormatFloat(v, 'f', 6, 64) }
func integer(v int64) string  { return strconv.FormatInt(v, 10) }
func (c *collector) bucket(t time.Time) *bucket {
	i := max(0, int(t.Sub(c.start)/c.interval))
	if c.buckets[i] == nil {
		c.buckets[i] = &bucket{}
	}
	return c.buckets[i]
}
func (c *collector) offer(at time.Time) { c.mu.Lock(); defer c.mu.Unlock(); c.bucket(at).offered++ }
func (c *collector) drop(at time.Time)  { c.mu.Lock(); defer c.mu.Unlock(); c.bucket(at).dropped++ }

// Account for scheduled work the generator could not even release by the deadline.
func (c *collector) missed(start time.Time, first, total int64, rate int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := first; i < total; {
		at := start.Add(time.Duration(float64(i) * float64(time.Second) / float64(rate)))
		bucketEnd := c.start.Add((at.Sub(c.start)/c.interval + 1) * c.interval)
		next := min(total, max(i+1, int64(math.Ceil(bucketEnd.Sub(start).Seconds()*float64(rate)))))
		b := c.bucket(at)
		b.offered += next - i
		b.dropped += next - i
		i = next
	}
}
func (c *collector) begin(id uint64, publisher int, topic string, scheduled, start time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.publications[id] = &publication{start: start, scheduled: scheduled, topic: topic, publisher: publisher, latencies: make(map[int]float64)}
	c.bucket(start).attempted++
	c.lags = append(c.lags, float64(start.Sub(scheduled))/float64(time.Millisecond))
}
func (c *collector) finish(id uint64, end time.Time, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.publications[id]
	p.success = err == nil
	if p.success {
		c.bucket(p.start).sent++
	} else {
		c.bucket(p.start).errors++
	}
	c.durations = append(c.durations, float64(end.Sub(p.start))/float64(time.Millisecond))
	text := ""
	if err != nil {
		text = err.Error()
	}
	c.write(c.pubs, []string{strconv.FormatUint(id, 10), strconv.Itoa(p.publisher), p.topic, number(p.scheduled.Sub(c.start).Seconds()), number(p.start.Sub(c.start).Seconds()), number(end.Sub(c.start).Seconds()), strconv.FormatBool(p.success), text})
}
func (c *collector) receive(id uint64, publisher, subscriber int, topic string, at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.publications[id]
	if p == nil || p.publisher != publisher || p.topic != topic {
		c.invalid++
		return
	}
	latency := float64(at.Sub(p.start)) / float64(time.Millisecond)
	_, duplicate := p.latencies[subscriber]
	key := fmt.Sprintf("%d/%d/%s", subscriber, publisher, topic)
	high, known := c.highest[key]
	reordered := !duplicate && known && id < high
	if !known || id > high {
		c.highest[key] = id
	}
	b := c.bucket(at)
	if duplicate {
		c.duplicates++
		b.duplicates++
	} else {
		p.latencies[subscriber] = latency
		b.delivered++
		b.latencies = append(b.latencies, latency)
	}
	if reordered {
		c.reordered++
		b.reordered++
	}
	c.write(c.deliveries, []string{number(at.Sub(c.start).Seconds()), strconv.Itoa(subscriber), strconv.Itoa(publisher), strconv.FormatUint(id, 10), topic, number(latency), strconv.FormatBool(duplicate), strconv.FormatBool(reordered)})
}
func (c *collector) close(dir string, duration time.Duration, subscribers int, status string, runErr error) (Summary, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	summary := Summary{Status: status, DurationSeconds: duration.Seconds(), ObservedSeconds: max(0, time.Since(c.start).Seconds()), Duplicates: c.duplicates, Reordered: c.reordered, Invalid: c.invalid, PublishDuration: distribution(c.durations), ScheduleLag: distribution(c.lags)}
	if runErr != nil {
		summary.Error = runErr.Error()
	}
	var latencies []float64
	for _, p := range c.publications {
		summary.Attempted++
		if p.success {
			summary.Sent++
			summary.Delivered += int64(len(p.latencies))
			for _, v := range p.latencies {
				latencies = append(latencies, v)
			}
		} else {
			summary.PublishErrors++
		}
	}
	for _, b := range c.buckets {
		summary.Offered += b.offered
		summary.GeneratorDropped += b.dropped
	}
	summary.Expected = summary.Sent * int64(subscribers)
	summary.Lost = summary.Expected - summary.Delivered
	if summary.Expected > 0 {
		summary.LossPercent = 100 * float64(summary.Lost) / float64(summary.Expected)
	}
	if summary.DurationSeconds > 0 {
		summary.PublishRate = float64(summary.Sent) / summary.DurationSeconds
		summary.DeliveryRate = float64(summary.Delivered) / summary.DurationSeconds
	}
	summary.Latency = distribution(latencies)
	c.pubs.Flush()
	c.deliveries.Flush()
	for _, err := range []error{c.err, c.pubs.Error(), c.deliveries.Error(), c.pubFile.Close(), c.deliveryFile.Close()} {
		if err != nil && c.err == nil {
			c.err = err
		}
	}
	f, err := os.Create(filepath.Join(dir, "timeseries.csv"))
	if err != nil {
		return summary, err
	}
	w := csv.NewWriter(f)
	c.write(w, []string{"elapsed_seconds", "offered", "generator_dropped", "attempted", "sent", "publish_errors", "delivered", "duplicates", "reordered", "latency_p95_ms"})
	for i := 0; i <= int(time.Since(c.start)/c.interval); i++ {
		b := c.buckets[i]
		if b == nil {
			b = &bucket{}
		}
		c.write(w, []string{number(float64(i) * c.interval.Seconds()), integer(b.offered), integer(b.dropped), integer(b.attempted), integer(b.sent), integer(b.errors), integer(b.delivered), integer(b.duplicates), integer(b.reordered), number(distribution(b.latencies).P95)})
	}
	w.Flush()
	if err = w.Error(); err != nil && c.err == nil {
		c.err = err
	}
	if err = f.Close(); err != nil && c.err == nil {
		c.err = err
	}
	if c.err != nil {
		summary.Status = "failed"
		summary.Error = c.err.Error()
	}
	if err = writeJSON(filepath.Join(dir, "summary.json"), summary); err != nil {
		return summary, err
	}
	return summary, c.err
}
func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0600)
}
