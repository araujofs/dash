package loadtest

import (
	"errors"
	"testing"
	"time"
)

func TestFanoutLossDuplicatesAndOrdering(t *testing.T) {
	dir := t.TempDir()
	c, err := newCollector(dir, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.start = time.Now().Add(-time.Second)
	at := c.start
	for _, id := range []uint64{0, 1, 2} {
		c.offer(at)
		c.begin(id, 0, "topic", at, at)
	}
	c.finish(0, at.Add(time.Millisecond), nil)
	c.finish(1, at.Add(time.Millisecond), nil)
	c.finish(2, at.Add(time.Millisecond), errors.New("local failure"))
	c.receive(1, 0, 0, "topic", at.Add(2*time.Millisecond))
	c.receive(0, 0, 0, "topic", at.Add(3*time.Millisecond)) // reordered
	c.receive(0, 0, 0, "topic", at.Add(4*time.Millisecond)) // duplicate
	c.receive(0, 0, 1, "topic", at.Add(5*time.Millisecond))
	c.receive(2, 0, 1, "topic", at.Add(6*time.Millisecond)) // API error: excluded from success metrics
	c.receive(999, 0, 0, "topic", at)
	c.offer(at)
	c.drop(at)
	s, err := c.close(dir, time.Second, 2, "complete", nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.Expected != 4 || s.Delivered != 3 || s.Lost != 1 || s.LossPercent != 25 || s.PublishErrors != 1 || s.Duplicates != 1 || s.Reordered != 1 || s.Invalid != 1 || s.GeneratorDropped != 1 || s.Offered != 4 {
		t.Fatalf("wrong accounting: %+v", s)
	}
	if s.Latency.Count != 3 || s.Latency.P50 != 3 || s.Latency.P95 != 5 {
		t.Fatalf("wrong distribution: %+v", s.Latency)
	}
}

func TestMissedScheduleIsGeneratorDrop(t *testing.T) {
	dir := t.TempDir()
	c, err := newCollector(dir, 250*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	c.start = time.Now().Add(-time.Second)
	c.missed(c.start, 7, 100, 100)
	s, err := c.close(dir, time.Second, 1, "complete", nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.Offered != 93 || s.GeneratorDropped != 93 || s.Attempted != 0 || s.Lost != 0 {
		t.Fatalf("wrong missed schedule accounting: %+v", s)
	}
}

func TestDistributionEmptyAndNearestRank(t *testing.T) {
	if distribution(nil).Count != 0 {
		t.Fatal("empty sample")
	}
	d := distribution([]float64{100, 1, 2, 3})
	if d.P50 != 2 || d.P95 != 100 || d.Mean != 26.5 {
		t.Fatalf("%+v", d)
	}
}
