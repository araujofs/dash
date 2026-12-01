// Load generates a paced workload and exports raw measurements and summaries.
package main

import (
	"context"
	"dash/internal/loadtest"
	"dash/internal/localcluster"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func run(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("load", flag.ContinueOnError)
	var c loadtest.Config
	seeds := f.String("seeds", localcluster.DefaultSeeds, "comma-separated TCP seeds")
	f.DurationVar(&c.Duration, "duration", 30*time.Second, "measurement duration")
	f.DurationVar(&c.Warmup, "warmup", 3*time.Second, "unmeasured warmup")
	f.DurationVar(&c.Drain, "drain", 2*time.Second, "wait for late deliveries after sending")
	f.DurationVar(&c.Interval, "sample-interval", time.Second, "timeseries bucket width")
	f.DurationVar(&c.Timeout, "timeout", 2*time.Second, "client control request timeout")
	f.DurationVar(&c.SetupTimeout, "setup-timeout", 30*time.Second, "setup/discovery deadline")
	f.DurationVar(&c.MaxLag, "max-lag", 100*time.Millisecond, "drop jobs later than this schedule lag (0 disables)")
	f.IntVar(&c.Rate, "rate", 100, "total target messages/second across publishers")
	f.IntVar(&c.Publishers, "publishers", 1, "publisher clients")
	f.IntVar(&c.Subscribers, "subscribers", 1, "subscribers, each subscribing to all topics")
	f.IntVar(&c.Topics, "topics", 3, "topics created for this run")
	f.IntVar(&c.PayloadBytes, "payload-bytes", 256, "total payload bytes including 32-byte measurement header")
	f.IntVar(&c.Queue, "queue", 0, "pending scheduled messages per publisher (0 = no backlog)")
	f.StringVar(&c.Output, "out", "", "new output directory (required)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments")
	}
	var err error
	c.Seeds, err = localcluster.Seeds(*seeds)
	if err != nil {
		return err
	}
	summary, err := loadtest.Run(ctx, c)
	if e := json.NewEncoder(os.Stdout).Encode(summary); e != nil {
		return errors.Join(err, e)
	}
	return err
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "load:", err)
		os.Exit(1)
	}
}
