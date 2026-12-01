// Broker runs one member of the fixed local cluster.
package main

import (
	"context"
	"dash/internal/localcluster"
	"dash/server"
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
	flags := flag.NewFlagSet("broker", flag.ContinueOnError)
	id := flags.Int("id", 0, "broker ID: 1, 2 or 3 (required)")
	data := flags.String("data-dir", "", "persistent directory (default data/broker-ID)")
	syncInterval := flags.Duration("sync-interval", 5*time.Second, "RPC reconciliation interval")
	failover := flags.Duration("failover-after", 0, "failure tolerance (0 = 3 * sync-interval)")
	timeout := flags.Duration("timeout", 2*time.Second, "RPC call timeout")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", flags.Args())
	}
	port, config, err := localcluster.Broker(*id)
	if err != nil {
		return err
	}
	if *syncInterval <= 0 || *timeout <= 0 || *failover < 0 {
		return fmt.Errorf("invalid timing configuration")
	}
	if *data == "" {
		*data = fmt.Sprintf("data/broker-%d", *id)
	}
	config.SyncInterval, config.FailoverAfter, config.Timeout = *syncInterval, *failover, *timeout
	broker, err := server.NewPersistentServer(uint16(*id), port, *data)
	if err != nil {
		return err
	}
	defer broker.Close()
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"event": "starting", "id": *id, "tcp": broker.TcpAddr.String(), "rpc": config.ListenAddr, "data_dir": *data, "time": time.Now().UTC()}); err != nil {
		return err
	}
	err = broker.Run(ctx, config)
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil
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
		fmt.Fprintln(os.Stderr, "broker:", err)
		os.Exit(1)
	}
}
