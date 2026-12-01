// Client is a persistent interactive/session-oriented console for dash/client.
package main

import (
	"bufio"
	"context"
	dashclient "dash/client"
	"dash/consts"
	"dash/internal/localcluster"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

type output struct {
	mu      sync.Mutex
	encoder *json.Encoder
}

func (o *output) write(event string, value any, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	record := map[string]any{"event": event, "time": time.Now().UTC()}
	if value != nil {
		record["data"] = value
	}
	if err != nil {
		record["error"] = err.Error()
	}
	_ = o.encoder.Encode(record)
}

func execute(ctx context.Context, c *dashclient.Client, line string, o *output) (bool, error) {
	line = strings.TrimSpace(line)
	if line == "" || strings.HasPrefix(line, "#") {
		return false, nil
	}
	fields := strings.SplitN(line, " ", 2)
	command := fields[0]
	arg := ""
	if len(fields) > 1 {
		arg = strings.TrimSpace(fields[1])
	}
	var value any
	var err error
	switch command {
	case "quit", "exit":
		return true, nil
	case "help":
		value = "create NAME | sub TOPIC | unsub TOPIC | pub TOPIC TEXT | del TOPIC | routes | cursors | ready TOPIC | recover | wait DURATION | quit"
	case "create":
		if arg == "" {
			err = fmt.Errorf("usage: create NAME")
		} else {
			value, err = c.CreateTopic(ctx, arg)
		}
	case "sub", "unsub", "del", "ready":
		if arg == "" {
			err = fmt.Errorf("%s requires a topic name or LogicalID", command)
			break
		}
		switch command {
		case "sub":
			err = c.Subscribe(ctx, arg)
		case "unsub":
			err = c.Unsubscribe(ctx, arg)
		case "del":
			err = c.DeleteTopic(ctx, arg)
		case "ready":
			value = c.SubscriptionReady(arg)
		}
	case "pub":
		parts := strings.SplitN(arg, " ", 2)
		if len(parts) != 2 {
			err = fmt.Errorf("usage: pub TOPIC TEXT")
		} else if len(parts[1]) > consts.MAX_DATA_PAYLOAD_SIZE {
			err = fmt.Errorf("payload exceeds %d bytes", consts.MAX_DATA_PAYLOAD_SIZE)
		} else {
			err = c.Publish(ctx, parts[0], parts[1])
		}
	case "routes":
		value = c.Routes()
	case "cursors":
		value = c.MetadataCursors()
	case "recover":
		err = c.Recover(ctx)
	case "wait":
		var d time.Duration
		d, err = time.ParseDuration(arg)
		if err == nil {
			if d < 0 {
				err = fmt.Errorf("duration must be nonnegative")
			} else {
				timer := time.NewTimer(d)
				select {
				case <-ctx.Done():
					err = ctx.Err()
				case <-timer.C:
				}
				timer.Stop()
			}
		}
	default:
		err = fmt.Errorf("unknown command %q; use help", command)
	}
	o.write(command, value, err)
	return false, err
}
func run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	flags := flag.NewFlagSet("client", flag.ContinueOnError)
	name := flags.String("name", fmt.Sprintf("client-%d", os.Getpid()), "unique client name")
	seedText := flags.String("seeds", localcluster.DefaultSeeds, "comma-separated TCP seeds")
	timeout := flags.Duration("timeout", 2*time.Second, "control request timeout")
	receive := flags.Bool("receive", true, "print incoming publications asynchronously")
	command := flags.String("command", "", "execute one command and exit; default reads stdin")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments")
	}
	seeds, err := localcluster.Seeds(*seedText)
	if err != nil {
		return err
	}
	if *name == "" || len(*name) > consts.MAX_CLIENT_NAME_SIZE || *timeout <= 0 {
		return fmt.Errorf("invalid name or timeout")
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	c := dashclient.New(*name, seeds)
	c.Timeout = *timeout
	if err := c.Connect(runCtx); err != nil {
		return err
	}
	defer c.Close()
	o := &output{encoder: json.NewEncoder(out)}
	o.write("connected", map[string]any{"name": *name, "cursors": c.MetadataCursors()}, nil)
	var workers sync.WaitGroup
	defer func() { cancel(); c.Close(); workers.Wait() }()
	if *receive {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				msg, err := c.Receive(runCtx)
				if err != nil {
					if runCtx.Err() == nil {
						o.write("receive", nil, err)
					}
					return
				}
				o.write("message", msg, nil)
			}
		}()
	}
	if *command != "" {
		_, err := execute(runCtx, c, *command, o)
		return err
	}
	lines := make(chan string)
	scanDone := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(in)
		scanner.Buffer(make([]byte, 4096), 64*1024)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-runCtx.Done():
				return
			}
		}
		scanDone <- scanner.Err()
		close(lines)
	}()
	for {
		select {
		case <-runCtx.Done():
			return nil
		case line, ok := <-lines:
			if !ok {
				return <-scanDone
			}
			quit, _ := execute(runCtx, c, line, o)
			if quit {
				return nil
			}
		}
	}
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
}
