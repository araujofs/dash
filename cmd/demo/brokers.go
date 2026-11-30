package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"dash/server"
)

const brokerCount = 3

type brokerConfig struct {
	ID      uint16
	TCPPort int
	DataDir string
	RPC     server.RPCConfig
}

func (config brokerConfig) tcpAddress() string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(config.TCPPort))
}

func demoBrokerConfigs(dataDir string) ([]brokerConfig, error) {
	var listeners []*net.TCPListener
	defer func() {
		for _, listener := range listeners {
			listener.Close()
		}
	}()
	// Keep the ports reserved until the complete set has been chosen.
	for range 2 * brokerCount {
		listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			return nil, fmt.Errorf("escolher portas locais: %w", err)
		}
		listeners = append(listeners, listener)
	}

	configs := make([]brokerConfig, brokerCount)
	for i := range configs {
		id := uint16(i + 1)
		configs[i] = brokerConfig{
			ID:      id,
			TCPPort: listeners[i].Addr().(*net.TCPAddr).Port,
			DataDir: filepath.Join(dataDir, fmt.Sprintf("broker-%d", id)),
			RPC: server.RPCConfig{
				ListenAddr:       listeners[brokerCount+i].Addr().String(),
				SyncInterval:     100 * time.Millisecond,
				Timeout:          300 * time.Millisecond,
				FailoverAfter:    600 * time.Millisecond,
				FailoverInterval: 100 * time.Millisecond,
			},
		}
	}
	for i, config := range configs {
		for _, peer := range configs {
			if config.ID != peer.ID {
				configs[i].RPC.Peers = append(configs[i].RPC.Peers, server.PeerConfig{ID: peer.ID, RPCAddr: peer.RPC.ListenAddr})
			}
		}
	}
	return configs, nil
}

func startBroker(ctx context.Context, executable string, config brokerConfig) (*exec.Cmd, error) {
	data, err := json.Marshal(config)
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, executable, "broker")
	cmd.Stdin = bytes.NewReader(data)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 2 * time.Second
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("iniciar broker %d: %w", config.ID, err)
	}
	return cmd, nil
}

func runBroker(ctx context.Context) error {
	var config brokerConfig
	if err := json.NewDecoder(os.Stdin).Decode(&config); err != nil {
		return fmt.Errorf("ler configuração do broker: %w", err)
	}
	broker, err := server.NewPersistentServer(config.ID, config.TCPPort, config.DataDir)
	if err != nil {
		return fmt.Errorf("abrir broker %d: %w", config.ID, err)
	}
	fmt.Printf("Broker %d (PID %d) | TCP %s | RPC %s\n", config.ID, os.Getpid(), config.tcpAddress(), config.RPC.ListenAddr)
	if err := broker.Run(ctx, config.RPC); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("broker %d: %w", config.ID, err)
	}
	return nil
}

func brokerListening(ctx context.Context, config brokerConfig) bool {
	dialer := net.Dialer{Timeout: 60 * time.Millisecond}
	for _, address := range []string{config.tcpAddress(), config.RPC.ListenAddr} {
		conn, err := dialer.DialContext(ctx, "tcp", address)
		if err != nil {
			return false
		}
		conn.Close()
	}
	return true
}
