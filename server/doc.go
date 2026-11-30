// Package server hosts topics, client control sessions and best-effort UDP fanout.
// NewPersistentServer restores catalog state from disk; NewServer uses memory only.
// Run starts TCP, UDP and RPC services until cancellation or service failure.
// Each broker needs its own persistent directory and reciprocal peer configuration.
// Session connections, network subscriptions and publication payloads are not
// persisted. Failover favors availability without quorum and permits concurrent
// owners during partitions. See docs/BIBLIOTECA.md and DECISOES.md.
package server
