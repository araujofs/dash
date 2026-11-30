// Package localcluster defines the fixed three-broker loopback deployment.
package localcluster

import (
	"dash/server"
	"fmt"
	"strings"
)

const DefaultSeeds = "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003"

func Broker(id int) (int, server.RPCConfig, error) {
	if id < 1 || id > 3 {
		return 0, server.RPCConfig{}, fmt.Errorf("id must be 1, 2 or 3")
	}
	config := server.RPCConfig{ListenAddr: fmt.Sprintf("127.0.0.1:%d", 9000+id)}
	for peer := 1; peer <= 3; peer++ {
		if peer != id {
			config.Peers = append(config.Peers, server.PeerConfig{ID: uint16(peer), RPCAddr: fmt.Sprintf("127.0.0.1:%d", 9000+peer)})
		}
	}
	return 8000 + id, config, nil
}
func Seeds(value string) ([]string, error) {
	var result []string
	for _, address := range strings.Split(value, ",") {
		address = strings.TrimSpace(address)
		if address != "" {
			result = append(result, address)
		}
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("at least one seed is required")
	}
	return result, nil
}
