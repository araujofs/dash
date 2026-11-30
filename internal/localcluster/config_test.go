package localcluster

import "testing"

func TestFixedClusterIsReciprocal(t *testing.T) {
	for id := 1; id <= 3; id++ {
		port, cfg, err := Broker(id)
		if err != nil || port != 8000+id || len(cfg.Peers) != 2 {
			t.Fatalf("broker %d: %v", id, err)
		}
		seen := map[uint16]bool{uint16(id): true}
		for _, peer := range cfg.Peers {
			if seen[peer.ID] || peer.ID < 1 || peer.ID > 3 {
				t.Fatalf("invalid peer: %+v", peer)
			}
			seen[peer.ID] = true
		}
	}
	if _, _, err := Broker(4); err == nil {
		t.Fatal("accepted unsupported topology")
	}
}
