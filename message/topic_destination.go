package message

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
)

// TopicDestination is shared by brokers and clients for the same candidate set.
func TopicDestination(logicalID string, home uint16, available []uint16) uint16 {
	if slices.Contains(available, home) {
		return home
	}
	var winner uint16
	var best [32]byte
	for _, id := range available {
		if id == 0 {
			continue
		}
		score := sha256.Sum256([]byte(fmt.Sprintf("%s/%d", logicalID, id)))
		if winner == 0 || strings.Compare(string(score[:]), string(best[:])) > 0 || score == best && id < winner {
			winner, best = id, score
		}
	}
	return winner
}
