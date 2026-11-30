package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"
)

// A checkpoint stores facts and hosting claims, never sockets or old addresses.
// Generations/journals are deliberately rebuilt on each process restart.
type catalogState struct {
	Version  int             `json:"version"`
	BrokerID uint16          `json:"broker_id"`
	Topics   []TopicMetadata `json:"topics"`
	Known    []TopicMetadata `json:"known"`
	Removed  []TopicMetadata `json:"removed"`
}

type catalogDisk struct {
	dir    string
	lock   *os.File
	closed bool
	fault  error // A failed commit requires reopening/recovery before further writes.
}

func openCatalog(dir string, id uint16) (*catalogDisk, catalogState, error) {
	state := catalogState{Version: 1, BrokerID: id}
	if dir == "" {
		return nil, state, fmt.Errorf("data directory is required")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, state, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "catalog.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, state, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, state, fmt.Errorf("data directory is already in use: %w", err)
	}
	d := &catalogDisk{dir: dir, lock: lock}
	data, err := os.ReadFile(filepath.Join(dir, "catalog.json"))
	if errors.Is(err, os.ErrNotExist) {
		err = d.save(state)
	} else if err == nil {
		state = catalogState{}
		err = json.Unmarshal(data, &state)
		if err == nil {
			err = validateCatalog(state, id)
		}
	}
	if err != nil {
		d.close()
		return nil, state, fmt.Errorf("load catalog: %w", err)
	}
	return d, state, nil
}

func validateCatalog(state catalogState, id uint16) error {
	if state.Version != 1 || state.BrokerID != id {
		return fmt.Errorf("unsupported catalog version or broker identity")
	}
	known := make(map[string]TopicMetadata)
	for _, t := range state.Known {
		if t.LogicalID == "" || t.HomeBrokerID == 0 || t.Name == "" {
			return fmt.Errorf("invalid known topic")
		}
		if _, ok := known[t.LogicalID]; ok {
			return fmt.Errorf("duplicate logical ID")
		}
		known[t.LogicalID] = t
	}
	ids, logical := make(map[uint16]bool), make(map[string]bool)
	for _, t := range state.Topics {
		k, ok := known[t.LogicalID]
		if !ok || t.ID == 0 || ids[t.ID] || logical[t.LogicalID] || k.Name != t.Name || k.HomeBrokerID != t.HomeBrokerID || k.OwnerName != t.OwnerName {
			return fmt.Errorf("invalid hosting claim")
		}
		ids[t.ID], logical[t.LogicalID] = true, true
	}
	removed := make(map[string]bool)
	for _, t := range state.Removed {
		if t.LogicalID == "" || t.HomeBrokerID == 0 || removed[t.LogicalID] {
			return fmt.Errorf("invalid tombstone")
		}
		removed[t.LogicalID] = true
	}
	return nil
}

// Commit by syncing a temporary file, renaming it, then syncing the directory.
// Any failure is reported; after an ambiguous rename/fsync failure no later
// mutation may overwrite the possibly committed state before recovery.
func (d *catalogDisk) save(state catalogState) (err error) {
	if d.closed {
		return fmt.Errorf("catalog is closed")
	}
	if d.fault != nil {
		return fmt.Errorf("catalog requires recovery: %w", d.fault)
	}
	defer func() {
		if err != nil {
			d.fault = err
		}
	}()
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(d.dir, ".catalog-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err = f.Write(data); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(d.dir, "catalog.json")); err != nil {
		return err
	}
	directory, err := os.Open(d.dir)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func (d *catalogDisk) close() error {
	if d.closed {
		return nil
	}
	d.closed = true
	return d.lock.Close()
}

// Called with MetadataStore.mu held, before changing any visible state.
func (s *MetadataStore) saveMutationLocked(upsert *TopicMetadata, drop uint16, known, removed []TopicMetadata) error {
	if s.disk == nil {
		return nil
	}
	state := catalogState{Version: 1, BrokerID: s.broker.ID}
	for _, t := range s.topics {
		if t.ID != drop && (upsert == nil || t.ID != upsert.ID) {
			state.Topics = append(state.Topics, t)
		}
	}
	if upsert != nil {
		state.Topics = append(state.Topics, *upsert)
	}
	k, r := make(map[string]TopicMetadata), make(map[string]TopicMetadata)
	for id, t := range s.known {
		k[id] = t
	}
	for id, t := range s.removed {
		r[id] = t
	}
	for _, t := range known {
		k[t.LogicalID] = t
	}
	for _, t := range removed {
		r[t.LogicalID] = t
	}
	for _, t := range k {
		state.Known = append(state.Known, t)
	}
	for _, t := range r {
		state.Removed = append(state.Removed, t)
	}
	less := func(a, b TopicMetadata) int {
		if a.LogicalID < b.LogicalID {
			return -1
		}
		if a.LogicalID > b.LogicalID {
			return 1
		}
		return 0
	}
	slices.SortFunc(state.Topics, less)
	slices.SortFunc(state.Known, less)
	slices.SortFunc(state.Removed, less)
	if err := validateCatalog(state, s.broker.ID); err != nil {
		return err
	}
	return s.disk.save(state)
}

// NewPersistentServer opens one exclusive data directory per broker. Empty
// directories create a fresh cluster; invalid existing files fail startup.
func NewPersistentServer(id uint16, tcpPort int, dataDir string) (*Server, error) {
	if id == 0 {
		return nil, fmt.Errorf("broker ID must be nonzero")
	}
	disk, state, err := openCatalog(dataDir, id)
	if err != nil {
		return nil, err
	}
	s, err := NewServer(id, tcpPort)
	if err != nil {
		disk.close()
		return nil, err
	}
	store := s.metadataLocked()
	store.Remember(state.Known, state.Removed)
	removed := make(map[string]bool)
	for _, t := range state.Removed {
		removed[t.LogicalID] = true
	}
	for _, t := range state.Topics {
		if removed[t.LogicalID] {
			continue
		}
		topic := newTopic(t.ID, t.Name, nil)
		topic.LogicalID, topic.HomeBrokerID, topic.OwnerName = t.LogicalID, t.HomeBrokerID, t.OwnerName
		topic.indexName = s.topicIndexLocked(t.Name, t.LogicalID)
		s.Topics[topic.indexName], s.topicsByID[t.ID], s.topicsByLogical[t.LogicalID] = topic, topic, topic
		s.TopicSeq.usedIDs[t.ID] = struct{}{}
		store.UpsertTopic(t)
	}
	store.disk = disk
	return s, nil
}
