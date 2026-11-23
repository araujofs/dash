package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func persistentTestServer(t *testing.T, id uint16, port int, dir string) *Server {
	t.Helper()
	s, err := NewPersistentServer(id, port, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestPersistentCatalogRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s := persistentTestServer(t, 1, 0, dir)
	owner := &Client{Name: "owner"}
	for _, name := range []string{"keep", "delete"} {
		if err := s.AddTopic(name, owner); err != nil {
			t.Fatal(err)
		}
	}
	kept, deleted := s.Topics["keep"].metadata(), s.Topics["delete"].metadata()
	if err := s.RemoveTopic("delete", owner); err != nil {
		t.Fatal(err)
	}
	foreign := TopicMetadata{ID: 8, LogicalID: "foreign", Name: "remote", HomeBrokerID: 2, OwnerName: "other"}
	if err := s.rememberMetadata(BrokerMetadata{KnownTopics: []TopicMetadata{foreign}}); err != nil {
		t.Fatal(err)
	}
	oldGeneration := s.metadata.Cursor().Generation
	if _, err := NewPersistentServer(1, 0, dir); err == nil {
		t.Fatal("shared data directory accepted")
	}
	s.Close()
	if _, err := NewPersistentServer(2, 0, dir); err == nil {
		t.Fatal("wrong broker identity accepted")
	}
	restored := persistentTestServer(t, 1, 0, dir)
	if restored.metadata.Cursor().Generation == oldGeneration {
		t.Fatal("restart reused a journal generation")
	}
	if len(restored.Topics) != 1 || restored.Topics["keep"].metadata() != kept {
		t.Fatalf("hosting not restored: %+v", restored.Topics)
	}
	if restored.Topics["keep"].Owner != nil || len(restored.Clients) != 0 {
		t.Fatal("session was persisted")
	}
	state, _ := restored.metadata.Snapshot()
	if !slices.Contains(state.KnownTopics, foreign) || !slices.Contains(state.RemovedTopics, deleted) {
		t.Fatal("directory or tombstones lost")
	}
	if err := restored.RemoveTopic("keep", &Client{Name: owner.Name}); err != nil {
		t.Fatal("ownership did not survive restart:", err)
	}
}

func TestCatalogFailurePreservesVisibleState(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "broker")
	s := persistentTestServer(t, 1, 0, dir)
	owner := &Client{Name: "owner"}
	if err := s.AddTopic("existing", owner); err != nil {
		t.Fatal(err)
	}
	before := s.metadata.Cursor()
	// Simulate loss of access to the directory before the temporary file write.
	if err := os.Rename(dir, dir+"-offline"); err != nil {
		t.Fatal(err)
	}
	if err := s.AddTopic("uncommitted", owner); err == nil {
		t.Fatal("creation was acknowledged without storage")
	}
	if err := s.RemoveTopic("existing", owner); err == nil {
		t.Fatal("deletion was acknowledged without storage")
	}
	if s.metadata.Cursor() != before || len(s.Topics) != 1 || s.Topics["existing"] == nil {
		t.Fatal("failed commit changed visible metadata")
	}
	if err := os.Rename(dir+"-offline", dir); err != nil {
		t.Fatal(err)
	}
	s.Close()
	// An interrupted temporary file must never replace the last committed state.
	if err := os.WriteFile(filepath.Join(dir, ".catalog-interrupted"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	restored := persistentTestServer(t, 1, 0, dir)
	if len(restored.Topics) != 1 || restored.Topics["existing"] == nil {
		t.Fatal("last committed checkpoint lost")
	}
}

func TestCatalogRejectsCorruption(t *testing.T) {
	for _, data := range []string{
		`{}`,
		`null`,
		`{"version":`,
		`{"version":99,"broker_id":1}`,
		`{"version":1,"broker_id":1,"topics":[{"ID":1,"LogicalID":"missing"}]}`,
	} {
		dir := t.TempDir()
		path := filepath.Join(dir, "catalog.json")
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewPersistentServer(1, 0, dir); err == nil {
			t.Fatal("corrupt catalog accepted")
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != data {
			t.Fatal("corrupt catalog was silently overwritten")
		}
	}
}

func TestRestorePreservesCollidingIndexNames(t *testing.T) {
	dir := t.TempDir()
	state := catalogState{Version: 1, BrokerID: 1, Topics: []TopicMetadata{
		{ID: 1, LogicalID: "a", Name: "same", HomeBrokerID: 1},
		{ID: 2, LogicalID: "b", Name: "same@c", HomeBrokerID: 1},
		{ID: 3, LogicalID: "c", Name: "same", HomeBrokerID: 2},
	}}
	state.Known = slices.Clone(state.Topics)
	data, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "catalog.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	s := persistentTestServer(t, 1, 0, dir)
	if len(s.Topics) != 3 || len(s.topicsByID) != 3 || len(s.topicsByLogical) != 3 {
		t.Fatal("restoring a generated alias overwrote a user topic")
	}
	if err := s.AddTopic("", &Client{Name: "owner"}); err == nil {
		t.Fatal("accepted a topic that could not be restored")
	}
}

func TestReplicaAcknowledgesOnlyDurableFacts(t *testing.T) {
	s := persistentTestServer(t, 2, 0, t.TempDir())
	replica := NewMetadataReplica(1)
	replica.beforeInstall = s.rememberMetadata
	topic := TopicMetadata{ID: 1, Name: "orders", LogicalID: "key", HomeBrokerID: 1, OwnerName: "owner"}
	cursor := MetadataCursor{Origin: 1, Generation: "original", Revision: 1}
	if err := replica.InstallSnapshot(BrokerMetadata{ID: 1, KnownTopics: []TopicMetadata{topic}}, cursor); err != nil {
		t.Fatal(err)
	}
	s.metadata.disk.fault = errors.New("simulated disk failure")
	chunk := MetadataChunk{Generation: cursor.Generation, After: 1, Through: 2, Done: true,
		Data: encodeMetadata([]MetadataEvent{{Revision: 2, Kind: TopicDeleted, Topic: topic}})}
	if _, err := replica.Apply(chunk); err == nil {
		t.Fatal("failed disk commit was acknowledged")
	}
	if replica.Cursor() != cursor {
		t.Fatal("replica cursor advanced before durability")
	}
	state, _ := s.metadata.Snapshot()
	if len(state.RemovedTopics) != 0 {
		t.Fatal("failed deletion became visible")
	}
	// Test recovery of the same complete fragment after storage becomes writable.
	s.metadata.disk.fault = nil
	ack, err := replica.Apply(chunk)
	if err != nil || ack.Cursor.Revision != 2 {
		t.Fatalf("retry failed: %+v %v", ack, err)
	}
	s.Close()
	restored := persistentTestServer(t, 2, 0, s.metadata.disk.dir)
	state, _ = restored.metadata.Snapshot()
	if !slices.Contains(state.RemovedTopics, topic) {
		t.Fatal("acknowledged remote tombstone was not durable")
	}
}

func TestPersistentCrashHelper(t *testing.T) {
	dir := os.Getenv("DASH_CRASH_TEST_DIR")
	if dir == "" {
		return
	}
	s, err := NewPersistentServer(1, 0, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AddTopic("survives-kill", &Client{Name: "owner"}); err != nil {
		t.Fatal(err)
	}
	fmt.Println("committed")
	<-time.After(time.Hour) // Parent kills the process; Close is never called.
}

func TestCatalogSurvivesProcessKill(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPersistentCrashHelper$")
	cmd.Env = append(os.Environ(), "DASH_CRASH_TEST_DIR="+dir)
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill() })
	scanner := bufio.NewScanner(output)
	if !scanner.Scan() || scanner.Text() != "committed" {
		cmd.Process.Kill()
		cmd.Wait()
		t.Fatal("child did not commit its catalog")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	cmd.Wait()
	restored := persistentTestServer(t, 1, 0, dir)
	if topic := restored.Topics["survives-kill"]; topic == nil || topic.OwnerName != "owner" {
		t.Fatal("acknowledged catalog did not survive process kill")
	}
}
