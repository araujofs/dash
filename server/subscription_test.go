package server

import "testing"

func TestTopicSubscriptions(t *testing.T) {
	s := &Server{}
	owner := &Client{Name: "owner"}
	first := &Client{Name: "first"}
	second := &Client{Name: "second"}
	for _, client := range []*Client{owner, first, second} {
		if err := s.AddClient(client); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.AddTopic("updates", owner); err != nil {
		t.Fatal(err)
	}
	topic := s.Topics["updates"]
	for _, client := range []*Client{owner, first, second} {
		if err := s.AddClientToTopic("updates", client.Name); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.AddClientToTopic("updates", first.Name); err == nil {
		t.Fatal("expected an error for a duplicate subscription")
	}
	if len(topic.Clients) != 3 {
		t.Fatal("duplicate subscription changed recipients")
	}
	if err := s.RemoveClientFromTopic("updates", first.Name); err != nil {
		t.Fatal(err)
	}
	if len(topic.Clients) != 2 || topic.Clients[0] != owner || topic.Clients[1] != second {
		t.Fatal("unsubscribe did not preserve the other recipients")
	}
	if err := s.RemoveClientFromTopic("updates", first.Name); err == nil {
		t.Fatal("expected an error for a client who is not subscribed")
	}
	if s.Clients[first.Name] != first {
		t.Fatal("unsubscribe removed the client from the server")
	}
	if err := s.AddClientToTopic("updates", first.Name); err != nil {
		t.Fatal(err)
	}
	for _, client := range []*Client{owner, first, second} {
		if err := s.RemoveClientFromTopic("updates", client.Name); err != nil {
			t.Fatal(err)
		}
	}
	if len(topic.Clients) != 0 || topic.Owner != owner || s.Topics["updates"] != topic {
		t.Fatal("unsubscribe changed topic ownership or left recipients behind")
	}
}

func TestTopicSubscriptionErrors(t *testing.T) {
	s := &Server{}
	client := &Client{Name: "client"}
	if err := s.AddClient(client); err != nil {
		t.Fatal(err)
	}
	if err := s.AddTopic("updates", client); err != nil {
		t.Fatal(err)
	}
	for _, operation := range []struct {
		name string
		fn   func(string, string) error
	}{
		{name: "subscribe", fn: s.AddClientToTopic},
		{name: "unsubscribe", fn: s.RemoveClientFromTopic},
	} {
		t.Run(operation.name, func(t *testing.T) {
			if err := operation.fn("missing", client.Name); err == nil {
				t.Fatal("expected an error for a missing topic")
			}
			if err := operation.fn("updates", "missing"); err == nil {
				t.Fatal("expected an error for a missing client")
			}
			if len(s.Topics["updates"].Clients) != 0 {
				t.Fatal("failed operation changed recipients")
			}
		})
	}
}

func TestSubscriptionByIDRejectsStaleRoute(t *testing.T) {
	s := &Server{Id: 1, TopicSeq: NewIDSequence(uint16(1))}
	client := &Client{Name: "subscriber"}
	if err := s.AddClient(client); err != nil {
		t.Fatal(err)
	}
	if err := s.AddTopic("original", client); err != nil {
		t.Fatal(err)
	}
	original := s.Topics["original"]
	if err := s.RemoveTopic("original", client); err != nil {
		t.Fatal(err)
	}
	if err := s.AddTopic("replacement", client); err != nil {
		t.Fatal(err)
	}
	replacement := s.Topics["replacement"]
	if replacement.Id != original.Id || replacement.LogicalID == original.LogicalID {
		t.Fatal("expected the replacement to reuse only the local ID")
	}

	if err := s.subscriptionByID(original.Id, original.LogicalID, client, true); err == nil || len(replacement.Clients) != 0 {
		t.Fatal("stale SUB changed the replacement topic")
	}
	for range 2 {
		if err := s.subscriptionByID(replacement.Id, replacement.LogicalID, client, true); err != nil {
			t.Fatalf("valid SUB: %v", err)
		}
	}
	if err := s.subscriptionByID(original.Id, original.LogicalID, client, false); err == nil {
		t.Fatal("stale UNSUB was accepted")
	}
	if len(replacement.Clients) != 1 || replacement.Clients[0] != client {
		t.Fatal("stale UNSUB changed the replacement topic's subscription")
	}
	for range 2 {
		if err := s.subscriptionByID(replacement.Id, replacement.LogicalID, client, false); err != nil {
			t.Fatalf("valid UNSUB: %v", err)
		}
	}
	if len(replacement.Clients) != 0 {
		t.Fatal("valid UNSUB left a subscriber on the replacement topic")
	}
}
