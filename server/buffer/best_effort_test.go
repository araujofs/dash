package buffer

import (
	"dash/consts"
	"testing"
)

// A stalled recipient cannot create an unbounded backlog. The deliberate loss
// policy retains the newest messages in FIFO order when the bounded queue fills.
func TestBestEffortSlowSubscriberRetainsNewestMessagesAfterOverflow(t *testing.T) {
	var queue Buffer[int]
	const overflow = 17
	for i := range consts.BUFFER_SIZE + overflow {
		if err := queue.Queue(NewItem(i)); err != nil {
			t.Fatal(err)
		}
	}
	for want := overflow; want < consts.BUFFER_SIZE+overflow; want++ {
		item := queue.Dequeue()
		if item == nil || item.Value() != want {
			t.Fatalf("expected retained sequence %d; got %+v", want, item)
		}
	}
	if queue.Dequeue() != nil {
		t.Fatal("queue exceeded its bounded capacity")
	}
	t.Logf("A stalled subscriber queued %d messages: the oldest %d were discarded and the latest %d remained ordered.", consts.BUFFER_SIZE+overflow, overflow, consts.BUFFER_SIZE)
}
