package session

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/adal-cloud/adal-cli/internal/journal"
)

func TestNegotiatedCancellationPrecedesJournalResume(t *testing.T) {
	const requestID = "018f3c2e-7b1a-7c3d-8e4f-123456789abc"
	const endpointID = "11111111-1111-4111-8111-111111111111"
	book := journal.New()
	assignment, err := journal.Parse([]byte(enabledAssignment(requestID)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := book.Put(assignment); err != nil {
		t.Fatal(err)
	}
	work := &resumeWork{resumed: make(chan struct{})}
	link := newPipe()
	go serveSession(t.Context(), link, book, work, func(string) {}, true)
	link.in <- []byte(`{"type":"delivery_cancel","version":1,"command_id":"11111111-1111-4111-8111-111111111111","request_id":"` + requestID + `","endpoint_id":"` + endpointID + `"}`)
	select {
	case <-work.resumed:
		t.Fatal("journal resumed before cancellation")
	case raw := <-link.out:
		var frame struct{ Type string }
		if err := json.Unmarshal(raw, &frame); err != nil || frame.Type != "delivery_cancel_ack" {
			t.Fatalf("frame: %s, %v", raw, err)
		}
	case <-time.After(time.Second):
		t.Fatal("missing cancellation acknowledgement")
	}
	if mode, _ := book.Plan(requestID, endpointID, time.Now()); mode != journal.PlanSkip {
		t.Fatalf("cancelled delivery: %s", mode)
	}
	link.in <- []byte(`{"type":"delivery_ready","version":1}`)
	select {
	case <-work.resumed:
	case <-time.After(time.Second):
		t.Fatal("journal did not resume")
	}
}

type resumeWork struct {
	fakeWork
	resumed chan struct{}
}

func (w *resumeWork) Resume() { close(w.resumed) }
