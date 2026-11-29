package journal

import (
	"testing"
	"time"
)

func TestEndpointCancellationSurvivesReopenAndWaitsForReport(t *testing.T) {
	dir := t.TempDir()
	book, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	clientID, err := book.ClientID()
	if err != nil || clientID == "" {
		t.Fatalf("client ID: %q, %v", clientID, err)
	}
	assignment, err := Parse([]byte(frame(true, true)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = book.Put(assignment); err != nil {
		t.Fatal(err)
	}
	attemptID, ok, err := book.BeginAttempt(requestID, endpointA)
	if err != nil || !ok {
		t.Fatalf("start: %v, %v", ok, err)
	}
	if ready, err := book.CancelEndpoint(requestID, endpointA); err != nil || ready {
		t.Fatalf("cancellation during attempt: %v, %v", ready, err)
	}
	result, err := book.FinishAttempt(requestID, endpointA, attemptID, Result{Outcome: OutcomeFailure}, time.Now())
	if err != nil || result.Retry || len(result.Frame) == 0 {
		t.Fatalf("finish: %+v, %v", result, err)
	}
	if ready, err := book.CancelEndpoint(requestID, endpointA); err != nil || ready {
		t.Fatalf("cancellation before report ack: %v, %v", ready, err)
	}
	if err = book.ForgetReport(requestID, attemptID); err != nil {
		t.Fatal(err)
	}
	if err = book.Close(); err != nil {
		t.Fatal(err)
	}
	book, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer book.Close()
	if got, err := book.ClientID(); err != nil || got != clientID {
		t.Fatalf("reopened client ID: %q, %v", got, err)
	}
	if ready, err := book.CancelEndpoint(requestID, endpointA); err != nil || !ready {
		t.Fatalf("cancellation after reopen: %v, %v", ready, err)
	}
	if _, ok, err := book.BeginAttempt(requestID, endpointA); err != nil || ok {
		t.Fatalf("cancelled replay: %v, %v", ok, err)
	}
	if _, ok, err := book.BeginAttempt(requestID, endpointB); err != nil || !ok {
		t.Fatalf("other endpoint: %v, %v", ok, err)
	}
}

func TestCancellationPrecedesLateAssignment(t *testing.T) {
	book := New()
	if ready, err := book.CancelEndpoint(requestID, endpointA); err != nil || !ready {
		t.Fatalf("cancellation: %v, %v", ready, err)
	}
	assignment, err := Parse([]byte(frame(true, true)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = book.Put(assignment); err != nil {
		t.Fatal(err)
	}
	if mode, _ := book.Plan(requestID, endpointA, time.Now()); mode != PlanSkip {
		t.Fatalf("cancelled plan: %s", mode)
	}
}
