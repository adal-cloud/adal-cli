package session

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/adal-cloud/adal-cli/internal/deliver"
	"github.com/adal-cloud/adal-cli/internal/journal"
)

func splitFrame(t *testing.T, request string, index, count int, data []byte) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"type": "assignment_part", "version": 5, "request_id": request, "index": index, "count": count, "data": data})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestInvalidAssignmentPartsNeverReachJournal(t *testing.T) {
	v5 := []byte(strings.Replace(assignmentFrame(reportRequest, true), `"version":3`, `"version":5`, 1))
	old := []byte(assignmentFrame(reportRequest, true))
	first := splitFrame(t, reportRequest, 0, 2, []byte("{"))
	for _, tt := range []struct {
		name   string
		frames [][]byte
	}{
		{"conflicting duplicate", [][]byte{first, splitFrame(t, reportRequest, 0, 2, []byte("}"))}},
		{"inconsistent count", [][]byte{first, splitFrame(t, reportRequest, 1, 3, []byte("}"))}},
		{"inner version", [][]byte{splitFrame(t, reportRequest, 0, 1, old)}},
		{"inner request ID", [][]byte{splitFrame(t, "11111111-1111-4111-8111-111111111111", 0, 1, v5)}},
		{"excess parts", [][]byte{splitFrame(t, reportRequest, 0, 65, v5)}},
		{"invalid index", [][]byte{splitFrame(t, reportRequest, 2, 2, v5)}},
		{"malformed endpoint HTTP", [][]byte{splitFrame(t, reportRequest, 0, 1, []byte(strings.Replace(string(v5), `"attempt_count":0`, `"http":{"body":"","headers":{}},"attempt_count":0`, 1)))}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pipe := newPipe()
			book := journal.New()
			work := &fakeWork{}
			for _, f := range tt.frames {
				pipe.in <- f
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := serve(ctx, pipe, book, work, nil); err != errInvalidPart {
				t.Fatalf("error %v", err)
			}
			if len(pipe.out) != 0 || len(book.Stored()) != 0 || len(work.submittedIDs()) != 0 {
				t.Fatal("accepted an invalid assignment")
			}
		})
	}
}

func TestMultipartJournalFailurePreventsAck(t *testing.T) {
	dir := t.TempDir()
	book, err := journal.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer book.Close()
	if err = os.Mkdir(filepath.Join(dir, "state.json.tmp"), 0700); err != nil {
		t.Fatal(err)
	}
	pipe := newPipe()
	work := &fakeWork{}
	data := []byte(strings.Replace(assignmentFrame(reportRequest, true), `"version":3`, `"version":5`, 1))
	var parts partBuffer
	if err = handleFrame(t.Context(), pipe, book, work, nil, splitFrame(t, reportRequest, 0, 1, data), &parts); err != nil {
		t.Fatal(err)
	}
	if len(pipe.out) != 0 || len(book.Stored()) != 0 || len(work.submittedIDs()) != 0 {
		t.Fatal("acknowledged an assignment after disk write failure")
	}
}

func TestPreparedAssignmentPersistsBeforeAckAndReloadsForHTTP(t *testing.T) {
	for _, mode := range []string{"whole", "parts"} {
		t.Run(mode, func(t *testing.T) {
			got := make(chan string, 3)
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				got <- string(b) + "|" + r.Header.Get("X-Prepared") + "|" + r.Trailer.Get("X-End") + "|" + r.Header.Get("Idempotency-Key")
				w.WriteHeader(204)
			}))
			defer target.Close()
			dir := t.TempDir()
			book, err := journal.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer book.Close()
			defer cancel()
			pipe := newPipe()
			done := make(chan error, 1)
			work := &fakeWork{}
			go func() { done <- serve(ctx, pipe, book, work, nil) }()
			var fields map[string]any
			if err = json.Unmarshal([]byte(callAssignment(reportRequest, reportEndpoint, target.URL)), &fields); err != nil {
				t.Fatal(err)
			}
			fields["version"] = 5
			ep := fields["endpoints"].([]any)[0].(map[string]any)
			eps := []any{ep}
			for i, id := range []string{"22222222-2222-4222-8222-222222222222", "33333333-3333-4333-8333-333333333333"} {
				other := map[string]any{}
				for k, v := range ep {
					other[k] = v
				}
				other["id"] = id
				other["http"] = map[string]any{"body": []string{"", "Yg=="}[i], "headers": map[string]any{"X-Prepared": []any{map[string]string{"base64": "/w=="}}}, "trailers": map[string]any{"X-End": []string{"yes"}}}
				eps = append(eps, other)
			}
			fields["endpoints"] = eps
			frame, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			part0 := splitFrame(t, reportRequest, 0, 2, frame[:len(frame)/2])
			part1 := splitFrame(t, reportRequest, 1, 2, frame[len(frame)/2:])
			if mode == "parts" {
				pipe.in <- part1
				pipe.in <- part1
				select {
				case <-pipe.out:
					t.Fatal("ACK before complete snapshot")
				case <-time.After(30 * time.Millisecond):
				}
				if book.Contains(reportRequest) || len(work.submittedIDs()) != 0 {
					t.Fatal("partial assignment accepted")
				}
				cancel()
				<-done
				ctx, cancel = context.WithCancel(t.Context())
				defer cancel()
				pipe = newPipe()
				go func() { done <- serve(ctx, pipe, book, work, nil) }()
				pipe.in <- part0
				select {
				case <-pipe.out:
					t.Fatal("incomplete reconnect reused last part")
				case <-time.After(30 * time.Millisecond):
				}
				pipe.in <- part1
			} else {
				pipe.in <- frame
			}
			awaitAck := func() {
				t.Helper()
				select {
				case raw := <-pipe.out:
					ack := decodeFrame(t, raw)
					if ack["type"] != "assignment_ack" || ack["version"] != float64(3) || ack["request_id"] != reportRequest || !book.Contains(reportRequest) {
						t.Fatal(ack)
					}
				case <-time.After(time.Second):
					t.Fatal("missing ACK")
				}
			}
			awaitAck()
			// Redelivery with different bytes cannot replace a stored endpoint snapshot.
			pipe.in <- []byte(strings.Replace(string(frame), "Yg==", "Yw==", 1))
			awaitAck()
			cancel()
			<-done
			if len(work.submittedIDs()) != 1 {
				t.Fatal("duplicate HTTP schedule")
			}
			if err = book.Close(); err != nil {
				t.Fatal(err)
			}
			book, err = journal.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer book.Close()
			a, ok := book.Arm(reportRequest)
			if !ok || len(a.Endpoints) != 3 {
				t.Fatal("missing restored endpoints")
			}
			for i, ep := range a.Endpoints {
				result := deliver.Call(t.Context(), target.Client(), a, ep)
				if result.Status != 204 {
					t.Fatal(result)
				}
				expected := []string{"a|||", "|\xff|yes|", "b|\xff|yes|"}[i] + reportRequest
				if observation := <-got; observation != expected {
					t.Fatalf("HTTP %q want %q", observation, expected)
				}
			}
		})
	}
}
