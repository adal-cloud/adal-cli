package session

import (
	"context"
	"encoding/json"
	"regexp"

	"github.com/adal-cloud/adal-cli/internal/journal"
	"github.com/coder/websocket"
)

var cancellationID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func handleCancellation(ctx context.Context, conn link, book *journal.Journal, logf func(string), data []byte) error {
	var frame struct {
		Type       string `json:"type"`
		Version    int    `json:"version"`
		CommandID  string `json:"command_id"`
		RequestID  string `json:"request_id"`
		EndpointID string `json:"endpoint_id"`
	}
	if json.Unmarshal(data, &frame) != nil || frame.Version != 1 || !cancellationID.MatchString(frame.CommandID) || conn == nil {
		return nil
	}
	ready, err := book.CancelEndpoint(frame.RequestID, frame.EndpointID)
	if err == journal.ErrInvalidReport {
		return nil
	}
	if err != nil {
		return err
	}
	if !ready {
		return resend(ctx, conn, book, logf)
	}
	frame.Type = "delivery_cancel_ack"
	raw, _ := json.Marshal(frame)
	return conn.Write(ctx, websocket.MessageText, raw)
}
