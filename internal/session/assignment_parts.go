package session

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"

	"github.com/adal-cloud/adal-cli/internal/journal"
)

const (
	maxPartBytes             = 8 << 20
	maxAssemblyBytes         = 512 << 20
	maxParts                 = maxAssemblyBytes / maxPartBytes
	maxIncompleteAssignments = 64
)

var errInvalidPart = errors.New("invalid assignment part")

type partBuffer struct {
	requests map[string]*partialAssignment
	retained int
}

type partialAssignment struct {
	chunks   [][]byte
	received int
}

// A connection owns its incomplete assignments. Only a complete byte sequence
// is passed to the parser or journal.
func (b *partBuffer) add(raw []byte) ([]byte, string, error) {
	var part struct {
		Version   int    `json:"version"`
		RequestID string `json:"request_id"`
		Index     *int   `json:"index"`
		Count     int    `json:"count"`
		Data      string `json:"data"`
	}
	if json.Unmarshal(raw, &part) != nil || part.Version != 5 || !journal.ValidRequestID(part.RequestID) ||
		part.Count < 1 || part.Count > maxParts || part.Index == nil || *part.Index < 0 || *part.Index >= part.Count {
		return nil, "", errInvalidPart
	}
	if part.Data == "" || len(part.Data) > base64.StdEncoding.EncodedLen(maxPartBytes) || strings.ContainsAny(part.Data, "\r\n") {
		return nil, "", errInvalidPart
	}
	chunk, err := base64.StdEncoding.Strict().DecodeString(part.Data)
	if err != nil || len(chunk) > maxPartBytes {
		return nil, "", errInvalidPart
	}
	current := b.requests[part.RequestID]
	if current == nil {
		if len(b.requests) >= maxIncompleteAssignments {
			return nil, "", errInvalidPart
		}
		if b.requests == nil {
			b.requests = make(map[string]*partialAssignment)
		}
		current = &partialAssignment{chunks: make([][]byte, part.Count)}
		b.requests[part.RequestID] = current
	}
	if len(current.chunks) != part.Count {
		return nil, "", errInvalidPart
	}
	index := *part.Index
	if old := current.chunks[index]; old != nil {
		if !bytes.Equal(old, chunk) {
			return nil, "", errInvalidPart
		}
		return nil, "", nil
	}
	if len(chunk) > maxAssemblyBytes-b.retained {
		return nil, "", errInvalidPart
	}
	current.chunks[index] = chunk
	current.received++
	b.retained += len(chunk)
	if current.received < len(current.chunks) {
		return nil, "", nil
	}
	frame := bytes.Join(current.chunks, nil)
	delete(b.requests, part.RequestID)
	b.retained -= len(frame)
	return frame, part.RequestID, nil
}
