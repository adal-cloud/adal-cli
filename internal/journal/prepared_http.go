package journal

import (
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/adal-cloud/adal-cli/internal/headerwire"
)

// PreparedHTTP is the complete HTTP payload for one endpoint.
type PreparedHTTP struct {
	Body     string            `json:"body"`
	Headers  headerwire.Fields `json:"headers"`
	Trailers headerwire.Fields `json:"trailers"`
}

// All three fields are required, including an empty body or empty headers.
func (h *PreparedHTTP) UnmarshalJSON(data []byte) error {
	var wire struct {
		Body     *string           `json:"body"`
		Headers  headerwire.Fields `json:"headers"`
		Trailers headerwire.Fields `json:"trailers"`
	}
	if json.Unmarshal(data, &wire) != nil || wire.Body == nil || wire.Headers == nil || wire.Trailers == nil {
		return ErrIncomplete
	}
	if strings.ContainsAny(*wire.Body, "\r\n") {
		return ErrIncomplete
	}
	if _, err := base64.StdEncoding.Strict().DecodeString(*wire.Body); err != nil {
		return ErrIncomplete
	}
	*h = PreparedHTTP{Body: *wire.Body, Headers: wire.Headers, Trailers: wire.Trailers}
	return nil
}
