package ws

import "encoding/json"

// Message is the envelope for all client↔server messages.
type Message struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}
