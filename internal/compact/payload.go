package compact

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Payload is an OpenAI chat request, kept as raw messages so unknown fields
// survive a rewrite untouched.
type Payload struct {
	fields   map[string]json.RawMessage
	Messages []json.RawMessage
}

type envelope struct {
	Role       string            `json:"role"`
	Content    json.RawMessage   `json:"content"`
	ToolCalls  []json.RawMessage `json:"tool_calls,omitempty"`
	ToolCallID string            `json:"tool_call_id,omitempty"`
}

func Parse(body []byte) (*Payload, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	raw, ok := fields["messages"]
	if !ok {
		return nil, fmt.Errorf("%w: no messages field", ErrBadRequest)
	}
	var messages []json.RawMessage
	if err := json.Unmarshal(raw, &messages); err != nil {
		return nil, fmt.Errorf("%w: messages: %v", ErrBadRequest, err)
	}
	return &Payload{fields: fields, Messages: messages}, nil
}

// PlanCut returns where the verbatim tail should start. It never starts on a
// tool result, because a result without its call is rejected upstream.
func (p *Payload) PlanCut(keep int) int {
	if keep <= 0 || keep >= len(p.Messages) {
		return 0
	}
	cut := len(p.Messages) - keep

	systems := 0
	for systems < len(p.Messages) && roleOf(p.Messages[systems]) == "system" {
		systems++
	}
	if cut <= systems {
		return 0
	}

	for cut > systems && roleOf(p.Messages[cut]) == "tool" {
		cut--
	}
	if cut <= systems {
		return 0
	}
	return cut
}

// TextFor renders the messages before cut as plain text for the summarizer.
func (p *Payload) TextFor(cut int) string {
	var b strings.Builder
	for i := 0; i < cut && i < len(p.Messages); i++ {
		var env envelope
		if err := json.Unmarshal(p.Messages[i], &env); err != nil {
			continue
		}
		text := contentText(env.Content)
		if text == "" && len(env.ToolCalls) > 0 {
			text = "[assistant requested tools]"
		}
		if text == "" {
			continue
		}
		fmt.Fprintf(&b, "%s: %s\n\n", env.Role, text)
	}
	return b.String()
}

// Rewrite replaces everything before cut with the summary.
func (p *Payload) Rewrite(summary string, cut int) ([]byte, error) {
	if cut < 0 || cut > len(p.Messages) {
		return nil, fmt.Errorf("cut %d out of range", cut)
	}

	var next []json.RawMessage
	for _, msg := range p.Messages[:cut] {
		if roleOf(msg) == "system" {
			next = append(next, msg)
		}
	}

	brief, err := json.Marshal(map[string]string{
		"role":    "user",
		"content": "Summary of the earlier conversation (continue from here):\n\n" + summary,
	})
	if err != nil {
		return nil, err
	}
	next = append(next, brief)
	next = append(next, p.Messages[cut:]...)

	raw, err := json.Marshal(next)
	if err != nil {
		return nil, err
	}
	p.fields["messages"] = raw
	return json.Marshal(p.fields)
}

func roleOf(raw json.RawMessage) string {
	var env struct {
		Role string `json:"role"`
	}
	_ = json.Unmarshal(raw, &env)
	return env.Role
}

// contentText flattens a content field, which may be a string or a list of
// parts with "text".
func contentText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err == nil {
		var b strings.Builder
		for _, p := range parts {
			if p.Text != "" {
				b.WriteString(p.Text)
			}
		}
		return b.String()
	}
	return ""
}
