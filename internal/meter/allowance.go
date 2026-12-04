package meter

import (
	"encoding/json"
	"net/http"
	"strings"
)

// Allowance is what one request reported it counted against the plan.
//
// Go documents only that "responses report how much each request counted in
// opencode.allowance", without saying whether that is a header or a field of
// the streamed body. FindAllowance accepts both and says which it found, so the
// router can be written before the shape is confirmed by M0.
type Allowance struct {
	Source string
	Raw    json.RawMessage
}

func FindAllowance(h http.Header, body []byte) (Allowance, bool) {
	for name, vv := range h {
		if len(vv) == 0 {
			continue
		}
		if strings.Contains(strings.ToLower(name), "allowance") {
			return Allowance{Source: "header:" + name, Raw: json.RawMessage(vv[0])}, true
		}
	}

	s := string(body)
	i := strings.LastIndex(s, "allowance")
	if i < 0 {
		return Allowance{}, false
	}
	rest := body[i+len("allowance"):]
	j := skipSpace(rest, 0)
	if j < len(rest) && rest[j] == '"' { // the key was "…allowance"
		j = skipSpace(rest, j+1)
	}
	if j >= len(rest) || rest[j] != ':' {
		return Allowance{}, false
	}
	j = skipSpace(rest, j+1)
	val, ok := captureJSON(rest[j:])
	if !ok {
		return Allowance{}, false
	}
	return Allowance{Source: "body", Raw: val}, true
}

func skipSpace(b []byte, i int) int {
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r' || b[i] == '\n') {
		i++
	}
	return i
}

// captureJSON returns the JSON value beginning at b[0].
func captureJSON(b []byte) (json.RawMessage, bool) {
	if len(b) == 0 {
		return nil, false
	}
	if b[0] == '{' || b[0] == '[' {
		depth, inStr, esc := 0, false, false
		for i := 0; i < len(b); i++ {
			c := b[i]
			if inStr {
				switch {
				case esc:
					esc = false
				case c == '\\':
					esc = true
				case c == '"':
					inStr = false
				}
				continue
			}
			switch c {
			case '"':
				inStr = true
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return json.RawMessage(b[:i+1]), true
				}
			}
		}
		return nil, false
	}

	for i := 0; i < len(b); i++ {
		if b[i] == ',' || b[i] == '}' || b[i] == '\n' || b[i] == '\r' || b[i] == ']' {
			v := strings.TrimSpace(string(b[:i]))
			if v != "" && json.Valid([]byte(v)) {
				return json.RawMessage(v), true
			}
			return nil, false
		}
	}
	if json.Valid(b) {
		return json.RawMessage(b), true
	}
	return nil, false
}
