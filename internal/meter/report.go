package meter

import (
	"encoding/json"
	"strings"
)

// Report is what one request told us it cost, read from the final chunk of the
// stream (or the body of a non-streaming response):
//
//	"usage":{"<provider-key>":{"billing_source":"plan","list_cost":…,
//	          "allowance":…,"tokens":{"input":…,"output":…,"cache_read":…}}}
//
// Allowance is what the plan was charged; ListCost is the undiscounted figure.
// The key under "usage" is configured by the deployment, so the parser names no
// vendor.
type Report struct {
	Source        string  `json:"source"`
	Allowance     float64 `json:"allowance"`
	ListCost      float64 `json:"listCost"`
	BillingSource string  `json:"billingSource"`
	Input         int     `json:"input"`
	Output        int     `json:"output"`
	Reasoning     int     `json:"reasoning"`
	CacheRead     int     `json:"cacheRead"`
	CacheWrite5m  int     `json:"cacheWrite5m"`
	CacheWrite1h  int     `json:"cacheWrite1h"`
}

type allowancePayload struct {
	BillingSource string  `json:"billing_source"`
	ListCost      float64 `json:"list_cost"`
	Allowance     float64 `json:"allowance"`
	Tokens        struct {
		Input        int `json:"input"`
		Output       int `json:"output"`
		Reasoning    int `json:"reasoning"`
		CacheRead    int `json:"cache_read"`
		CacheWrite5m int `json:"cache_write_5m"`
		CacheWrite1h int `json:"cache_write_1h"`
	} `json:"tokens"`
}

// ParseReport reads the configured usage object out of the tail of a response.
// usageKey is the field inside "usage", for example "provider" for
// {"usage":{"provider":{...}}}.
func ParseReport(tail []byte, usageKey string) (Report, bool) {
	if usageKey == "" {
		return Report{}, false
	}
	s := string(tail)
	quoted, err := json.Marshal(usageKey)
	if err != nil {
		return Report{}, false
	}
	i := strings.LastIndex(s, string(quoted)+":")
	if i < 0 {
		return Report{}, false
	}

	// The JSON object starts at the beginning of its line: after "data: " in a
	// stream, or at the start of the body when the response is not streamed.
	start := strings.LastIndex(s[:i], "data: ")
	source := "stream"
	if start < 0 {
		start, source = 0, "body"
	} else {
		start += len("data: ")
	}
	end := strings.IndexByte(s[start:], '\n')
	if end < 0 {
		end = len(s) - start
	}
	line := strings.TrimSpace(s[start : start+end])
	if line == "" {
		return Report{}, false
	}

	var envelope struct {
		Usage map[string]json.RawMessage `json:"usage"`
	}
	if err := json.Unmarshal([]byte(line), &envelope); err != nil {
		return Report{}, false
	}
	raw, ok := envelope.Usage[usageKey]
	if !ok {
		return Report{}, false
	}
	var u allowancePayload
	if err := json.Unmarshal(raw, &u); err != nil {
		return Report{}, false
	}
	if u.BillingSource == "" && u.Allowance == 0 && u.ListCost == 0 {
		return Report{}, false
	}

	return Report{
		Source:        source,
		Allowance:     u.Allowance,
		ListCost:      u.ListCost,
		BillingSource: u.BillingSource,
		Input:         u.Tokens.Input,
		Output:        u.Tokens.Output,
		Reasoning:     u.Tokens.Reasoning,
		CacheRead:     u.Tokens.CacheRead,
		CacheWrite5m:  u.Tokens.CacheWrite5m,
		CacheWrite1h:  u.Tokens.CacheWrite1h,
	}, true
}
