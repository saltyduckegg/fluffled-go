package meter

import (
	"encoding/json"
	"strings"
)

// Report is what one request told us it cost, read from the final chunk of the
// stream (or the body of a non-streaming response):
//
//	"usage":{"opencode":{"billing_source":"go","list_cost":…,"allowance":…,
//	          "tokens":{"input":…,"output":…,"cache_read":…}}}
//
// Allowance is what the plan was charged; ListCost is the undiscounted figure.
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

type upstream struct {
	Usage struct {
		Cost float64 `json:"cost"`
		Open struct {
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
		} `json:"opencode"`
	} `json:"usage"`
}

// ParseReport reads the usage object out of the tail of a response.
func ParseReport(tail []byte) (Report, bool) {
	s := string(tail)
	i := strings.LastIndex(s, `"opencode":{`)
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

	var u upstream
	if err := json.Unmarshal([]byte(line), &u); err != nil {
		return Report{}, false
	}
	if u.Usage.Open.BillingSource == "" && u.Usage.Open.Allowance == 0 && u.Usage.Open.ListCost == 0 {
		return Report{}, false
	}

	return Report{
		Source:        source,
		Allowance:     u.Usage.Open.Allowance,
		ListCost:      u.Usage.Open.ListCost,
		BillingSource: u.Usage.Open.BillingSource,
		Input:         u.Usage.Open.Tokens.Input,
		Output:        u.Usage.Open.Tokens.Output,
		Reasoning:     u.Usage.Open.Tokens.Reasoning,
		CacheRead:     u.Usage.Open.Tokens.CacheRead,
		CacheWrite5m:  u.Usage.Open.Tokens.CacheWrite5m,
		CacheWrite1h:  u.Usage.Open.Tokens.CacheWrite1h,
	}, true
}
