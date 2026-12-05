package meter

import "testing"

// A real final chunk, captured from an upstream on 2026-12-04.
const capturedChunk = `data: {"id":"gw-96f8ef1679b-231e4f1","object":"chat.completion.chunk","created":1796348334,"model":"deepseek-v4.1-flash","choices":[{"index":0,"finish_reason":"length","delta":{}}],"usage":{"prompt_tokens":35,"completion_tokens":24,"total_tokens":59,"prompt_tokens_details":{"cached_tokens":0},"completion_tokens_details":{"reasoning_tokens":24},"cost":0,"provider":{"billing_source":"plan","list_cost":0.0000393,"allowance":0.00002358,"tokens":{"input":35,"output":24,"reasoning":24,"cache_read":0,"cache_write_5m":0,"cache_write_1h":0}}}}` + "\n\ndata: [DONE]\n\n"

func TestParseReportFromStream(t *testing.T) {
	r, ok := ParseReport([]byte(capturedChunk), "provider")
	if !ok {
		t.Fatal("not parsed")
	}
	if r.Allowance != 0.00002358 {
		t.Fatalf("allowance = %v", r.Allowance)
	}
	if r.ListCost != 0.0000393 {
		t.Fatalf("list cost = %v", r.ListCost)
	}
	if r.BillingSource != "plan" {
		t.Fatalf("source = %q", r.BillingSource)
	}
	if r.Input != 35 || r.Output != 24 || r.Reasoning != 24 || r.CacheRead != 0 {
		t.Fatalf("tokens = %+v", r)
	}
}

func TestParseReportIsSixtyPercentOfList(t *testing.T) {
	r, ok := ParseReport([]byte(capturedChunk), "provider")
	if !ok {
		t.Fatal("not parsed")
	}
	if ratio := r.Allowance / r.ListCost; ratio < 0.5999 || ratio > 0.6001 {
		t.Fatalf("allowance/list = %v, want 0.6", ratio)
	}
}

func TestParseReportIgnoresOtherChunks(t *testing.T) {
	if _, ok := ParseReport([]byte(`data: {"choices":[{"delta":{"content":"hi"}}]}`+"\n\n"), "provider"); ok {
		t.Fatal("parsed a chunk that has no usage")
	}
}

func TestParseReportEscapesConfiguredKey(t *testing.T) {
	key := "provider\"name\\path"
	body := `{"usage":{` + `"provider\"name\\path"` + `:{"allowance":1.25,"tokens":{"input":2}}}}`
	r, ok := ParseReport([]byte(body), key)
	if !ok {
		t.Fatal("not parsed")
	}
	if r.Allowance != 1.25 || r.Input != 2 {
		t.Fatalf("report = %+v", r)
	}
}

func TestParseReportMissingConfiguredKey(t *testing.T) {
	body := `{"usage":{"provider":{"allowance":1}}}`
	if _, ok := ParseReport([]byte(body), "missing"); ok {
		t.Fatal("parsed a different usage key")
	}
}

func TestParseReportNonStreaming(t *testing.T) {
	body := `{"id":"x","usage":{"provider":{"billing_source":"plan","list_cost":0.1,"allowance":0.06,"tokens":{"input":10,"output":5}}}}`
	r, ok := ParseReport([]byte(body), "provider")
	if !ok {
		t.Fatal("not parsed")
	}
	if r.Source != "body" {
		t.Fatalf("source = %q", r.Source)
	}
	if r.Allowance != 0.06 {
		t.Fatalf("allowance = %v", r.Allowance)
	}
}
