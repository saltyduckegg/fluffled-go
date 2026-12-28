package compact

import (
	"encoding/json"
	"strings"
	"testing"
)

// Compaction replaces the message prefix but keeps every other top-level field,
// including the strategy-bearing model, so a moved request still routes by it.
func TestRewritePreservesStrategyModelField(t *testing.T) {
	for _, model := range []string{"deepseek-v4.1-flash", "deepseek-v4.1-flash-opendesign", "deepseek-v4.1-flash-opencode"} {
		t.Run(model, func(t *testing.T) {
			body := `{"model":"` + model + `","stream":false,"max_tokens":8,"messages":[` +
				`{"role":"system","content":"sys"},` +
				`{"role":"user","content":"one"},{"role":"assistant","content":"two"},` +
				`{"role":"user","content":"three"},{"role":"assistant","content":"four"},` +
				`{"role":"user","content":"five"}]}`
			p, err := Parse([]byte(body))
			if err != nil {
				t.Fatal(err)
			}
			cut := p.PlanCut(2)
			if cut == 0 {
				t.Fatal("PlanCut kept the whole request; nothing to summarize")
			}
			out, err := p.Rewrite("THE SUMMARY", cut)
			if err != nil {
				t.Fatal(err)
			}
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(out, &obj); err != nil {
				t.Fatal(err)
			}
			var gotModel string
			if err := json.Unmarshal(obj["model"], &gotModel); err != nil {
				t.Fatalf("model field: %v", err)
			}
			if gotModel != model {
				t.Fatalf("model = %q; want %q preserved", gotModel, model)
			}
			var stream bool
			if err := json.Unmarshal(obj["stream"], &stream); err != nil || stream {
				t.Fatalf("stream field = %s (%v); want false preserved", obj["stream"], err)
			}
			if !strings.Contains(string(out), "THE SUMMARY") {
				t.Fatalf("rewritten body missing the summary: %s", out)
			}
			if !strings.Contains(string(out), `"model":"`+model+`"`) {
				t.Fatalf("rewritten body lost the strategy model: %s", out)
			}
		})
	}
}
