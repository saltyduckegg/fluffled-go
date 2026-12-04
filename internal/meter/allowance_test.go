package meter

import (
	"net/http"
	"testing"
)

func TestFindAllowanceInHeader(t *testing.T) {
	h := http.Header{}
	h.Set("X-Opencode-Allowance", `{"cost":0.002}`)
	a, ok := FindAllowance(h, nil)
	if !ok {
		t.Fatal("not found")
	}
	if a.Source != "header:X-Opencode-Allowance" {
		t.Fatalf("source = %q", a.Source)
	}
	if string(a.Raw) != `{"cost":0.002}` {
		t.Fatalf("raw = %s", a.Raw)
	}
}

func TestFindAllowanceInStreamTail(t *testing.T) {
	body := []byte("data: {\"choices\":[]}\n\ndata: {\"usage\":{\"prompt_tokens\":10},\"opencode.allowance\":{\"cost\":0.0012}}\n\n")
	a, ok := FindAllowance(http.Header{}, body)
	if !ok {
		t.Fatal("not found")
	}
	if a.Source != "body" {
		t.Fatalf("source = %q", a.Source)
	}
	if string(a.Raw) != `{"cost":0.0012}` {
		t.Fatalf("raw = %s", a.Raw)
	}
}

func TestFindAllowanceScalar(t *testing.T) {
	body := []byte(`{"opencode.allowance":0.031,"done":true}`)
	a, ok := FindAllowance(http.Header{}, body)
	if !ok {
		t.Fatal("not found")
	}
	if string(a.Raw) != "0.031" {
		t.Fatalf("raw = %s", a.Raw)
	}
}

func TestFindAllowanceMissing(t *testing.T) {
	if _, ok := FindAllowance(http.Header{}, []byte(`{"usage":{}}`)); ok {
		t.Fatal("found something in a body that has none")
	}
}
