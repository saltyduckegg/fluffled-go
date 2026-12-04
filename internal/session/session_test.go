package session

import "testing"

func TestV5IsStable(t *testing.T) {
	ns, err := Parse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	if err != nil {
		t.Fatal(err)
	}
	a := For(ns, "sess-1", "node-1")
	b := For(ns, "sess-1", "node-1")
	if a != b {
		t.Fatalf("not deterministic: %s != %s", a, b)
	}
	if len(a) != 36 {
		t.Fatalf("not a uuid: %q", a)
	}
}

func TestV5SeparatesKeys(t *testing.T) {
	ns, _ := Parse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	a := For(ns, "sess-1", "node-1")
	b := For(ns, "sess-1", "node-2")
	if a == b {
		t.Fatalf("two keys share a session id: %s", a)
	}
}

func TestV5SeparatesSessions(t *testing.T) {
	ns, _ := Parse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	a := For(ns, "sess-1", "node-1")
	b := For(ns, "sess-2", "node-1")
	if a == b {
		t.Fatalf("two sessions share an id: %s", a)
	}
}
