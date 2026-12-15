package vswitch

import "testing"

func TestConcurrentAttachOptIn(t *testing.T) {
	c := New("connector-ctl", "test", WithTapFDSocket("/run/test.sock"))
	t.Setenv("KUASAR_PARALLEL_ATTACH", "")
	if c.ConcurrentAttach() {
		t.Fatal("unexpected parallel allocation")
	}
	t.Setenv("KUASAR_PARALLEL_ATTACH", "1")
	if !c.ConcurrentAttach() || New("connector-ctl", "test").ConcurrentAttach() {
		t.Fatal("expected opt-in only for persistent provider")
	}
}
