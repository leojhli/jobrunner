package job

import (
	"strings"
	"testing"
)

func TestNormalize(t *testing.T) {
	s := Spec{Image: "alpine"}
	if err := s.Normalize(); err != nil {
		t.Fatal(err)
	}
	if s.CPUMillis != DefaultCPUMillis || s.MemoryMB != DefaultMemoryMB || s.TimeoutSeconds != DefaultTimeout {
		t.Errorf("defaults not applied: %+v", s)
	}
	for _, img := range []string{"alpine", "alpine:3.20", "ghcr.io/me/app@sha256:abcd", "localhost:5000/x"} {
		if err := (&Spec{Image: img}).Normalize(); err != nil {
			t.Errorf("%s rejected: %v", img, err)
		}
	}
	for name, bad := range map[string]Spec{
		"no image":       {},
		"image is flag":  {Image: "--privileged"},
		"image space":    {Image: "a b"},
		"env name":       {Image: "a", Env: map[string]string{"A-B": ""}},
		"NUL in command": {Image: "a", Command: []string{"a\x00b"}},
		"huge command":   {Image: "a", Command: []string{strings.Repeat("x", maxCommandLen+1)}},
		"negative cpu":   {Image: "a", CPUMillis: -1},
		"huge memory":    {Image: "a", MemoryMB: MaxMemoryMB + 1},
		"long timeout":   {Image: "a", TimeoutSeconds: MaxTimeout + 1},
		"retries":        {Image: "a", MaxRetries: MaxRetries + 1},
		"priority":       {Image: "a", Priority: -101},
	} {
		if bad.Normalize() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	err := (&Spec{CPUMillis: -1, MaxRetries: -1}).Normalize()
	if n := len(strings.Split(err.Error(), "\n")); n != 3 {
		t.Errorf("reported %d problems, want all 3: %v", n, err)
	}
}
