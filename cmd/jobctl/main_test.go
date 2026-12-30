package main

import (
	"flag"
	"slices"
	"testing"
)

func TestParseAllowsFlagsAnywhere(t *testing.T) {
	fs := flag.NewFlagSet("x", flag.ContinueOnError)
	f := fs.Bool("f", false, "")
	pos, rest, err := parse(fs, []string{"42", "-f", "43", "--", "sh", "-c", "--", "-f"})
	if err != nil || !*f || !slices.Equal(pos, []string{"42", "43"}) || !slices.Equal(rest, []string{"sh", "-c", "--", "-f"}) {
		t.Errorf("pos=%v rest=%v f=%v err=%v", pos, rest, *f, err)
	}
}

func TestParseSizes(t *testing.T) {
	for in, want := range map[string]int{"500m": 500, "0.5": 500, "2": 2000, "x": 0, "-1": 0, "": 0, "NaN": 0} {
		if got, err := parseCPU(in); got != want || (err == nil) != (want > 0) {
			t.Errorf("parseCPU(%q) = %d, %v", in, got, err)
		}
	}
	for in, want := range map[string]int{"256Mi": 256, "1Gi": 1024, "64": 64, "1G": 0, "0": 0, "": 0} {
		if got, err := parseMemory(in); got != want || (err == nil) != (want > 0) {
			t.Errorf("parseMemory(%q) = %d, %v", in, got, err)
		}
	}
}
