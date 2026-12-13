package main

import (
	"os"
	"testing"
)

// FuzzSelfTest fails on the first input the fuzzer makes when
// BQLS_FUZZ_SELF_TEST is set, so that the failure reporting of the fuzz
// workflow can be checked from workflow_dispatch. The panic message is fixed,
// so every run reports the same failure.
func FuzzSelfTest(f *testing.F) {
	f.Add("self-test")
	f.Fuzz(func(t *testing.T, s string) {
		if os.Getenv("BQLS_FUZZ_SELF_TEST") == "" {
			t.Skip("BQLS_FUZZ_SELF_TEST is not set")
		}
		if s != "self-test" {
			panic("fuzz self-test failure")
		}
	})
}
