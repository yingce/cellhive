package main

import "testing"

func TestAgentRejectsInPlaceMigrationArguments(t *testing.T) {
	if err := validateAgentArgs(nil); err != nil {
		t.Fatal(err)
	}
	for _, init := range []string{"coordination-init", "coordination-recovery-init"} {
		if err := validateAgentArgs([]string{init, "--offline"}); err != nil {
			t.Fatal(err)
		}
	}
	for _, args := range [][]string{
		{"migrate-schema", "--offline", "--manifest=/tmp/manifest.json"},
		{"migrate-schema"},
		{"unknown"},
	} {
		if err := validateAgentArgs(args); err == nil {
			t.Fatalf("accepted service command arguments %q", args)
		}
	}
}

func TestNativeCaptureGateRejectsLocalOnlyConfiguration(t *testing.T) {
	if enabled, err := nativeCaptureMode("off", "1"); err == nil || enabled {
		t.Fatal("native recovery enabled without capture proof")
	}
	if enabled, err := nativeCaptureMode("", "1"); err != nil || !enabled {
		t.Fatal(enabled, err)
	}
	if enabled, err := nativeCaptureMode("", ""); err != nil || !enabled {
		t.Fatal(enabled, err)
	}
	if _, err := nativeCaptureMode("", "typo"); err == nil {
		t.Fatal("invalid gate silently selected a different runtime")
	}
}
