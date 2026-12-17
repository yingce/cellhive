package main

import (
	"net/http"
	"testing"
)

func TestGCScopeUsesAdminAPI(t *testing.T) {
	adminTestServer(t, http.MethodPost, "/v1/control/gc/scope", nil, nil)
	if err := dispatch([]string{"gc", "scope", "acme/__kv__/main", "--safe", "--keep-previous", "1", "--grace", "30"}); err != nil {
		t.Fatal(err)
	}
}

func TestGCScopeRequiresSafeOrDryRun(t *testing.T) {
	if err := dispatch([]string{"gc", "scope", "acme/__kv__/main"}); err == nil {
		t.Fatal("gc scope without --safe/--dry-run succeeded")
	}
}

func TestRetiredCronDefaultPreview(t *testing.T) {
	adminTestServer(t, http.MethodPost, "/v1/control/gc/retired-cron", nil, map[string]string{"scope": "gone/__cron__/timer", "apply": ""})
	if err := dispatch([]string{"gc", "retired-cron", "gone/__cron__/timer"}); err != nil {
		t.Fatal(err)
	}
}

func TestRetiredCronResolve(t *testing.T) {
	adminTestServer(t, http.MethodPost, "/v1/control/gc/retired-cron", nil, map[string]string{"scope": "gone/__cron__/timer", "apply": "", "resolve": "op"})
	if err := dispatch([]string{"gc", "retired-cron", "gone/__cron__/timer", "--resolve", "op"}); err != nil {
		t.Fatal(err)
	}
}
