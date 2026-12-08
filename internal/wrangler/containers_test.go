package wrangler

import (
	"path/filepath"
	"testing"
)

func TestLoadSandboxMinimal(t *testing.T) {
	path := write(t, "wrangler.jsonc", `{
		"$schema": "node_modules/wrangler/config-schema.json",
		"name": "sandbox-minimal",
		"main": "src/index.ts",
		"compatibility_date": "2026-09-02",
		"compatibility_flags": ["nodejs_compat"],
		"durable_objects": {"bindings": [{"name": "SANDBOX", "class_name": "Sandbox"}]},
		"containers": [{"class_name": "Sandbox", "scheduling_policy": "durable_object",
			"images": {"sandbox": {"dockerfile": "./Dockerfile"}}
		}],
		"exports": {"Sandbox": {"type": "durable-object", "storage": "sqlite"}}
	}`)
	d, err := Load(path, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(d.UnknownFields) != 0 || len(d.Containers) != 1 {
		t.Fatalf("unknown=%v containers=%+v", d.UnknownFields, d.Containers)
	}
	container := d.Containers[0]
	if container.ClassName != "Sandbox" || container.Images["sandbox"].Dockerfile != filepath.Join(filepath.Dir(path), "Dockerfile") {
		t.Fatalf("container = %+v", container)
	}
}

func TestLoadRejectsUnboundContainerClass(t *testing.T) {
	path := write(t, "wrangler.jsonc", `{
		"containers": [{"class_name": "Unbound", "scheduling_policy": "durable_object"}],
		"exports": {"Unbound": {"type": "durable-object", "storage": "sqlite"}}
	}`)
	if _, err := Load(path, ""); err == nil {
		t.Fatal("accepted an unattached container class")
	}
}
