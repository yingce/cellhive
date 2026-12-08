package control

import "testing"

func TestSandboxContainerDeclaration(t *testing.T) {
	bindings := []Binding{{Type: "do", Name: "SANDBOX", ID: "Sandbox"}}
	good := ContainerConfig{ClassName: "Sandbox", Images: map[string]string{"sandbox": "registry.example/sandbox:build"}}
	if err := ValidateContainers([]ContainerConfig{good}, bindings); err != nil {
		t.Fatal(err)
	}
	bad := good
	bad.Images = map[string]string{"sandbox": "https://registry.example/sandbox"}
	for _, invalid := range [][]ContainerConfig{
		{good, good},
		{{ClassName: "Other"}},
		{bad},
	} {
		if err := ValidateContainers(invalid, bindings); err == nil {
			t.Fatalf("accepted invalid declarations: %+v", invalid)
		}
	}
}
