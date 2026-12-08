package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"

	"cellhive/internal/control"
	"cellhive/internal/wrangler"
)

var dockerImageID = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// Build Dockerfile images on the same daemon used by OpenSandbox in the
// single-host deployment. Pin the reference to the resulting image ID.
func buildSandboxImages(spec []wrangler.Container, contextDir string, dryRun bool) ([]control.ContainerConfig, error) {
	var result []control.ContainerConfig
	for _, container := range spec {
		config := control.ContainerConfig{ClassName: container.ClassName, Images: map[string]string{}}
		for name, image := range container.Images {
			if st, err := os.Stat(image.Dockerfile); err != nil || !st.Mode().IsRegular() {
				return nil, fmt.Errorf("container %s image %s requires Dockerfile %q", container.ClassName, name, image.Dockerfile)
			}
			if dryRun {
				config.Images[name] = "cellhive-sandbox:dry-run"
				continue
			}
			temp, err := os.MkdirTemp("", "cellhive-sandbox-image-")
			if err != nil {
				return nil, err
			}
			file := filepath.Join(temp, "image-id")
			cmd := exec.Command("docker", "build", "--iidfile", file, "-f", image.Dockerfile, contextDir)
			cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
			err = cmd.Run()
			id, readErr := os.ReadFile(file)
			_ = os.Remove(file)
			_ = os.Remove(temp)
			if err != nil {
				return nil, fmt.Errorf("build container %s image %s: %w", container.ClassName, name, err)
			}
			ref := strings.TrimSpace(string(id))
			if readErr != nil || !dockerImageID.MatchString(ref) {
				return nil, fmt.Errorf("Docker did not return an image ID for %s", name)
			}
			// A local named tag lets OpenSandbox use its normal image lookup.
			tag := "cellhive-sandbox:" + strings.TrimPrefix(ref, "sha256:")
			cmd = exec.Command("docker", "tag", ref, tag)
			cmd.Stderr = os.Stderr
			if err := cmd.Run(); err != nil {
				return nil, fmt.Errorf("tag container %s image %s: %w", container.ClassName, name, err)
			}
			config.Images[name] = tag
		}
		result = append(result, config)
	}
	return result, nil
}
