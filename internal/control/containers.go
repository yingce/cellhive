package control

import (
	"fmt"
	"regexp"
	"strings"
)

// ContainerConfig records the built image references attached to an exported
// SQLite Durable Object class in a worker version.
type ContainerConfig struct {
	Name      string            `json:"name,omitempty"`
	ClassName string            `json:"class_name"`
	Images    map[string]string `json:"images,omitempty"`
}

var (
	containerClassPattern = regexp.MustCompile(`^[A-Za-z_$][A-Za-z0-9_$]{0,127}$`)
	containerAliasPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{0,63}$`)
	containerImagePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/:@-]{0,254}$`)
)

func ValidateContainers(containers []ContainerConfig, bindings []Binding) error {
	if len(containers) > 16 {
		return fmt.Errorf("containers: at most 16 classes are supported")
	}
	if len(containers) == 0 {
		return nil
	}
	bound := map[string]bool{}
	for _, b := range bindings {
		if b.Type == "do" {
			bound[b.ID] = true
		}
	}
	for _, c := range containers {
		if !containerClassPattern.MatchString(c.ClassName) || !bound[c.ClassName] {
			return fmt.Errorf("containers.%s: expected a distinct bound Durable Object class", c.ClassName)
		}
		delete(bound, c.ClassName)
		if len(c.Images) == 0 || len(c.Images) > 16 {
			return fmt.Errorf("containers.%s.images: expected 1 to 16 named images", c.ClassName)
		}
		for name, ref := range c.Images {
			if !containerAliasPattern.MatchString(name) || !containerImagePattern.MatchString(ref) || strings.Contains(ref, "://") || strings.Contains(ref, "..") {
				return fmt.Errorf("containers.%s.images.%s: invalid image name or reference", c.ClassName, name)
			}
		}
	}
	return nil
}
