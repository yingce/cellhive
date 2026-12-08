package wrangler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
)

type Container struct {
	ClassName        string                    `json:"class_name"`
	SchedulingPolicy string                    `json:"scheduling_policy"`
	Images           map[string]ContainerImage `json:"images,omitempty"`
}

type ContainerImage struct {
	Dockerfile string `json:"dockerfile"`
}

var containerImageName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_-]{0,63}$`)

func (d *Deploy) mapContainers(config map[string]any, path string) error {
	raw, present := config["containers"]
	if !present {
		if _, hasExports := config["exports"]; hasExports {
			return fmt.Errorf("exports: only Sandbox SQLite Durable Object exports are supported")
		}
		return nil
	}
	rows, ok := raw.([]any)
	if !ok || len(rows) == 0 {
		return fmt.Errorf("containers: expected a nonempty array")
	}
	buf, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(buf))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d.Containers); err != nil {
		return fmt.Errorf("containers: %w", err)
	}

	exports, ok := config["exports"].(map[string]any)
	if !ok {
		return fmt.Errorf("exports: Sandbox containers require SQLite Durable Object exports")
	}
	bound := map[string]bool{}
	for _, b := range d.Bindings {
		if b.Type == "do" {
			bound[b.ID] = true
		}
	}
	classes := map[string]bool{}
	for _, c := range d.Containers {
		if c.SchedulingPolicy != "durable_object" {
			return fmt.Errorf("containers.%s.scheduling_policy: expected durable_object", c.ClassName)
		}
		if !tsIdentifier(c.ClassName) || !bound[c.ClassName] || classes[c.ClassName] {
			return fmt.Errorf("containers.%s: expected a distinct bound Durable Object class", c.ClassName)
		}
		classes[c.ClassName] = true
		export, _ := exports[c.ClassName].(map[string]any)
		if str(export["type"]) != "durable-object" || str(export["storage"]) != "sqlite" || len(export) != 2 {
			return fmt.Errorf("exports.%s: expected a SQLite Durable Object export", c.ClassName)
		}
		if len(c.Images) == 0 || len(c.Images) > 16 {
			return fmt.Errorf("containers.%s.images: expected 1 to 16 named Dockerfile images", c.ClassName)
		}
		for name, image := range c.Images {
			if !containerImageName.MatchString(name) || image.Dockerfile == "" {
				return fmt.Errorf("containers.%s.images.%s: expected a named Dockerfile image", c.ClassName, name)
			}
			image.Dockerfile = resolveDir(path, image.Dockerfile)
			c.Images[name] = image
		}
	}
	for name := range exports {
		if !classes[name] {
			return fmt.Errorf("exports.%s: export without a container is unsupported", name)
		}
	}
	return nil
}
