package imageformat

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

type Variant struct {
	Width  int    `json:"width"`
	Height int    `json:"height"`
	Fit    string `json:"fit"`
}

func ParseVariants(raw string) (map[string]Variant, error) {
	variants := map[string]Variant{"public": {Width: 992, Height: 992, Fit: "scale-down"}}
	if raw == "" {
		return variants, nil
	}
	var supplied map[string]Variant
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&supplied); err != nil {
		return nil, err
	}
	if decoder.Decode(new(any)) != io.EOF || len(supplied) > 32 {
		return nil, errors.New("expected at most 32 hosted image variants")
	}
	for name, variant := range supplied {
		if !ValidImageName(name) || name == "original" ||
			variant.Width <= 0 || variant.Height <= 0 || variant.Width > 8192 || variant.Height > 8192 ||
			variant.Width*variant.Height > 12_000_000 {
			return nil, errors.New("invalid hosted image variant name or dimensions")
		}
		switch variant.Fit {
		case "scale-down", "contain", "cover", "crop", "pad", "squeeze":
		default:
			return nil, errors.New("invalid hosted image variant fit")
		}
		variants[name] = variant
	}
	return variants, nil
}

func ValidImageName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for _, c := range name {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}
