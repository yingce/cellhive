// Package imageformat recognizes and sanitizes SVG delivery payloads.
package imageformat

import (
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"strings"
)

const svgNamespace = "http://www.w3.org/2000/svg"

var svgTags = wordSet(`svg g defs symbol title desc path rect circle ellipse line polyline polygon
	text tspan linearGradient radialGradient stop clipPath mask pattern marker`)
var svgAttrs = wordSet(`id class x y x1 x2 y1 y2 dx dy cx cy r rx ry width height viewBox
	preserveAspectRatio d points transform fill fill-rule fill-opacity stroke stroke-width
	stroke-opacity stroke-dasharray stroke-dashoffset stroke-linecap stroke-linejoin stroke-miterlimit
	opacity display visibility clip-path clip-rule mask marker-start marker-mid marker-end
	gradientUnits gradientTransform spreadMethod offset stop-color stop-opacity fx fy fr
	patternUnits patternContentUnits patternTransform maskUnits maskContentUnits clipPathUnits
	markerWidth markerHeight markerUnits refX refY orient font-family font-size font-weight
	font-style text-anchor dominant-baseline alignment-baseline letter-spacing word-spacing textLength
	lengthAdjust vector-effect shape-rendering`)

func wordSet(s string) map[string]bool {
	set := make(map[string]bool)
	for _, word := range strings.Fields(s) {
		set[word] = true
	}
	return set
}

func IsSVG(data []byte) bool {
	d := xml.NewDecoder(bytes.NewReader(data))
	for {
		t, err := d.Token()
		if err != nil {
			return false
		}
		switch v := t.(type) {
		case xml.Directive:
			return false
		case xml.CharData:
			if len(bytes.TrimSpace(v)) > 0 {
				return false
			}
		case xml.StartElement:
			return v.Name.Local == "svg" && (v.Name.Space == svgNamespace || v.Name.Space == "")
		}
	}
}

// SanitizeSVG emits a standalone document from a shape and attribute allowlist.
// URL-valued attributes may reference fragments in the same image only.
func SanitizeSVG(data []byte) ([]byte, error) {
	if !IsSVG(data) {
		return nil, errors.New("invalid SVG document")
	}
	d := xml.NewDecoder(bytes.NewReader(data))
	var buf bytes.Buffer
	out := xml.NewEncoder(&buf)
	depth, skipped := 0, 0
	rootSeen := false
	for {
		t, err := d.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		switch v := t.(type) {
		case xml.StartElement:
			depth++
			if depth > 64 || (depth == 1 && rootSeen) {
				return nil, errors.New("invalid SVG nesting")
			}
			if skipped > 0 {
				skipped++
				continue
			}
			if !svgTags[v.Name.Local] || (v.Name.Space != "" && v.Name.Space != svgNamespace) {
				skipped = 1
				continue
			}
			v.Name.Space = ""
			attr := []xml.Attr{}
			if depth == 1 {
				rootSeen = true
				attr = append(attr, xml.Attr{Name: xml.Name{Local: "xmlns"}, Value: svgNamespace})
			}
			for _, a := range v.Attr {
				if a.Name.Space == "" && svgAttrs[a.Name.Local] && svgAttributeValue(a.Value) {
					attr = append(attr, a)
				}
			}
			v.Attr = attr
			t = v
		case xml.EndElement:
			depth--
			if skipped > 0 {
				skipped--
				continue
			}
			t = xml.EndElement{Name: xml.Name{Local: v.Name.Local}}
		case xml.CharData:
			if skipped != 0 || depth == 0 {
				continue
			}
		default:
			continue
		}
		if err := out.EncodeToken(t); err != nil {
			return nil, err
		}
	}
	if depth != 0 || !rootSeen {
		return nil, errors.New("incomplete SVG document")
	}
	if err := out.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func svgAttributeValue(s string) bool {
	lower := strings.ToLower(strings.TrimSpace(s))
	if strings.ContainsAny(lower, "\\<>") || strings.Contains(lower, "javascript:") || strings.Contains(lower, "data:") {
		return false
	}
	if strings.Contains(lower, "url") {
		id, ok := strings.CutPrefix(lower, "url(#")
		if !ok || !strings.HasSuffix(id, ")") {
			return false
		}
		id = strings.TrimSuffix(id, ")")
		return id != "" && strings.IndexFunc(id, func(r rune) bool {
			return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || strings.ContainsRune("-_.:", r))
		}) == -1
	}
	return true
}
