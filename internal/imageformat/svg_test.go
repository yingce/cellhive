package imageformat

import (
	"bytes"
	"testing"
)

func TestSVGSanitizerDropsActiveContent(t *testing.T) {
	input := []byte(`<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" onload="bad()" viewBox="0 0 10 10">
	<script>bad()</script><foreignObject><p>bad</p></foreignObject>
	<defs><linearGradient id="local"/></defs><rect width="10" height="10" fill="url(#local)" />
	<path d="M0 0 L9 9" stroke="url(https://example.com/remote)" xlink:href="https://example.com/remote"/>
	</svg>`)
	out, err := SanitizeSVG(input)
	if err != nil {
		t.Fatal(err)
	}
	for _, unwanted := range []string{"onload", "script", "foreignObject", "https://example.com", "href"} {
		if bytes.Contains(out, []byte(unwanted)) {
			t.Fatalf("active content %q survived in %s", unwanted, out)
		}
	}
	if !bytes.Contains(out, []byte(`fill="url(#local)"`)) || !IsSVG(out) {
		t.Fatalf("lost safe SVG geometry: %s", out)
	}
}
