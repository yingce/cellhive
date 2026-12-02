package userruntime

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"image"
	"image/color"
	"image/gif"
	"image/png"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"cellhive/internal/bearertoken"

	"github.com/gen2brain/avif"
	"github.com/gen2brain/webp"
	"golang.org/x/image/font/gofont/goregular"
)

func TestInternalImagesRequiresInternalRole(t *testing.T) {
	key := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	processor := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/info" {
			t.Fatalf("unexpected processor path: %s", r.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	handler := InternalImages(key, processor)
	for _, tc := range []struct {
		name, method, role string
		status             int
	}{
		{"missing token", http.MethodPost, "", http.StatusUnauthorized},
		{"wrong role", http.MethodPost, "dispatch", http.StatusUnauthorized},
		{"wrong method", http.MethodGet, "internal", http.StatusMethodNotAllowed},
		{"internal request", http.MethodPost, "internal", http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "/info", nil)
			if tc.role != "" {
				if err := bearertoken.SetInternal(req, key, tc.role); err != nil {
					t.Fatal(err)
				}
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d", w.Code, tc.status)
			}
		})
	}
}

func TestImagesPipelineConvertsAndDrawsText(t *testing.T) {
	img := image.NewNRGBA(image.Rect(0, 0, 80, 48))
	var source bytes.Buffer
	if err := png.Encode(&source, img); err != nil {
		t.Fatal(err)
	}
	var body bytes.Buffer
	m := multipart.NewWriter(&body)
	program, err := m.CreateFormField("program")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(program, `{
	  "root":{"source":0,"operations":[
	    {"transform":{"width":40,"height":30,"fit":"squeeze"}},
	    {"draw":{"source":1,"text":{"content":"CellHive","size":10,"color":"#fff"}},"options":{"left":2,"top":2}}
	  ]},"output":{"format":"image/webp","quality":90}
	}`)
	for _, data := range [][]byte{source.Bytes(), goregular.TTF} {
		w, err := m.CreateFormField("source")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/output", &body)
	request.Header.Set("Content-Type", m.FormDataContentType())
	response := httptest.NewRecorder()
	serveImage(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("pipeline: %d %s", response.Code, response.Body.String())
	}
	got, format, err := image.Decode(response.Body)
	if err != nil || format != "webp" || got.Bounds().Size() != (image.Point{X: 40, Y: 30}) {
		t.Fatalf("output format=%q error=%v", format, err)
	}
	var visible int
	for y := 0; y < 30; y++ {
		for x := 0; x < 40; x++ {
			_, _, _, a := got.At(x, y).RGBA()
			if a > 0 {
				visible++
			}
		}
	}
	if visible == 0 || visible == 40*30 {
		t.Fatalf("text should make part of the canvas visible, got %d pixels", visible)
	}
}

func TestImagesAnimationAndFirstFrame(t *testing.T) {
	rect := image.Rect(0, 0, 8, 8)
	colors := color.Palette{color.Black, color.White}
	black, white := image.NewPaletted(rect, colors), image.NewPaletted(rect, colors)
	for i := range white.Pix {
		white.Pix[i] = 1
	}
	var source bytes.Buffer
	if err := gif.EncodeAll(&source, &gif.GIF{Image: []*image.Paletted{black, white}, Delay: []int{5, 9}}); err != nil {
		t.Fatal(err)
	}
	for _, format := range []string{"image/gif", "image/webp", "image/avif"} {
		t.Run(format, func(t *testing.T) {
			var encoded bytes.Buffer
			p := imagePipeline{sources: [][]byte{source.Bytes()}, operations: 12, pixels: 2000}
			program := imageProgram{Root: imageNode{Source: 0, Operations: []imageOp{{Transform: &imageTransform{Width: 4}}}}, Output: imageOutput{Format: format}}
			if err := p.encode(&encoded, program); err != nil {
				t.Fatal(err)
			}
			seq, err := decodeImageSequence(encoded.Bytes())
			if err != nil || len(seq.frames) != 2 || seq.frames[0].Bounds().Dx() != 4 || seq.delay[1] != 90 {
				t.Fatalf("animation: %d frames delays %v error %v", len(seq.frames), seq.delay, err)
			}
			encoded.Reset()
			p.pixels = 2000
			program.Output.Anim = new(bool)
			if err := p.encode(&encoded, program); err != nil {
				t.Fatal(err)
			}
			seq, err = decodeImageSequence(encoded.Bytes())
			if err != nil || len(seq.frames) > 0 {
				t.Fatalf("expected still output: %d frames error %v", len(seq.frames), err)
			}
		})
	}
}

func TestImagesGIFWebPLoopCount(t *testing.T) {
	palette := color.Palette{color.Black, color.White}
	first := image.NewPaletted(image.Rect(0, 0, 2, 2), palette)
	second := image.NewPaletted(first.Bounds(), palette)
	second.SetColorIndex(1, 1, 1)
	for _, tc := range []struct{ gif, webp int }{{-1, 1}, {0, 0}, {2, 3}} {
		t.Run(fmt.Sprint(tc.gif), func(t *testing.T) {
			var source bytes.Buffer
			if err := gif.EncodeAll(&source, &gif.GIF{
				Image: []*image.Paletted{first, second}, Delay: []int{10, 10}, LoopCount: tc.gif,
			}); err != nil {
				t.Fatal(err)
			}
			convert := func(source []byte, format string) []byte {
				t.Helper()
				pipeline := imagePipeline{sources: [][]byte{source}, operations: 12, pixels: 2000}
				var output bytes.Buffer
				if err := pipeline.encode(&output, imageProgram{Root: imageNode{Source: 0}, Output: imageOutput{Format: format}}); err != nil {
					t.Fatal(err)
				}
				return output.Bytes()
			}
			encoded := convert(source.Bytes(), "image/webp")
			got, err := webp.DecodeAll(bytes.NewReader(encoded))
			if err != nil {
				t.Fatal(err)
			}
			anim := bytes.Index(encoded, []byte("ANIM"))
			if anim < 0 || len(encoded)-anim < 14 {
				t.Fatal("WebP is missing its animation header")
			}
			count := int(binary.LittleEndian.Uint16(encoded[anim+12 : anim+14]))
			if len(got.Image) != 2 || count != tc.webp {
				t.Errorf("WebP has %d frames and loop count %d, want 2 frames and loop count %d", len(got.Image), count, tc.webp)
			}
			roundTrip, err := gif.DecodeAll(bytes.NewReader(convert(encoded, "image/gif")))
			if err != nil {
				t.Fatal(err)
			}
			if len(roundTrip.Image) != 2 || roundTrip.LoopCount != tc.gif {
				t.Errorf("GIF has %d frames and loop count %d, want 2 frames and loop count %d", len(roundTrip.Image), roundTrip.LoopCount, tc.gif)
			}
		})
	}
}

func TestImagesAVIFFiniteLoop(t *testing.T) {
	first := image.NewNRGBA(image.Rect(0, 0, 4, 4))
	second := image.NewNRGBA(first.Bounds())
	for y := 0; y < 4; y++ {
		for x := 0; x < 4; x++ {
			first.Set(x, y, color.White)
			second.Set(x, y, color.Black)
		}
	}
	var source, output bytes.Buffer
	animation := &avif.AVIF{Image: []image.Image{first, second}, Delay: []float64{0.1, 0.1}, LoopCount: 2}
	if err := avif.EncodeAll(&source, animation); err != nil {
		t.Fatal(err)
	}
	p := imagePipeline{sources: [][]byte{source.Bytes()}, operations: 12, pixels: 1000}
	program := imageProgram{Root: imageNode{Source: 0}, Output: imageOutput{Format: "image/gif"}}
	if err := p.encode(&output, program); err != nil {
		t.Fatal(err)
	}
	got, err := gif.DecodeAll(&output)
	if err != nil || len(got.Image) != 2 {
		t.Fatalf("bad output: %v, %v", got, err)
	}
	if got.LoopCount != 2 {
		t.Fatalf("converted AVIF finite repeat count 2 to GIF count %d (0 = infinite)", got.LoopCount)
	}
}

func TestImagesSegmentForeground(t *testing.T) {
	img := image.NewNRGBA(image.Rect(0, 0, 24, 24))
	for y := 0; y < 24; y++ {
		for x := 0; x < 24; x++ {
			c := color.NRGBA{R: 230, G: 230, B: 230, A: 255}
			if x >= 6 && y >= 6 && x < 18 && y < 18 {
				c = color.NRGBA{R: 200, G: 40, B: 40, A: 255}
			}
			img.SetNRGBA(x, y, c)
		}
	}
	output, err := transformImage(img, imageTransform{Segment: "foreground"})
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, background := output.At(0, 0).RGBA()
	_, _, _, foreground := output.At(12, 12).RGBA()
	if background != 0 || foreground != 65535 {
		t.Fatalf("unexpected alpha: background %d, foreground %d", background, foreground)
	}
}

func TestImagesSuspendedFormats(t *testing.T) {
	heic := []byte("\x00\x00\x00\x10ftypheic\x00\x00\x00\x00")
	w := httptest.NewRecorder()
	serveImage(w, httptest.NewRequest(http.MethodPost, "/info", bytes.NewReader(heic)))
	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("HEIC info status = %d", w.Code)
	}
	p := imagePipeline{sources: [][]byte{heic}, operations: 12, pixels: imagePixels}
	program := imageProgram{Output: imageOutput{Format: "image/png"}}
	if err := p.encode(io.Discard, program); err != errInvalidImage {
		t.Fatalf("HEIC processing error = %v", err)
	}
	if _, err := rasterizeText([]byte("wOF2\x00\x00\x00\x00\x00\x00\x00\x00"), imageText{Content: "test"}); err == nil {
		t.Fatal("accepted WOFF2 while the decoder is suspended")
	}
}

func TestImagesCompositeClearsOutsideSource(t *testing.T) {
	layer := image.NewNRGBA(image.Rect(0, 0, 1, 1))
	layer.SetNRGBA(0, 0, color.NRGBA{R: 255, A: 255})
	for _, tc := range []struct {
		mode         string
		center, want uint8
	}{
		{"in", 255, 255},
		{"out", 255, 0},
		{"out", 0, 255},
	} {
		base := image.NewNRGBA(image.Rect(2, 4, 5, 5))
		base.SetNRGBA(2, 4, color.NRGBA{A: 255})
		base.SetNRGBA(3, 4, color.NRGBA{A: tc.center})
		base.SetNRGBA(4, 4, color.NRGBA{A: 255})
		got, err := compositeImage(base, layer, imageDraw{Composite: tc.mode})
		if err != nil {
			t.Fatal(err)
		}
		want := [3]uint8{0, tc.want, 0}
		for x, alpha := range want {
			_, _, _, value := got.At(x, 0).RGBA()
			if uint8(value>>8) != alpha {
				t.Errorf("%s with backdrop alpha %d: pixel %d alpha = %d, want %d", tc.mode, tc.center, x, value>>8, alpha)
			}
		}
	}
}
