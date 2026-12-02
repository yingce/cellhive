package userruntime

import (
	"bytes"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"cellhive/internal/bearertoken"
	"cellhive/internal/imageformat"

	"github.com/gen2brain/avif"
	"github.com/gen2brain/webp"
	"golang.org/x/image/draw"
	_ "golang.org/x/image/tiff"
)

const (
	imageBytes  = 20_000_000
	imagePixels = 12_000_000
	imageSide   = 8192
)

type imageTransform struct {
	Width, Height int
	Fit, Flip     string
	Background    string
	Blur, Sharpen float64
	Brightness    *float64
	Contrast      *float64
	Gamma         *float64
	Saturation    *float64
	Border        *imageBorder
	Trim, Gravity json.RawMessage
	Rotate        int
	Segment       string
}

type imageOutput struct {
	Format     string `json:"format"`
	Quality    int    `json:"quality"`
	Background string `json:"background"`
	Anim       *bool  `json:"anim"`
}

// StartImages starts a loopback-only bridge for the trusted workerd service.
func StartImages() (address, token string, processor http.Handler, closeServer func() error, err error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return "", "", nil, nil, err
	}
	token = rand.Text()
	work := make(chan struct{}, 2)
	processor = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || (r.URL.Path != "/info" && r.URL.Path != "/output" && r.URL.Path != "/variant") {
			http.NotFound(w, r)
			return
		}
		select {
		case work <- struct{}{}:
			defer func() { <-work }()
		default:
			http.Error(w, "image processor busy", http.StatusServiceUnavailable)
			return
		}
		serveImage(w, r)
	})
	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			processor.ServeHTTP(w, r)
		}),
		ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second,
		IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8 << 10,
	}
	go func() { _ = server.Serve(listener) }()
	return listener.Addr().String(), token, processor, server.Close, nil
}

// InternalImages exposes only the two processing operations used by DO hosts.
func InternalImages(key string, processor http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		now := time.Now()
		if bearertoken.VerifyInternal(r.Header, key, "internal", now) != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		controller := http.NewResponseController(w)
		_ = controller.SetReadDeadline(now.Add(10 * time.Second))
		_ = controller.SetWriteDeadline(now.Add(30 * time.Second))
		defer controller.SetReadDeadline(time.Time{})
		defer controller.SetWriteDeadline(time.Time{})
		processor.ServeHTTP(w, r)
	})
}

func serveImage(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/output" {
		serveImageProgram(w, r)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, imageBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "image body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "could not read image", http.StatusBadRequest)
		return
	}
	if r.URL.Path == "/info" && imageformat.IsSVG(data) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"format":"image/svg+xml"}`)
		return
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		http.Error(w, "source is not a supported image", http.StatusUnprocessableEntity)
		return
	}
	if !imageSizeAllowed(cfg.Width, cfg.Height) {
		http.Error(w, "image dimensions exceed limits", http.StatusRequestEntityTooLarge)
		return
	}
	if r.URL.Path == "/variant" {
		serveHostedImageVariant(w, data, cfg, format, r.Header.Get("X-CellHive-Images-Variant"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"format": "image/" + format, "width": cfg.Width, "height": cfg.Height, "fileSize": len(data),
	})
}

func serveHostedImageVariant(w http.ResponseWriter, data []byte, cfg image.Config, format, raw string) {
	var variant imageformat.Variant
	if unmarshalImageOptions([]byte(raw), &variant) != nil || !imageSizeAllowed(variant.Width, variant.Height) {
		http.Error(w, "invalid hosted image variant", http.StatusBadRequest)
		return
	}
	mime := "image/" + format
	if format == "tiff" {
		mime = "image/webp"
	}
	w.Header().Set("Cache-Control", "private, no-store")
	if mime == "image/"+format && variant.Fit == "scale-down" && cfg.Width <= variant.Width && cfg.Height <= variant.Height {
		w.Header().Set("Content-Type", mime)
		_, _ = w.Write(data)
		return
	}
	pipe := imagePipeline{sources: [][]byte{data}, operations: 12, pixels: 36_000_000}
	program := imageProgram{
		Root: imageNode{Operations: []imageOp{{Transform: &imageTransform{
			Width: variant.Width, Height: variant.Height, Fit: variant.Fit,
		}}}},
		Output: imageOutput{Format: mime},
	}
	var encoded bytes.Buffer
	if err := pipe.encode(&encoded, program); err != nil {
		http.Error(w, "could not generate hosted image variant", http.StatusUnprocessableEntity)
		return
	}
	w.Header().Set("Content-Type", mime)
	_, _ = encoded.WriteTo(w)
}

func validImageOutput(output imageOutput) bool {
	if output.Quality < 0 || output.Quality > 100 {
		return false
	}
	switch output.Format {
	case "image/jpeg", "image/png", "image/gif", "image/webp", "image/avif", "rgb", "rgba":
		return true
	}
	return false
}

func encodeImage(w io.Writer, img image.Image, output imageOutput) error {
	quality := output.Quality
	if quality == 0 {
		quality = 85
	}
	switch output.Format {
	case "image/jpeg":
		return jpeg.Encode(w, img, &jpeg.Options{Quality: quality})
	case "image/png":
		return png.Encode(w, img)
	case "image/gif":
		return gif.Encode(w, img, nil)
	case "image/webp":
		return webp.Encode(w, img, webp.Options{Quality: quality, Method: 2})
	case "image/avif":
		return avif.Encode(w, img, avif.Options{Quality: quality, QualityAlpha: quality, Speed: avif.DefaultSpeed})
	case "rgb", "rgba":
		channels := 3
		if output.Format == "rgba" {
			channels = 4
		}
		bounds := img.Bounds()
		row := make([]byte, bounds.Dx()*channels)
		for y := bounds.Min.Y; y < bounds.Max.Y; y++ {
			for x := bounds.Min.X; x < bounds.Max.X; x++ {
				c := color.NRGBAModel.Convert(img.At(x, y)).(color.NRGBA)
				i := (x - bounds.Min.X) * channels
				row[i], row[i+1], row[i+2] = c.R, c.G, c.B
				if channels == 4 {
					row[i+3] = c.A
				}
			}
			if _, err := w.Write(row); err != nil {
				return err
			}
		}
		return nil
	default:
		return errors.New("unsupported image output format")
	}
}

func imageSizeAllowed(width, height int) bool {
	return width > 0 && height > 0 && width <= imageSide && height <= imageSide && width*height <= imagePixels
}

func resizeImage(img image.Image, t imageTransform) (image.Image, error) {
	src := img.Bounds()
	gx, gy, centered, err := parseImageGravity(t.Gravity, img)
	if err != nil {
		return nil, err
	}
	if !imageSizeAllowed(src.Dx(), src.Dy()) || t.Width < 0 || t.Width > imageSide || t.Height < 0 || t.Height > imageSide {
		return nil, errors.New("image dimensions exceed limits")
	}
	width, height := t.Width, t.Height
	if width == 0 && height == 0 {
		return img, nil
	}
	rounded := func(value float64) int { return max(1, int(math.Round(value))) }
	if width == 0 {
		width = rounded(float64(height) * float64(src.Dx()) / float64(src.Dy()))
	}
	if height == 0 {
		height = rounded(float64(width) * float64(src.Dy()) / float64(src.Dx()))
	}
	scaleX, scaleY := float64(width)/float64(src.Dx()), float64(height)/float64(src.Dy())
	target := image.Rect(0, 0, width, height)
	switch t.Fit {
	case "", "scale-down", "contain", "inside", "pad":
		scale := min(scaleX, scaleY)
		if t.Fit == "" || t.Fit == "scale-down" {
			scale = min(1, scale)
		}
		w, h := rounded(float64(src.Dx())*scale), rounded(float64(src.Dy())*scale)
		target = image.Rect(0, 0, w, h)
		if t.Fit == "pad" {
			target = target.Add(image.Pt((width-w)/2, (height-h)/2))
		} else {
			width, height = w, h
		}
	case "cover", "crop":
		if t.Fit == "crop" {
			width, height = min(width, src.Dx()), min(height, src.Dy())
			target = image.Rect(0, 0, width, height)
			scaleX, scaleY = float64(width)/float64(src.Dx()), float64(height)/float64(src.Dy())
		}
		scale := max(scaleX, scaleY)
		w, h := rounded(float64(width)/scale), rounded(float64(height)/scale)
		x, y := int(math.Round(float64(src.Dx()-w)*gx)), int(math.Round(float64(src.Dy()-h)*gy))
		if centered {
			x, y = int(math.Round(float64(src.Dx())*gx-float64(w)/2)), int(math.Round(float64(src.Dy())*gy-float64(h)/2))
		}
		from := src.Min.Add(image.Pt(min(max(0, x), src.Dx()-w), min(max(0, y), src.Dy()-h)))
		src = image.Rectangle{Min: from, Max: from.Add(image.Pt(w, h))}
	case "fill", "squeeze":
	case "outside":
		scale := max(scaleX, scaleY)
		width, height = rounded(float64(src.Dx())*scale), rounded(float64(src.Dy())*scale)
		target = image.Rect(0, 0, width, height)
	default:
		return nil, errors.New("unsupported image fit")
	}
	if !imageSizeAllowed(width, height) {
		return nil, errors.New("output dimensions exceed limits")
	}
	if src == img.Bounds() && target == image.Rect(0, 0, src.Dx(), src.Dy()) && width == src.Dx() && height == src.Dy() {
		return img, nil
	}
	dst := image.NewNRGBA(image.Rect(0, 0, width, height))
	draw.CatmullRom.Scale(dst, target, img, src, draw.Src, nil)
	return dst, nil
}

// ImageDeliveryPath is the reserved public route for signed downloads and direct uploads.
const ImageDeliveryPath = "/_cellhive/images/ticket"

// HostedImagesDelivery handles public image tickets before adaptive Worker routing.
func HostedImagesDelivery(cfg Config) http.Handler {
	client := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		target := strings.TrimRight(cfg.CellURL, "/") + "/v1/internal/images/hosted/ticket?" +
			url.Values{"token": {r.URL.Query().Get("token")}}.Encode()
		r.Body = http.MaxBytesReader(w, r.Body, imageBytes+(64<<10))
		req, err := http.NewRequestWithContext(r.Context(), r.Method, target, r.Body)
		if err != nil {
			http.Error(w, "image delivery unavailable", http.StatusBadGateway)
			return
		}
		token, err := bearertoken.MintInternal(cfg.CellToken, "internal", "user-runtime-images", time.Now())
		if err != nil {
			http.Error(w, "image delivery unavailable", http.StatusBadGateway)
			return
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
		resp, err := client.Do(req)
		if err != nil {
			http.Error(w, "image delivery unavailable", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		if variant := resp.Header.Get("X-CellHive-Images-Variant"); resp.StatusCode == http.StatusOK && variant != "" {
			req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, "http://"+cfg.ImagesAddr+"/variant", resp.Body)
			if err != nil {
				http.Error(w, "image variant unavailable", 502)
				return
			}
			req.Header.Set("Authorization", "Bearer "+cfg.ImagesToken)
			req.Header.Set("X-CellHive-Images-Variant", variant)
			converted, err := client.Do(req)
			if err != nil {
				http.Error(w, "image variant unavailable", 502)
				return
			}
			defer converted.Body.Close()
			resp = converted
		}
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		for _, key := range []string{"Content-Security-Policy", "X-Content-Type-Options"} {
			if value := resp.Header.Get(key); value != "" {
				w.Header().Set(key, value)
			}
		}
		w.Header().Set("Cache-Control", "private, no-store")
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	})
}
