package userruntime

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	stdDraw "image/draw"
	"io"
	"math"
	"mime"
	"mime/multipart"
	"net/http"
	"strconv"
	"strings"

	"github.com/disintegration/imaging"
	"github.com/gen2brain/avif"
	"github.com/gen2brain/webp"
	"golang.org/x/image/colornames"
	"golang.org/x/image/font"
	"golang.org/x/image/font/opentype"
	"golang.org/x/image/math/fixed"
)

type imageProgram struct {
	Root   imageNode   `json:"root"`
	Output imageOutput `json:"output"`
}

type imageNode struct {
	Source     int        `json:"source"`
	Text       *imageText `json:"text,omitempty"`
	Operations []imageOp  `json:"operations,omitempty"`
}

type imageText struct {
	Content string  `json:"content"`
	Size    float64 `json:"size,omitempty"`
	Color   string  `json:"color,omitempty"`
}

type imageOp struct {
	Transform *imageTransform `json:"transform,omitempty"`
	Draw      *imageNode      `json:"draw,omitempty"`
	Options   imageDraw       `json:"options,omitempty"`
}

type imageDraw struct {
	Opacity   *float64        `json:"opacity,omitempty"`
	Composite string          `json:"composite,omitempty"`
	Top       *int            `json:"top,omitempty"`
	Left      *int            `json:"left,omitempty"`
	Bottom    *int            `json:"bottom,omitempty"`
	Right     *int            `json:"right,omitempty"`
	Repeat    json.RawMessage `json:"repeat,omitempty"`
}

type imageBorder struct {
	Color                    string
	Width                    int
	Top, Bottom, Left, Right int
}

type imageTrim struct {
	Top, Bottom, Left, Right int
	Width, Height            int
	Border                   json.RawMessage
}

type imageGravity struct {
	X, Y *float64
	Mode string
}

func serveImageProgram(w http.ResponseWriter, r *http.Request) {
	_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || params["boundary"] == "" {
		http.Error(w, "invalid image program", 400)
		return
	}
	reader := multipart.NewReader(http.MaxBytesReader(w, r.Body, 48<<20), params["boundary"])
	part, err := reader.NextRawPart()
	if err != nil || part.FormName() != "program" {
		http.Error(w, "missing image program", 400)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(part, (24<<10)+1))
	var program imageProgram
	if err != nil || len(raw) > 24<<10 || unmarshalImageOptions(raw, &program) != nil || !validImageOutput(program.Output) {
		http.Error(w, "unsupported image options", 400)
		return
	}

	var sources [][]byte
	for {
		part, err := reader.NextRawPart()
		if err == io.EOF {
			break
		}
		if err != nil || part.FormName() != "source" || len(sources) >= 8 {
			http.Error(w, "invalid image sources", 400)
			return
		}
		b, err := io.ReadAll(io.LimitReader(part, imageBytes+1))
		if err != nil || len(b) > imageBytes {
			http.Error(w, "image body too large", 413)
			return
		}
		sources = append(sources, b)
	}

	pipeline := imagePipeline{sources: sources, operations: 12, pixels: 36_000_000}
	var out bytes.Buffer
	err = pipeline.encode(&out, program)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, errInvalidImage) {
			status = http.StatusUnprocessableEntity
		}
		http.Error(w, err.Error(), status)
		return
	}

	contentType := program.Output.Format
	if contentType == "rgb" || contentType == "rgba" {
		contentType = "application/octet-stream"
	}
	w.Header().Set("Content-Type", contentType)
	_, _ = out.WriteTo(w)
}

func unmarshalImageOptions(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return errors.New("unexpected data after image options")
	}
	return nil
}

type imagePipeline struct {
	sources    [][]byte
	operations int
	pixels     int
}

var errInvalidImage = errors.New("source is not a supported image")

func (p *imagePipeline) encode(out io.Writer, program imageProgram) error {
	root, output := program.Root, program.Output
	if root.Source < 0 || root.Source >= len(p.sources) {
		return errors.New("missing image program source")
	}
	if root.Text == nil && (output.Anim == nil || *output.Anim) &&
		(output.Format == "image/gif" || output.Format == "image/webp" || output.Format == "image/avif") {
		seq, err := decodeImageSequence(p.sources[root.Source])
		if err != nil {
			return err
		}
		if len(seq.frames) > 1 {
			for i, frame := range seq.frames {
				p.operations = 12
				img, err := p.render(root, 0, frame)
				if err != nil {
					return err
				}
				if output.Background != "" {
					img, err = imageBackground(img, output.Background)
					if err != nil {
						return err
					}
				}
				seq.frames[i] = img
			}
			return encodeImageSequence(out, seq, output)
		}
	}
	img, err := p.render(root, 0, nil)
	if err == nil && output.Background != "" {
		img, err = imageBackground(img, output.Background)
	}
	if err != nil {
		return err
	}
	return encodeImage(out, img, output)
}

func (p *imagePipeline) render(node imageNode, depth int, frame image.Image) (image.Image, error) {
	if depth > 4 || node.Source < 0 || node.Source >= len(p.sources) || p.operations < len(node.Operations) {
		return nil, errors.New("image program exceeds limits")
	}
	p.operations -= len(node.Operations)
	var img image.Image
	var err error
	source := p.sources[node.Source]
	if frame != nil {
		img = frame
	} else if node.Text != nil {
		img, err = rasterizeText(source, *node.Text)
	} else {
		config, format, probeErr := image.DecodeConfig(bytes.NewReader(source))
		if probeErr != nil {
			return nil, errInvalidImage
		}
		if !imageSizeAllowed(config.Width, config.Height) || config.Width*config.Height > p.pixels {
			return nil, errors.New("source dimensions exceed image limits")
		}
		switch format {
		case "avif":
			img, err = avif.Decode(bytes.NewReader(source), avif.Options{AutoRotate: true})
		case "webp":
			img, err = webp.Decode(bytes.NewReader(source), webp.Options{AutoRotate: true})
		default:
			img, err = imaging.Decode(bytes.NewReader(source), imaging.AutoOrientation(true))
		}
		if err != nil {
			return nil, errInvalidImage
		}
	}
	if err != nil {
		return nil, err
	}
	if err := p.charge(img); err != nil {
		return nil, err
	}
	for _, op := range node.Operations {
		switch {
		case op.Transform != nil && op.Draw == nil:
			img, err = transformImage(img, *op.Transform)
		case op.Draw != nil && op.Transform == nil:
			layer, renderErr := p.render(*op.Draw, depth+1, nil)
			if renderErr != nil {
				return nil, renderErr
			}
			img, err = compositeImage(img, layer, op.Options)
		default:
			return nil, errors.New("invalid image operation")
		}
		if err != nil {
			return nil, err
		}
		if err := p.charge(img); err != nil {
			return nil, err
		}
	}
	return img, nil
}

func (p *imagePipeline) charge(img image.Image) error {
	w, h := img.Bounds().Dx(), img.Bounds().Dy()
	if !imageSizeAllowed(w, h) || w*h > p.pixels {
		return errors.New("image program exceeds pixel budget")
	}
	p.pixels -= w * h
	return nil
}

func transformImage(img image.Image, t imageTransform) (image.Image, error) {
	if t.Segment != "" {
		if t.Segment != "foreground" {
			return nil, errors.New("unsupported image segmentation")
		}
		img = segmentForeground(img)
	}
	if t.Flip != "" && !strings.Contains(" h v hv ", " "+t.Flip+" ") {
		return nil, errors.New("unsupported image flip")
	}
	switch t.Rotate {
	case 0:
	case 90:
		img = imaging.Rotate270(img)
	case 180:
		img = imaging.Rotate180(img)
	case 270:
		img = imaging.Rotate90(img)
	default:
		return nil, errors.New("invalid image rotation")
	}
	if strings.Contains(t.Flip, "h") {
		img = imaging.FlipH(img)
	}
	if strings.Contains(t.Flip, "v") {
		img = imaging.FlipV(img)
	}
	if len(t.Trim) > 0 {
		var err error
		img, err = trimImage(img, t.Trim)
		if err != nil {
			return nil, err
		}
	}
	img, err := resizeImage(img, t)
	if err != nil {
		return nil, err
	}
	if t.Background != "" {
		img, err = imageBackground(img, t.Background)
		if err != nil {
			return nil, err
		}
	}
	if t.Blur < 0 || t.Blur > 20 || t.Sharpen < 0 || t.Sharpen > 10 {
		return nil, errors.New("image blur or sharpen exceeds limits")
	}
	if t.Blur > 0 {
		img = imaging.Blur(img, t.Blur)
	}
	if t.Sharpen > 0 {
		img = imaging.Sharpen(img, t.Sharpen)
	}
	if t.Brightness != nil || t.Contrast != nil || t.Saturation != nil {
		brightness, contrast, saturation := 1.0, 1.0, 1.0
		if t.Brightness != nil {
			brightness = *t.Brightness
		}
		if t.Contrast != nil {
			contrast = *t.Contrast
		}
		if t.Saturation != nil {
			saturation = *t.Saturation
		}
		if min(brightness, contrast, saturation) < 0 || max(brightness, contrast, saturation) > 10 {
			return nil, errors.New("invalid image adjustment")
		}
		img = imaging.AdjustFunc(img, func(c color.NRGBA) color.NRGBA {
			r, g, b := float64(c.R), float64(c.G), float64(c.B)
			gray := .2126*r + .7152*g + .0722*b
			mapChannel := func(v float64) uint8 {
				v = 127.5 + contrast*((gray+saturation*(v-gray))*brightness-127.5)
				return uint8(math.Round(max(0, min(255, v))))
			}
			return color.NRGBA{R: mapChannel(r), G: mapChannel(g), B: mapChannel(b), A: c.A}
		})
	}
	if t.Gamma != nil {
		if *t.Gamma <= 0 || *t.Gamma > 10 {
			return nil, errors.New("invalid image gamma")
		}
		img = imaging.AdjustGamma(img, *t.Gamma)
	}
	if t.Border != nil {
		return addImageBorder(img, *t.Border)
	}
	return img, nil
}

func imageBackground(img image.Image, value string) (image.Image, error) {
	c, err := imageColor(value)
	if err != nil {
		return nil, err
	}
	rect := image.Rect(0, 0, img.Bounds().Dx(), img.Bounds().Dy())
	dst := image.NewNRGBA(rect)
	stdDraw.Draw(dst, rect, image.NewUniform(c), image.Point{}, stdDraw.Src)
	stdDraw.Draw(dst, rect, img, img.Bounds().Min, stdDraw.Over)
	return dst, nil
}

func imageColor(value string) (color.NRGBA, error) {
	value = strings.ToLower(strings.TrimSpace(value))
	if c, ok := colornames.Map[value]; ok {
		return color.NRGBAModel.Convert(c).(color.NRGBA), nil
	}
	if value == "transparent" {
		return color.NRGBA{}, nil
	}
	if strings.HasPrefix(value, "#") {
		raw := value[1:]
		if len(raw) == 3 || len(raw) == 4 {
			var expanded strings.Builder
			for i := range raw {
				expanded.WriteByte(raw[i])
				expanded.WriteByte(raw[i])
			}
			raw = expanded.String()
		}
		b, err := hex.DecodeString(raw)
		if err == nil && (len(b) == 3 || len(b) == 4) {
			c := color.NRGBA{R: b[0], G: b[1], B: b[2], A: 255}
			if len(b) == 4 {
				c.A = b[3]
			}
			return c, nil
		}
	}
	if strings.HasPrefix(value, "rgb(") || strings.HasPrefix(value, "rgba(") {
		if strings.HasSuffix(value, ")") {
			f := strings.Split(value[strings.IndexByte(value, '(')+1:len(value)-1], ",")
			if len(f) == 3 || len(f) == 4 {
				rgb := [4]uint8{0, 0, 0, 255}
				for i, part := range f {
					limit := 255.0
					if i == 3 {
						limit = 1
					}
					n, err := strconv.ParseFloat(strings.TrimSpace(part), 64)
					if err != nil || math.IsNaN(n) || n < 0 || n > limit {
						return color.NRGBA{}, errors.New("invalid image color")
					}
					rgb[i] = uint8(math.Round(n * 255 / limit))
				}
				return color.NRGBA{R: rgb[0], G: rgb[1], B: rgb[2], A: rgb[3]}, nil
			}
		}
	}
	return color.NRGBA{}, errors.New("invalid image color")
}

func addImageBorder(img image.Image, opt imageBorder) (image.Image, error) {
	if opt.Width != 0 {
		opt.Left, opt.Right, opt.Top, opt.Bottom = opt.Width, opt.Width, opt.Width, opt.Width
	}
	if min(opt.Left, opt.Right, opt.Top, opt.Bottom) < 0 || max(opt.Left, opt.Right, opt.Top, opt.Bottom) > imageSide {
		return nil, errors.New("invalid image border dimensions")
	}
	rect := image.Rect(0, 0, img.Bounds().Dx()+opt.Left+opt.Right, img.Bounds().Dy()+opt.Top+opt.Bottom)
	if !imageSizeAllowed(rect.Dx(), rect.Dy()) {
		return nil, errors.New("image border exceeds output limits")
	}
	c := color.NRGBA{A: 255}
	if opt.Color != "" {
		var err error
		c, err = imageColor(opt.Color)
		if err != nil {
			return nil, err
		}
	}
	dst := image.NewNRGBA(rect)
	stdDraw.Draw(dst, rect, image.NewUniform(c), image.Point{}, stdDraw.Src)
	rect = image.Rect(opt.Left, opt.Top, opt.Left+img.Bounds().Dx(), opt.Top+img.Bounds().Dy())
	stdDraw.Draw(dst, rect, img, img.Bounds().Min, stdDraw.Over)
	return dst, nil
}

func trimImage(img image.Image, raw json.RawMessage) (image.Image, error) {
	var opt imageTrim
	if string(raw) == `"border"` {
		opt.Border = json.RawMessage(`true`)
	} else if err := unmarshalImageOptions(raw, &opt); err != nil {
		return nil, errors.New("invalid image trim")
	}
	bounds := img.Bounds()
	if min(opt.Left, opt.Right, opt.Top, opt.Bottom, opt.Width, opt.Height) < 0 ||
		max(opt.Left, opt.Right, opt.Top, opt.Bottom, opt.Width, opt.Height) > imageSide {
		return nil, errors.New("invalid image trim dimensions")
	}
	rect := image.Rectangle{Min: bounds.Min.Add(image.Pt(opt.Left, opt.Top)), Max: bounds.Max.Sub(image.Pt(opt.Right, opt.Bottom))}
	if opt.Width > 0 {
		rect.Max.X = min(rect.Max.X, rect.Min.X+opt.Width)
	}
	if opt.Height > 0 {
		rect.Max.Y = min(rect.Max.Y, rect.Min.Y+opt.Height)
	}
	if !rect.In(bounds) || rect.Empty() {
		return nil, errors.New("empty image trim")
	}
	if len(opt.Border) != 0 && string(opt.Border) != "false" {
		var border struct {
			Color     string
			Tolerance *float64
			Keep      int
		}
		if string(opt.Border) != "true" && unmarshalImageOptions(opt.Border, &border) != nil {
			return nil, errors.New("invalid image trim border")
		}
		tolerance := 0.0
		if border.Tolerance != nil {
			tolerance = *border.Tolerance
		}
		if tolerance < 0 || tolerance > 255 || border.Keep < 0 || border.Keep > imageSide {
			return nil, errors.New("invalid image trim border")
		}
		match := color.NRGBAModel.Convert(img.At(rect.Min.X, rect.Min.Y)).(color.NRGBA)
		if border.Color != "" {
			var err error
			match, err = imageColor(border.Color)
			if err != nil {
				return nil, err
			}
		}
		var content image.Rectangle
		for y := rect.Min.Y; y < rect.Max.Y; y++ {
			for x := rect.Min.X; x < rect.Max.X; x++ {
				c := color.NRGBAModel.Convert(img.At(x, y)).(color.NRGBA)
				if (c.A != 0 || match.A != 0) &&
					max(math.Abs(float64(c.R)-float64(match.R)), math.Abs(float64(c.G)-float64(match.G)),
						math.Abs(float64(c.B)-float64(match.B)), math.Abs(float64(c.A)-float64(match.A))) > tolerance {
					content = content.Union(image.Rect(x, y, x+1, y+1))
				}
			}
		}
		if !content.Empty() {
			rect = content.Inset(-border.Keep).Intersect(rect)
		}
	}
	return imaging.Crop(img, rect), nil
}

func rasterizeText(raw []byte, opt imageText) (image.Image, error) {
	if len(raw) < 12 || len(raw) > 2<<20 || len(opt.Content) > 4096 ||
		opt.Size < 0 || opt.Size > 256 || strings.Count(opt.Content, "\n") > 32 {
		return nil, errors.New("image text or font exceeds limits")
	}
	size := opt.Size
	if size == 0 {
		size = 12
	}
	switch string(raw[:4]) {
	case "wOFF":
		font, err := decodeWOFF(raw)
		if err != nil {
			return nil, err
		}
		raw = font
	case "wOF2":
		return nil, errors.New("WOFF2 fonts are temporarily unsupported")
	}
	f, err := opentype.Parse(raw)
	if err != nil {
		return nil, errors.New("invalid image font")
	}
	face, err := opentype.NewFace(f, &opentype.FaceOptions{Size: size, DPI: 72, Hinting: font.HintingNone})
	if err != nil {
		return nil, errors.New("invalid image font")
	}
	defer face.Close()
	c := color.NRGBA{A: 255}
	if opt.Color != "" {
		var err error
		c, err = imageColor(opt.Color)
		if err != nil {
			return nil, err
		}
	}
	lines := strings.Split(opt.Content, "\n")
	metrics := face.Metrics()
	lineHeight := max(1, metrics.Height.Ceil())
	left, right := 0, 0
	for _, line := range lines {
		bounds, width := font.BoundString(face, line)
		left = min(left, bounds.Min.X.Floor())
		right = max(right, bounds.Max.X.Ceil(), width.Ceil())
	}
	width, height := max(1, right-left), max(lineHeight*len(lines), metrics.Ascent.Ceil()+metrics.Descent.Ceil())
	if !imageSizeAllowed(width, height) {
		return nil, errors.New("image text output exceeds limits")
	}
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	d := font.Drawer{Dst: img, Src: image.NewUniform(c), Face: face}
	for i, line := range lines {
		d.Dot = fixed.P(-left, i*lineHeight+metrics.Ascent.Ceil())
		d.DrawString(line)
	}
	return img, nil
}

func compositeImage(base, layer image.Image, d imageDraw) (image.Image, error) {
	for _, offset := range []*int{d.Top, d.Bottom, d.Left, d.Right} {
		if offset != nil && (*offset < -imageSide || *offset > imageSide) {
			return nil, errors.New("image overlay offset exceeds limits")
		}
	}
	opacity := 1.0
	if d.Opacity != nil {
		opacity = *d.Opacity
		if opacity < 0 || opacity > 1 {
			return nil, errors.New("invalid image overlay opacity")
		}
	}
	mode := d.Composite
	if mode == "" {
		mode = "over"
	}
	switch mode {
	case "over", "in", "atop", "out", "xor", "lighter":
	default:
		return nil, errors.New("unsupported image composite")
	}
	repeatX, repeatY := false, false
	switch string(d.Repeat) {
	case "", "false", "null":
	case "true", `"repeat"`:
		repeatX, repeatY = true, true
	case `"x"`, `"repeat-x"`:
		repeatX = true
	case `"y"`, `"repeat-y"`:
		repeatY = true
	default:
		return nil, errors.New("invalid image repeat")
	}
	bw, bh := base.Bounds().Dx(), base.Bounds().Dy()
	lw, lh := layer.Bounds().Dx(), layer.Bounds().Dy()
	x, y := (bw-lw)/2, (bh-lh)/2
	if d.Left != nil {
		x = *d.Left
	} else if d.Right != nil {
		x = bw - lw - *d.Right
	}
	if d.Top != nil {
		y = *d.Top
	} else if d.Bottom != nil {
		y = bh - lh - *d.Bottom
	}
	dst := image.NewNRGBA(image.Rect(0, 0, bw, bh))
	if mode != "in" && mode != "out" {
		stdDraw.Draw(dst, dst.Bounds(), base, base.Bounds().Min, stdDraw.Src)
	}
	xMin, xMax, yMin, yMax := max(0, x), min(bw, x+lw), max(0, y), min(bh, y+lh)
	if repeatX {
		xMin, xMax = 0, bw
	}
	if repeatY {
		yMin, yMax = 0, bh
	}
	if mode == "over" && !repeatX && !repeatY {
		rect := image.Rect(x, y, x+lw, y+lh)
		stdDraw.DrawMask(dst, rect, layer, layer.Bounds().Min,
			image.NewUniform(color.Alpha{A: uint8(math.Round(255 * opacity))}), image.Point{}, stdDraw.Over)
		return dst, nil
	}
	for dy := yMin; dy < yMax; dy++ {
		for dx := xMin; dx < xMax; dx++ {
			sx := layer.Bounds().Min.X + ((dx-x)%lw+lw)%lw
			sy := layer.Bounds().Min.Y + ((dy-y)%lh+lh)%lh
			dst.SetNRGBA(dx, dy, compositePixel(base.At(base.Bounds().Min.X+dx, base.Bounds().Min.Y+dy), layer.At(sx, sy), opacity, mode))
		}
	}
	return dst, nil
}

func compositePixel(dst color.Color, src color.Color, opacity float64, mode string) color.NRGBA {
	sr, sg, sb, sa := src.RGBA()
	dr, dg, db, da := dst.RGBA()
	sAlpha := float64(sa) * opacity / 65535
	dAlpha := float64(da) / 65535
	s, d := opacity, 1-sAlpha
	switch mode {
	case "in":
		s, d = opacity*dAlpha, 0
	case "out":
		s, d = opacity*(1-dAlpha), 0
	case "atop":
		s = opacity * dAlpha
	case "xor":
		s = opacity * (1 - dAlpha)
	case "lighter":
		d = 1
	}
	a := min(65535, float64(sa)*s+float64(da)*d)
	if a == 0 {
		return color.NRGBA{}
	}
	channel := func(x, y uint32) uint8 {
		return uint8(math.Round(255 * min(1, (float64(x)*s+float64(y)*d)/a)))
	}
	return color.NRGBA{R: channel(sr, dr), G: channel(sg, dg), B: channel(sb, db), A: uint8(math.Round(a * 255 / 65535))}
}

func parseImageGravity(raw json.RawMessage, img image.Image) (x, y float64, centered bool, err error) {
	if len(raw) == 0 || string(raw) == "null" {
		return .5, .5, false, nil
	}
	if raw[0] == '"' {
		var key string
		if err := json.Unmarshal(raw, &key); err != nil {
			return 0, 0, false, err
		}
		switch key {
		case "center":
			return .5, .5, false, nil
		case "auto", "entropy", "face":
			x, y := imageFocus(img, key)
			return x, y, true, nil
		case "left":
			return 0, .5, false, nil
		case "right":
			return 1, .5, false, nil
		case "top":
			return .5, 0, false, nil
		case "bottom":
			return .5, 1, false, nil
		default:
			return 0, 0, false, fmt.Errorf("image gravity %q unavailable", key)
		}
	}
	var g imageGravity
	if unmarshalImageOptions(raw, &g) != nil || (g.Mode != "remainder" && g.Mode != "box-center") {
		return 0, 0, false, errors.New("invalid image gravity")
	}
	x, y = .5, .5
	if g.X != nil {
		x = *g.X
	}
	if g.Y != nil {
		y = *g.Y
	}
	if min(x, y) < 0 || max(x, y) > 1 {
		return 0, 0, false, errors.New("image gravity coordinates must be between zero and one")
	}
	return x, y, g.Mode == "box-center", nil
}
