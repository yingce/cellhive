package userruntime

import (
	"cmp"
	"image"
	"image/color"
	"math"
	"slices"

	"golang.org/x/image/draw"
)

// segmentForeground makes a foreground matte by identifying background colors
// on the frame boundary and flooding only connected, similar regions. This is
// a local color-based algorithm, so busy backgrounds can need a manual trim.
func segmentForeground(src image.Image) image.Image {
	bounds := src.Bounds()
	width, height := bounds.Dx(), bounds.Dy()
	scale := min(1, 320.0/float64(max(width, height)))
	preview := image.NewNRGBA(image.Rect(0, 0,
		max(1, int(math.Round(float64(width)*scale))),
		max(1, int(math.Round(float64(height)*scale)))))
	draw.BiLinear.Scale(preview, preview.Bounds(), src, bounds, draw.Src, nil)
	w, h := preview.Bounds().Dx(), preview.Bounds().Dy()
	boundary := make([]int, 0, 2*(w+h))
	for x := 0; x < w; x++ {
		boundary = append(boundary, x)
		if h > 1 {
			boundary = append(boundary, (h-1)*w+x)
		}
	}
	for y := 1; y+1 < h; y++ {
		boundary = append(boundary, y*w)
		if w > 1 {
			boundary = append(boundary, y*w+w-1)
		}
	}
	type count struct {
		color color.NRGBA
		n     int
	}
	modes := make(map[int]count)
	for _, idx := range boundary {
		p := preview.NRGBAAt(idx%w, idx/w)
		key := int(p.R>>5)<<6 | int(p.G>>5)<<3 | int(p.B>>5)
		if p.A < 16 {
			key = -1
		}
		current := modes[key]
		current.color = p
		current.n++
		modes[key] = current
	}
	ranked := make([]count, 0, len(modes))
	for _, mode := range modes {
		ranked = append(ranked, mode)
	}
	slices.SortFunc(ranked, func(a, b count) int {
		if n := b.n - a.n; n != 0 {
			return n
		}
		key := func(c color.NRGBA) int64 { return int64(c.R)<<24 | int64(c.G)<<16 | int64(c.B)<<8 | int64(c.A) }
		return cmp.Compare(key(a.color), key(b.color))
	})
	ranked = ranked[:min(4, len(ranked))]

	distance := func(a, b color.NRGBA) int {
		if a.A < 16 && b.A < 16 {
			return 0
		}
		dr, dg, db, da := int(a.R)-int(b.R), int(a.G)-int(b.G), int(a.B)-int(b.B), int(a.A)-int(b.A)
		return dr*dr + dg*dg + db*db + da*da
	}
	matte := image.NewGray(preview.Bounds())
	for i := range matte.Pix {
		matte.Pix[i] = 255
	}
	queue := make([]int, 0, w*h)
	visit := func(x, y int, from *color.NRGBA) {
		if x < 0 || y < 0 || x >= w || y >= h || matte.GrayAt(x, y).Y == 0 {
			return
		}
		p := preview.NRGBAAt(x, y)
		if from != nil && distance(p, *from) > 42*42 {
			return
		}
		for _, mode := range ranked {
			if distance(p, mode.color) <= 52*52 {
				matte.SetGray(x, y, color.Gray{})
				queue = append(queue, y*w+x)
				return
			}
		}
	}
	for _, idx := range boundary {
		visit(idx%w, idx/w, nil)
	}
	for i := 0; i < len(queue); i++ {
		x, y := queue[i]%w, queue[i]/w
		p := preview.NRGBAAt(x, y)
		visit(x-1, y, &p)
		visit(x+1, y, &p)
		visit(x, y-1, &p)
		visit(x, y+1, &p)
	}
	out := image.NewNRGBA(image.Rect(0, 0, width, height))
	full := image.NewGray(out.Bounds())
	draw.BiLinear.Scale(full, full.Bounds(), matte, matte.Bounds(), draw.Src, nil)
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			c := color.NRGBAModel.Convert(src.At(x+bounds.Min.X, y+bounds.Min.Y)).(color.NRGBA)
			c.A = uint8(uint16(c.A) * uint16(full.GrayAt(x, y).Y) / 255)
			out.SetNRGBA(x, y, c)
		}
	}
	return out
}
