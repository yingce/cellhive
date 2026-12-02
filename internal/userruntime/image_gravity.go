package userruntime

import (
	"image"
	"image/color"
	"math"
	"sync"

	pigo "github.com/esimov/pigo/pkg"
	"golang.org/x/image/draw"
)

var faceClassifier = sync.OnceValue(pigo.UnpackCascade)

// imageFocus runs the detectors on a bounded preview so high-resolution inputs
// do not multiply the work of finding a focal point.
func imageFocus(img image.Image, mode string) (float64, float64) {
	width, height := img.Bounds().Dx(), img.Bounds().Dy()
	scale := min(1, 256.0/float64(max(width, height)))
	width = max(1, int(math.Round(float64(width)*scale)))
	height = max(1, int(math.Round(float64(height)*scale)))
	preview := image.NewGray(image.Rect(0, 0, width, height))
	draw.BiLinear.Scale(preview, preview.Bounds(), img, img.Bounds(), draw.Src, nil)

	if mode != "entropy" && min(width, height) >= 24 {
		params := &pigo.CascadeParams{
			ImageParams: pigo.ImageParams{Pixels: preview.Pix, Rows: height, Cols: width, Dim: preview.Stride},
			MinSize:     24, MaxSize: min(width, height) - 2, ShiftFactor: .15, ScaleFactor: 1.15,
		}
		detections := faceClassifier().RunClassifier(params, 0)
		if len(detections) > 0 {
			detections = faceClassifier().ClusterDetections(detections, .2)
			var best pigo.Detection
			for _, detected := range detections {
				if detected.Q > best.Q {
					best = detected
				}
			}
			if best.Q >= 3 {
				return float64(best.Col) / float64(width), float64(best.Row) / float64(height)
			}
		}
		if mode == "face" {
			return .5, .5
		}
	}

	var total, fx, fy float64
	for y := 1; y < height-1; y++ {
		for x := 1; x < width-1; x++ {
			px := func(x, y int) float64 { return float64(preview.GrayAt(x, y).Y) }
			strength := math.Abs(px(x+1, y)-px(x-1, y)) + math.Abs(px(x, y+1)-px(x, y-1))
			if mode == "auto" {
				_, _, _, a := img.At(img.Bounds().Min.X+x*img.Bounds().Dx()/width, img.Bounds().Min.Y+y*img.Bounds().Dy()/height).RGBA()
				strength *= float64(a) / float64(color.Opaque.A)
			}
			total += strength
			fx += float64(x) * strength
			fy += float64(y) * strength
		}
	}
	if total == 0 {
		return .5, .5
	}
	return fx / total / float64(width), fy / total / float64(height)
}
