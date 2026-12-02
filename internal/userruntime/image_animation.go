package userruntime

import (
	"bytes"
	"encoding/binary"
	"errors"
	"image"
	"image/color"
	"image/color/palette"
	"image/draw"
	"image/gif"
	"io"
	"math"

	"github.com/gen2brain/avif"
	"github.com/gen2brain/webp"
)

const maxImageFrames = 16

type imageSequence struct {
	frames []image.Image
	delay  []int // milliseconds
	loops  int   // GIF repeat count: -1 plays once, 0 loops forever
}

// Read frame counts before invoking decoders that allocate all frames.
func imageFrameCount(data []byte, format string) (int, error) {
	switch format {
	case "gif":
		n := 0
		offset := 13
		skipBlocks := func() bool {
			for offset < len(data) {
				length := int(data[offset])
				offset++
				if length == 0 {
					return true
				}
				offset += length
			}
			return false
		}
		if len(data) < 13 {
			return 0, errInvalidImage
		}
		if data[10]&128 != 0 {
			offset += 3 << (1 + (data[10] & 7))
		}
		for offset < len(data) {
			tag := data[offset]
			offset++
			switch tag {
			case 0x3b:
				return n, nil
			case 0x21:
				offset++ // Extension type.
				if !skipBlocks() {
					return 0, errInvalidImage
				}
			case 0x2c:
				n++
				if n > maxImageFrames || len(data)-offset < 9 {
					return n, nil
				}
				flags := data[offset+8]
				offset += 9
				if flags&128 != 0 {
					offset += 3 << (1 + (flags & 7))
				}
				offset++ // Minimum LZW code size.
				if !skipBlocks() {
					return 0, errInvalidImage
				}
			default:
				return 0, errInvalidImage
			}
		}
		return 0, errInvalidImage
	case "avif":
		// A movie's sample table declares its frame count. Walk only the
		// movie/track metadata and leave compressed sample data untouched.
		n, err := avifSamples(data, 0)
		return max(1, n), err
	default:
		return 1, nil
	}
}

func webpAnimationMetadata(data []byte) (frames, loops int, err error) {
	for offset := 12; len(data)-offset >= 8; {
		size := uint64(binary.LittleEndian.Uint32(data[offset+4 : offset+8]))
		if size > uint64(len(data)-offset-8) {
			return 0, 0, errInvalidImage
		}
		switch string(data[offset : offset+4]) {
		case "ANMF":
			frames++
		case "ANIM":
			if size != 6 {
				return 0, 0, errInvalidImage
			}
			// WebP counts total playbacks. Its decoder exposes frames only.
			if count := int(binary.LittleEndian.Uint16(data[offset+12 : offset+14])); count != 0 {
				loops = count - 1
				if count == 1 {
					loops = -1
				}
			}
		}
		offset += 8 + int(size+(size&1))
	}
	return frames, loops, nil
}

func avifSamples(data []byte, depth int) (int, error) {
	if depth > 6 {
		return 0, errInvalidImage
	}
	count := 0
	for len(data) >= 8 {
		kind, content, rest, ok := imageBox(data)
		if !ok {
			return 0, errInvalidImage
		}
		switch kind {
		case "moov", "trak", "mdia", "minf", "stbl":
			n, err := avifSamples(content, depth+1)
			if err != nil {
				return 0, err
			}
			count = max(count, n)
		case "stsz", "stz2":
			if len(content) < 12 {
				return 0, errInvalidImage
			}
			count = max(count, int(binary.BigEndian.Uint32(content[8:12])))
		}
		data = rest
	}
	return count, nil
}

func imageBox(data []byte) (kind string, content, rest []byte, ok bool) {
	if len(data) < 8 {
		return "", nil, nil, false
	}
	header := uint64(8)
	size := uint64(binary.BigEndian.Uint32(data[:4]))
	switch size {
	case 0:
		size = uint64(len(data))
	case 1:
		header = 16
		if uint64(len(data)) < header {
			return "", nil, nil, false
		}
		size = binary.BigEndian.Uint64(data[8:16])
	}
	if size < header || size > uint64(len(data)) {
		return "", nil, nil, false
	}
	return string(data[4:8]), data[header:size], data[size:], true
}

func imageChildBox(data []byte, name string) []byte {
	for len(data) != 0 {
		kind, content, rest, ok := imageBox(data)
		if !ok {
			break
		}
		if kind == name {
			return content
		}
		data = rest
	}
	return nil
}

func avifAnimationLoops(data []byte) int {
	for movie := imageChildBox(data, "moov"); len(movie) != 0; {
		kind, track, rest, ok := imageBox(movie)
		if !ok {
			break
		}
		movie = rest
		if kind != "trak" || imageChildBox(imageChildBox(track, "tref"), "auxl") != nil {
			continue
		}
		media := imageChildBox(track, "mdia")
		table := imageChildBox(imageChildBox(media, "minf"), "stbl")
		descriptions := imageChildBox(table, "stsd")
		if len(descriptions) < 8 || imageChildBox(descriptions[8:], "av01") == nil {
			continue
		}
		return avifTrackLoops(track)
	}
	return 0
}

func avifTrackLoops(track []byte) int {
	edit := imageChildBox(imageChildBox(track, "edts"), "elst")
	if len(edit) < 4 {
		return 0 // No declared repetition.
	}
	if edit[3]&1 == 0 {
		return -1
	}
	// The repeating edit spans one playback. Both durations use the movie
	// timescale, so ceil(trackDuration / segmentDuration) gives total plays.
	header := imageChildBox(track, "tkhd")
	duration := imageBoxDuration(header, 20, 28)
	segment := imageBoxDuration(edit, 8, 8)
	if duration == 0 || segment == 0 || duration == math.MaxUint64 ||
		(header[0] == 0 && duration == math.MaxUint32) {
		return 0
	}
	// For positive durations, ceil(d/s)-1 equals floor((d-1)/s).
	repeats := (duration - 1) / segment
	if repeats == 0 {
		return -1
	}
	return int(min(repeats, math.MaxInt32))
}

func imageBoxDuration(data []byte, offset32, offset64 int) uint64 {
	if len(data) == 0 {
		return 0
	}
	switch data[0] {
	case 0:
		if len(data) >= offset32+4 {
			return uint64(binary.BigEndian.Uint32(data[offset32:]))
		}
	case 1:
		if len(data) >= offset64+8 {
			return binary.BigEndian.Uint64(data[offset64:])
		}
	}
	return 0
}

func decodeImageSequence(data []byte) (imageSequence, error) {
	config, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return imageSequence{}, errInvalidImage
	}
	var n, loops int
	if format == "webp" {
		n, loops, err = webpAnimationMetadata(data)
	} else {
		n, err = imageFrameCount(data, format)
	}
	if err != nil {
		return imageSequence{}, err
	}
	if n <= 1 {
		return imageSequence{}, nil
	}
	if !imageSizeAllowed(config.Width, config.Height) || n > maxImageFrames || n*config.Width*config.Height > imagePixels {
		return imageSequence{}, errors.New("image animation exceeds frame or pixel limits")
	}
	var out imageSequence
	switch format {
	case "gif":
		g, err := gif.DecodeAll(bytes.NewReader(data))
		if err != nil {
			return out, errInvalidImage
		}
		rect := image.Rect(0, 0, g.Config.Width, g.Config.Height)
		canvas := image.NewNRGBA(rect)
		out.loops = g.LoopCount
		for i, frame := range g.Image {
			var previous *image.NRGBA
			if len(g.Disposal) > i && g.Disposal[i] == gif.DisposalPrevious {
				previous = image.NewNRGBA(rect)
				copy(previous.Pix, canvas.Pix)
			}
			draw.Draw(canvas, frame.Bounds(), frame, frame.Bounds().Min, draw.Over)
			shown := image.NewNRGBA(rect)
			copy(shown.Pix, canvas.Pix)
			out.frames, out.delay = append(out.frames, shown), append(out.delay, g.Delay[i]*10)
			if previous != nil {
				canvas = previous
			} else if len(g.Disposal) > i && g.Disposal[i] == gif.DisposalBackground {
				draw.Draw(canvas, frame.Bounds(), image.Transparent, image.Point{}, draw.Src)
			}
		}
	case "webp":
		g, err := webp.DecodeAll(bytes.NewReader(data), webp.Options{AutoRotate: true})
		if err != nil {
			return out, errInvalidImage
		}
		out = imageSequence{g.Image, g.Delay, loops}
	case "avif":
		g, err := avif.DecodeAll(bytes.NewReader(data), avif.Options{AutoRotate: true})
		if err != nil {
			return out, errInvalidImage
		}
		out = imageSequence{g.Image, make([]int, len(g.Delay)), avifAnimationLoops(data)}
		for i, sec := range g.Delay {
			out.delay[i] = int(math.Round(sec * 1000))
		}
	}
	if len(out.frames) != n || len(out.delay) != n {
		return imageSequence{}, errInvalidImage
	}
	return out, nil
}

func encodeImageSequence(w io.Writer, seq imageSequence, output imageOutput) error {
	quality := output.Quality
	if quality == 0 {
		quality = 85
	}
	switch output.Format {
	case "image/webp":
		var count int
		switch {
		case seq.loops < 0:
			count = 1
		case seq.loops > 0:
			count = 1 + min(math.MaxUint16-1, seq.loops)
		}
		return webp.EncodeAll(w, &webp.WEBP{Image: seq.frames, Delay: seq.delay, LoopCount: count}, webp.Options{Quality: quality, Method: 2})
	case "image/avif":
		delay := make([]float64, len(seq.delay))
		for i, ms := range seq.delay {
			delay[i] = float64(max(1, ms)) / 1000
		}
		return avif.EncodeAll(w, &avif.AVIF{Image: seq.frames, Delay: delay, LoopCount: max(0, seq.loops)}, avif.Options{
			Quality: quality, QualityAlpha: quality, Speed: avif.DefaultSpeed,
		})
	case "image/gif":
		g := gif.GIF{LoopCount: min(seq.loops, math.MaxUint16)}
		colors := append(color.Palette{color.Transparent}, palette.Plan9[:255]...)
		for i, frame := range seq.frames {
			rect := image.Rect(0, 0, frame.Bounds().Dx(), frame.Bounds().Dy())
			dst := image.NewPaletted(rect, colors)
			draw.FloydSteinberg.Draw(dst, rect, frame, frame.Bounds().Min)
			g.Image = append(g.Image, dst)
			g.Delay = append(g.Delay, seq.delay[i]/10)
			g.Disposal = append(g.Disposal, gif.DisposalBackground)
		}
		return gif.EncodeAll(w, &g)
	default:
		return errors.New("format does not support image animation")
	}
}
