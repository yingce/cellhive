package userruntime

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"golang.org/x/image/font/gofont/goregular"
)

func TestImagesWOFFFontRenders(t *testing.T) {
	ttf := goregular.TTF
	bo := binary.BigEndian
	count := int(bo.Uint16(ttf[4:6]))
	woff := make([]byte, 44+20*count)
	copy(woff, "wOFF")
	copy(woff[4:8], ttf[:4])
	bo.PutUint16(woff[12:14], uint16(count))
	size := 12 + 16*count
	compressedTables := 0
	for i := range count {
		rec := ttf[12+i*16:][:16]
		offset := int(bo.Uint32(rec[8:12]))
		length := int(bo.Uint32(rec[12:16]))
		data := ttf[offset : offset+length]
		if zipped := compressFontTable(t, data); len(zipped) < length {
			data = zipped
			compressedTables++
		}
		entry := woff[44+i*20:][:20]
		copy(entry[:4], rec[:4])
		bo.PutUint32(entry[4:8], uint32(len(woff)))
		bo.PutUint32(entry[8:12], uint32(len(data)))
		copy(entry[12:16], rec[12:16])
		copy(entry[16:20], rec[4:8])
		woff = append(woff, data...)
		woff = append(woff, make([]byte, -len(woff)&3)...)
		size += (length + 3) &^ 3
	}
	bo.PutUint32(woff[8:12], uint32(len(woff)))
	bo.PutUint32(woff[16:20], uint32(size))
	if compressedTables == 0 {
		t.Fatal("fixture has no compressed table")
	}
	opt := imageText{Content: "CellHive", Size: 16}
	got, err := rasterizeText(woff, opt)
	if err != nil {
		t.Fatal(err)
	}
	want, err := rasterizeText(ttf, opt)
	if err != nil {
		t.Fatal(err)
	}
	if got.Bounds() != want.Bounds() {
		t.Fatalf("WOFF bounds %v, TTF bounds %v", got.Bounds(), want.Bounds())
	}
	bo.PutUint32(woff[16:20], maxExpandedFontBytes+1)
	if _, err := rasterizeText(woff, opt); err == nil {
		t.Fatal("accepted WOFF exceeding the expanded font limit")
	}
}

func TestImagesWOFFRejectsWrongInflatedSize(t *testing.T) {
	data := bytes.Repeat([]byte{'a'}, 1024)
	compressed := compressFontTable(t, data)
	for _, declared := range []int{len(data) - 1, len(data) + 1} {
		raw := make([]byte, 64)
		copy(raw, "wOFF")
		copy(raw[4:8], goregular.TTF[:4])
		bo := binary.BigEndian
		bo.PutUint32(raw[8:12], uint32(len(raw)+len(compressed)))
		bo.PutUint16(raw[12:14], 1)
		bo.PutUint32(raw[16:20], uint32(28+((declared+3)&^3)))
		copy(raw[44:48], "head")
		bo.PutUint32(raw[48:52], 64)
		bo.PutUint32(raw[52:56], uint32(len(compressed)))
		bo.PutUint32(raw[56:60], uint32(declared))
		_, err := decodeWOFF(append(raw, compressed...))
		if declared > len(data) {
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("short table: got %v, want unexpected EOF", err)
			}
		} else if err == nil || err.Error() != "invalid WOFF table length or checksum" {
			t.Fatalf("declared %d bytes: got %v", declared, err)
		}
	}
}

func compressFontTable(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
