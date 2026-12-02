package userruntime

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"io"
	"math/bits"
)

const maxExpandedFontBytes = 4 << 20

// decodeWOFF reconstructs an SFNT in a fixed-size buffer. Each compressed
// table can write only to its own declared slice and must end exactly there.
func decodeWOFF(raw []byte) ([]byte, error) {
	const headerSize, entrySize = 44, 20
	invalid := errors.New("invalid WOFF font")
	bo := binary.BigEndian
	if len(raw) < headerSize || string(raw[:4]) != "wOFF" ||
		uint64(bo.Uint32(raw[8:12])) != uint64(len(raw)) || bo.Uint16(raw[14:16]) != 0 {
		return nil, invalid
	}
	tables := int(bo.Uint16(raw[12:14]))
	directoryEnd := headerSize + tables*entrySize
	fontSize := int(bo.Uint32(raw[16:20]))
	headerEnd := 12 + tables*16
	// searchRange is a uint16; SFNT also requires a nonempty table directory.
	if tables == 0 || tables > 4095 || directoryEnd > len(raw) ||
		fontSize < headerEnd || fontSize > maxExpandedFontBytes {
		return nil, invalid
	}

	// Validate the whole directory before allocating or opening a zlib stream.
	offset := headerEnd
	for i := range tables {
		entry := raw[headerSize+i*entrySize:][:entrySize]
		start := uint64(bo.Uint32(entry[4:8]))
		compressed := uint64(bo.Uint32(entry[8:12]))
		length := uint64(bo.Uint32(entry[12:16]))
		padded := (length + 3) &^ 3
		if start < uint64(directoryEnd) || start&3 != 0 || start+compressed > uint64(len(raw)) ||
			compressed > length || padded > uint64(fontSize-offset) {
			return nil, invalid
		}
		offset += int(padded)
	}
	if offset != fontSize {
		return nil, invalid
	}

	out := make([]byte, fontSize)
	copy(out[:4], raw[4:8])
	selector := bits.Len(uint(tables)) - 1
	searchRange := 16 << selector
	bo.PutUint16(out[4:6], uint16(tables))
	bo.PutUint16(out[6:8], uint16(searchRange))
	bo.PutUint16(out[8:10], uint16(selector))
	bo.PutUint16(out[10:12], uint16(16*tables-searchRange))
	offset = headerEnd
	headChecksum := 0
	for i := range tables {
		entry := raw[headerSize+i*entrySize:][:entrySize]
		start := int(bo.Uint32(entry[4:8]))
		compressed := int(bo.Uint32(entry[8:12]))
		length := int(bo.Uint32(entry[12:16]))
		table := out[offset : offset+length]
		source := raw[start : start+compressed]
		if compressed == length {
			copy(table, source)
		} else if err := inflateWOFFTable(table, source); err != nil {
			return nil, err
		}
		if string(entry[:4]) == "head" {
			if length < 12 {
				return nil, invalid
			}
			headChecksum = offset + 8
			clear(table[8:12])
		}
		dstEntry := out[12+i*16:][:16]
		copy(dstEntry[:4], entry[:4])
		copy(dstEntry[4:8], entry[16:20])
		bo.PutUint32(dstEntry[8:12], uint32(offset))
		bo.PutUint32(dstEntry[12:16], uint32(length))
		padded := (length + 3) &^ 3
		if sfntChecksum(out[offset:offset+padded]) != bo.Uint32(entry[16:20]) {
			return nil, invalid
		}
		offset += padded
	}
	if headChecksum == 0 {
		return nil, invalid
	}
	bo.PutUint32(out[headChecksum:], 0xB1B0AFBA-sfntChecksum(out))
	return out, nil
}

func sfntChecksum(data []byte) uint32 {
	var sum uint32
	for i := 0; i < len(data); i += 4 {
		sum += binary.BigEndian.Uint32(data[i : i+4])
	}
	return sum
}

func inflateWOFFTable(dst, source []byte) error {
	r, err := zlib.NewReader(bytes.NewReader(source))
	if err != nil {
		return err
	}
	defer r.Close()
	if _, err := io.ReadFull(r, dst); err != nil {
		return err
	}
	// One extra byte distinguishes an exact table from a stream that would
	// expand past its declared bounds. Reading to EOF also checks the checksum.
	var extra [1]byte
	if _, err := io.ReadFull(r, extra[:]); err != io.EOF {
		return errors.New("invalid WOFF table length or checksum")
	}
	return nil
}
