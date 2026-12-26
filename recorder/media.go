package recorder

import (
	"bytes"
	"encoding/binary"
	"errors"
)

// Check box boundaries without decoding or copying the compressed payload.
// A successful HTTP transfer alone doesn't establish a complete fragment.
func validateMedia(data []byte, init, fragmented bool) error {
	if bytes.HasPrefix(bytes.TrimSpace(data), []byte("<")) {
		return errors.New("unexpected markup instead of media")
	}
	if !fragmented {
		return nil
	}
	var moov, moof, mdat bool
	for len(data) > 0 {
		if len(data) < 8 {
			return errors.New("short MP4 box header")
		}
		n := uint64(binary.BigEndian.Uint32(data))
		header := uint64(8)
		if n == 1 && len(data) >= 16 {
			n = binary.BigEndian.Uint64(data[8:])
			header = 16
		}
		if n < header || n > uint64(len(data)) {
			return errors.New("invalid or truncated MP4 box")
		}
		if n > header {
			switch string(data[4:8]) {
			case "moov":
				moov = true
			case "moof":
				moof = true
			case "mdat":
				mdat = true
			}
		}
		data = data[n:]
	}
	if init && !moov || !init && (!moof || !mdat) {
		return errors.New("incomplete fragmented MP4")
	}
	return nil
}
