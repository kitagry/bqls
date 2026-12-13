package file

import (
	"strings"
	"testing"

	"github.com/kitagry/bqls/langserver/internal/lsp"
	"github.com/kitagry/bqls/langserver/internal/source/helper"
)

// FuzzBytePosition checks that byte offsets and byte-column positions
// round-trip for every offset of src, and that a client position goes through
// the UTF-16 conversion back to the offset it came from.
func FuzzBytePosition(f *testing.F) {
	for _, src := range []string{
		"",
		"SELECT 1",
		"SELECT 'あいう'\nFROM t",
		"SELECT '😀', x\n-- 🍣🍺\nFROM t",
		"SELECT 1\r\nFROM t\r\n",
		"\tSELECT\t'あ'\t x",
		"\n\n\n",
		"'\xff\xfe' x",
	} {
		f.Add(src, 0, 0)
		f.Add(src, 1, 3)
		f.Add(src, -1, -1)
		f.Add(src, 100, 100)
	}

	f.Fuzz(func(t *testing.T, src string, line, character int) {
		p := ParsedFile{Src: src}
		conv := helper.NewPositionConverter(src)
		charStarts := charStartOffsets(src)

		for off := 0; off <= len(src); off++ {
			pos, ok := byteOffsetToPosition(src, off)
			if !ok {
				t.Fatalf("byteOffsetToPosition(%q, %d) is not ok", src, off)
			}
			if got := p.toLspPoint(off); got != pos {
				t.Fatalf("toLspPoint(%d) on %q = %v, want %v", off, src, got, pos)
			}
			if got := positionToByteOffset(src, pos); got != off {
				t.Fatalf("positionToByteOffset(%q, %v) = %d, want %d", src, pos, got, off)
			}
			if got, ok := errorByteOffset(src, pos); !ok || got != off {
				t.Fatalf("errorByteOffset(%q, %v) = %d, %t, want %d, true", src, pos, got, ok, off)
			}
			if !charStarts[off] {
				continue
			}
			back := conv.FromUTF16(conv.ToUTF16(pos))
			if got := positionToByteOffset(src, back); got != off {
				t.Fatalf("offset %d on %q became %d through UTF-16", off, src, got)
			}
		}

		end, _ := byteOffsetToPosition(src, len(src))
		for off, want := range map[int]lsp.Position{-1: {}, len(src) + 1: end} {
			if pos, ok := byteOffsetToPosition(src, off); ok {
				t.Fatalf("byteOffsetToPosition(%q, %d) = %v, want not ok", src, off, pos)
			}
			if got := p.toLspPoint(off); got != want {
				t.Fatalf("toLspPoint(%d) on %q = %v, want it clamped to %v", off, src, got, want)
			}
		}

		// A position a client sends may be anywhere.
		pos := lsp.Position{Line: line, Character: character}
		lines := strings.Split(src, "\n")
		inRange := line >= 0 && line < len(lines) && character >= 0 && character <= len(lines[line])
		if _, ok := errorByteOffset(src, pos); ok != inRange {
			t.Fatalf("errorByteOffset(%q, %v) ok = %t, want %t", src, pos, ok, inRange)
		}
	})
}

// charStartOffsets reports, for each offset of src including its end, whether
// a character starts there when src is ranged over, which treats each invalid
// byte as a character.
func charStartOffsets(src string) []bool {
	starts := make([]bool, len(src)+1)
	for i := range src {
		starts[i] = true
	}
	starts[len(src)] = true
	return starts
}
