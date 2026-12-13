package helper_test

import (
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/kitagry/bqls/langserver/internal/lsp"
	"github.com/kitagry/bqls/langserver/internal/source/helper"
)

var positionSeeds = []string{
	"",
	"SELECT 1",
	"SELECT 'あいう'\nFROM t",
	"SELECT '😀', x\n-- 🍣🍺\nFROM t",
	"SELECT 1\r\nFROM t\r\n",
	"\tSELECT\t'あ'\t x",
	"\n\n\n",
	"SELECT 1\n",
	"'\xff\xfe' x",
	"\r\n😀\r\n",
}

// FuzzPositionConverter checks the conversion between byte columns and UTF-16
// columns against these rules:
//   - At every character boundary of a line, the two columns round-trip.
//   - A column inside a character (a UTF-16 column inside a surrogate pair, or
//     a byte column inside a multi-byte character) moves forward to the end of
//     that character.
//   - A column past the end of its line is clamped to the line end, and a
//     negative column to the line start.
//   - Lines are split on "\n" only, so the "\r" of CRLF is the last character
//     of its line, and a position on a line outside src is returned unchanged.
func FuzzPositionConverter(f *testing.F) {
	for _, src := range positionSeeds {
		f.Add(src, 0, 0)
		f.Add(src, 1, 3)
		f.Add(src, -1, -1)
		f.Add(src, 100, 100)
	}

	f.Fuzz(func(t *testing.T, src string, line, character int) {
		conv := helper.NewPositionConverter(src)
		lines := strings.Split(src, "\n")

		for l, text := range lines {
			bytes, units := lineBoundaries(text)
			for i := range bytes {
				bytePos := lsp.Position{Line: l, Character: bytes[i]}
				unitPos := lsp.Position{Line: l, Character: units[i]}
				if got := conv.ToUTF16(bytePos); got != unitPos {
					t.Fatalf("ToUTF16(%v) on %q = %v, want %v", bytePos, src, got, unitPos)
				}
				if got := conv.FromUTF16(unitPos); got != bytePos {
					t.Fatalf("FromUTF16(%v) on %q = %v, want %v", unitPos, src, got, bytePos)
				}
			}
		}

		pos := lsp.Position{Line: line, Character: character}
		if line < 0 || line >= len(lines) {
			if got := conv.ToUTF16(pos); got != pos {
				t.Fatalf("ToUTF16(%v) on %q = %v, want it unchanged", pos, src, got)
			}
			if got := conv.FromUTF16(pos); got != pos {
				t.Fatalf("FromUTF16(%v) on %q = %v, want it unchanged", pos, src, got)
			}
			return
		}

		bytes, units := lineBoundaries(lines[line])
		wantUnits := units[len(units)-1]
		for i, b := range bytes {
			if b >= character {
				wantUnits = units[i]
				break
			}
		}
		if got := conv.ToUTF16(pos); got != (lsp.Position{Line: line, Character: wantUnits}) {
			t.Fatalf("ToUTF16(%v) on %q = %v, want Character %d", pos, src, got, wantUnits)
		}

		wantByte := bytes[len(bytes)-1]
		for i, u := range units {
			if u >= character {
				wantByte = bytes[i]
				break
			}
		}
		if got := conv.FromUTF16(pos); got != (lsp.Position{Line: line, Character: wantByte}) {
			t.Fatalf("FromUTF16(%v) on %q = %v, want Character %d", pos, src, got, wantByte)
		}
	})
}

// lineBoundaries returns the byte columns of the character boundaries of
// text, including its end, and the UTF-16 column of each. An invalid byte is
// one character, as JSON encoding turns it into one U+FFFD for the client.
func lineBoundaries(text string) (bytes, units []int) {
	for i := range text {
		bytes = append(bytes, i)
		units = append(units, len(utf16.Encode([]rune(text[:i]))))
	}
	return append(bytes, len(text)), append(units, len(utf16.Encode([]rune(text))))
}

func TestPositionConverter_CRLF(t *testing.T) {
	src := "'あ'\r\nx"
	conv := helper.NewPositionConverter(src)

	tests := map[string]struct {
		bytePos lsp.Position
		unitPos lsp.Position
	}{
		"before the CR": {
			bytePos: lsp.Position{Line: 0, Character: 5},
			unitPos: lsp.Position{Line: 0, Character: 3},
		},
		"after the CR is the line end": {
			bytePos: lsp.Position{Line: 0, Character: 6},
			unitPos: lsp.Position{Line: 0, Character: 4},
		},
		"the next line starts after the LF": {
			bytePos: lsp.Position{Line: 1, Character: 0},
			unitPos: lsp.Position{Line: 1, Character: 0},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := conv.ToUTF16(tt.bytePos); got != tt.unitPos {
				t.Errorf("ToUTF16(%v) = %v, want %v", tt.bytePos, got, tt.unitPos)
			}
			if got := conv.FromUTF16(tt.unitPos); got != tt.bytePos {
				t.Errorf("FromUTF16(%v) = %v, want %v", tt.unitPos, got, tt.bytePos)
			}
		})
	}

	past := lsp.Position{Line: 0, Character: 100}
	if got := conv.FromUTF16(past); got != (lsp.Position{Line: 0, Character: 6}) {
		t.Errorf("FromUTF16(%v) = %v, want it clamped to after the CR", past, got)
	}
}
