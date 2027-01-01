//go:build chrome

package report

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf16"
)

var (
	pdfObject    = regexp.MustCompile(`(?m)^(\d+) 0 obj\b`)
	pdfStream    = regexp.MustCompile(`\bstream\r?\n`)
	pdfFonts     = regexp.MustCompile(`/Font <<([^>]*)>>`)
	pdfFont      = regexp.MustCompile(`/(\w+) (\d+) 0 R`)
	pdfToUnicode = regexp.MustCompile(`/ToUnicode (\d+) 0 R`)
	pdfCodes     = regexp.MustCompile(`begincodespacerange\s*<(\w+)>`)
	pdfChars     = regexp.MustCompile(`(?s)beginbfchar(.*?)endbfchar`)
	pdfChar      = regexp.MustCompile(`<(\w+)>\s*<(\w+)>`)
	pdfRanges    = regexp.MustCompile(`(?s)beginbfrange(.*?)endbfrange`)
	pdfRange     = regexp.MustCompile(`<(\w+)>\s*<(\w+)>\s*<(\w+)>`)

	// A page's drawing, and what it says about text: the font from here on; the letters that the glyphs up
	// to the next EMC stand for, plain or as UTF-16; glyphs; the end of a piece.
	pdfDrawing = regexp.MustCompile(`/Contents (\d+) 0 R`)
	pdfDrawn   = regexp.MustCompile(`/(\w+) [\d.]+ Tf\b|/ActualText (?:\(((?:[^()\\]|\\.)*)\)|<FEFF(\w*)>)|<([0-9A-F]+)>|\bEMC\b|\bET\b`)
)

// glyphs is how to read one font: a code of that many hex digits is a glyph, and stands for a text.
type glyphs struct {
	digits int
	text   map[uint64]string
}

// pdfText is the text of a PDF that Chrome made, in the order in which it was drawn: each table cell is
// together, and a line break ends each piece that was drawn by itself: a line of a cell, or the part of a
// line whose letters another font has. A PDF draws glyphs by number, and each of its fonts says which
// letters they are. A glyph without a letter reads U+FFFD.
func pdfText(b []byte) (string, error) {
	objects := map[string][]byte{}
	at := pdfObject.FindAllSubmatchIndex(b, -1)
	for i, m := range at {
		end := len(b)
		if i+1 < len(at) {
			end = at[i+1][0]
		}
		objects[string(b[m[2]:m[3]])] = b[m[1]:end]
	}
	// stream is what an object holds beside its description, "" when it holds nothing.
	stream := func(number string) (string, error) {
		object := objects[number]
		start := pdfStream.FindIndex(object)
		if start == nil {
			return "", nil
		}
		if !bytes.Contains(object[:start[0]], []byte("/FlateDecode")) {
			return string(object[start[1]:]), nil
		}
		r, err := zlib.NewReader(bytes.NewReader(object[start[1]:]))
		if err != nil {
			return "", fmt.Errorf("the PDF's object %s: %w", number, err)
		}
		content, err := io.ReadAll(r)
		if err != nil {
			return "", fmt.Errorf("the PDF's object %s: %w", number, err)
		}
		return string(content), nil
	}

	fonts, numbers := map[string]glyphs{}, map[string]string{}
	for _, list := range pdfFonts.FindAllSubmatch(b, -1) {
		for _, f := range pdfFont.FindAllStringSubmatch(string(list[1]), -1) {
			name, number := f[1], f[2]
			if was, ok := numbers[name]; ok && was != number {
				return "", fmt.Errorf("the PDF's font %s is object %s on one page and %s on another", name, was, number)
			} else if ok {
				continue
			}
			numbers[name] = number
			table := pdfToUnicode.FindSubmatch(objects[number])
			if table == nil {
				return "", fmt.Errorf("the PDF's font %s doesn't say which letters its glyphs are", name)
			}
			content, err := stream(string(table[1]))
			if err != nil {
				return "", err
			}
			if fonts[name], err = readGlyphs(content); err != nil {
				return "", fmt.Errorf("the PDF's font %s: %w", name, err)
			}
		}
	}

	var text strings.Builder
	for _, page := range pdfDrawing.FindAllSubmatch(b, -1) {
		drawing, err := stream(string(page[1]))
		if err != nil {
			return "", err
		}
		var font glyphs
		said := false // the letters of these glyphs were given
		for _, m := range pdfDrawn.FindAllStringSubmatch(drawing, -1) {
			switch codes := m[4]; {
			case m[1] != "":
				font = fonts[m[1]]
			case m[0] == "EMC":
				said = false
			case m[0] == "ET":
				text.WriteByte('\n')
			case codes == "":
				text.WriteString(strings.ReplaceAll(m[2], `\`, "") + utf16Text(m[3], 0))
				said = true
			case said:
			case font.digits == 0 || len(codes)%font.digits != 0:
				return "", fmt.Errorf("the PDF draws <%s> in a font whose codes have %d digits", codes, font.digits)
			default:
				for ; codes != ""; codes = codes[font.digits:] {
					code, _ := strconv.ParseUint(codes[:font.digits], 16, 32)
					if letters, ok := font.text[code]; ok {
						text.WriteString(letters)
					} else {
						text.WriteRune('\ufffd')
					}
				}
			}
		}
	}
	if strings.TrimSpace(text.String()) == "" {
		return "", errors.New("the PDF has no text")
	}
	return text.String(), nil
}

// readGlyphs reads a font's ToUnicode table. A code is one byte in a Type 3 font and two in a Type 0.
func readGlyphs(table string) (glyphs, error) {
	codes := pdfCodes.FindStringSubmatch(table)
	if codes == nil {
		return glyphs{}, errors.New("its table has no begincodespacerange")
	}
	g := glyphs{len(codes[1]), map[uint64]string{}}
	for _, list := range pdfChars.FindAllStringSubmatch(table, -1) {
		for _, m := range pdfChar.FindAllStringSubmatch(list[1], -1) {
			code, _ := strconv.ParseUint(m[1], 16, 32)
			g.text[code] = utf16Text(m[2], 0)
		}
	}
	for _, list := range pdfRanges.FindAllStringSubmatch(table, -1) {
		for _, m := range pdfRange.FindAllStringSubmatch(list[1], -1) {
			first, _ := strconv.ParseUint(m[1], 16, 32)
			last, _ := strconv.ParseUint(m[2], 16, 32)
			for code := first; code <= last; code++ {
				g.text[code] = utf16Text(m[3], uint16(code-first))
			}
		}
	}
	return g, nil
}

// utf16Text is the text whose UTF-16 is written in hex, with plus added to its last unit.
func utf16Text(digits string, plus uint16) string {
	b, _ := hex.DecodeString(digits)
	units := make([]uint16, len(b)/2)
	for i := range units {
		units[i] = binary.BigEndian.Uint16(b[2*i:])
	}
	if len(units) > 0 {
		units[len(units)-1] += plus
	}
	return string(utf16.Decode(units))
}
