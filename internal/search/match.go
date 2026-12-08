package search

import (
	"bytes"
	"encoding/json"
	"regexp/syntax"
	"slices"
	"unicode/utf8"
)

type Line struct {
	Number int
	Text   string
	Cut    bool
	Ranges [][2]int
}

type File struct {
	Path     string
	Blob     string
	LinesCut bool
	Lines    []Line
}

func Searched(data []byte) bool {
	return len(data) <= MaxFileBytes && bytes.IndexByte(data, 0) < 0
}

func spansLines(re *syntax.Regexp) bool {
	switch re.Op {
	case syntax.OpLiteral:
		if slices.Contains(re.Rune, '\n') {
			return true
		}
	case syntax.OpCharClass:
		for i := 0; i+1 < len(re.Rune); i += 2 {
			if re.Rune[i] <= '\n' && '\n' <= re.Rune[i+1] {
				return true
			}
		}
	case syntax.OpAnyChar:
		return true
	}
	return slices.ContainsFunc(re.Sub, spansLines)
}

func (q *Query) find(data []byte, pos int) (int, int, bool) {
	if q.lit != nil {
		return q.lit.index(data, pos)
	}
	if pos == 0 {
		loc := q.re.FindIndex(data)
		if loc == nil {
			return 0, 0, false
		}
		return loc[0], loc[1], true
	}
	r := pos - 1
	for k := 1; k <= utf8.UTFMax && k <= pos; k++ {
		if _, w := utf8.DecodeRune(data[pos-k:]); w == k {
			r = pos - k
			break
		}
	}
	loc := q.ctx.FindIndex(data[r:])
	if loc == nil {
		return 0, 0, false
	}
	_, w := utf8.DecodeRune(data[r+loc[0]:])
	return r + loc[0] + w, r + loc[1], true
}

func (q *Query) each(data []byte, fn func(s, e int) int) {
	for pos, prev := 0, -1; pos <= len(data); {
		s, e, ok := q.find(data, pos)
		if !ok {
			return
		}
		accept := !(e == pos && s == prev)
		if e == pos {
			_, w := utf8.DecodeRune(data[pos:])
			pos += max(w, 1)
		} else {
			pos = e
		}
		prev = e
		if accept {
			switch jump := fn(s, e); {
			case jump < 0:
				return
			case jump > pos:
				pos, prev = jump, -1
			}
		}
	}
}

func (q *Query) Match(path, blob string, data []byte) (File, bool) {
	f := File{Path: path, Blob: blob}
	end := len(data)
	if end > 0 && data[end-1] == '\n' {
		end--
	}
	line, lineStart, lineEnd, scanned, ws, we := 0, 0, -1, 0, 0, 0
	var ranges [][2]int
	flush := func() {
		if ranges != nil {
			f.Lines = append(f.Lines, render(data, line, lineStart, lineEnd, ws, we, ranges))
			ranges = nil
		}
	}
	q.each(data, func(s, e int) int {
		if s > end {
			return -1
		}
		if s > lineEnd {
			flush()
			if len(f.Lines) == MaxFileLines {
				f.LinesCut = true
				return -1
			}
			line = max(line, 1)
			for nl := bytes.IndexByte(data[scanned:s], '\n'); nl >= 0; nl = bytes.IndexByte(data[scanned:s], '\n') {
				scanned += nl + 1
				lineStart = scanned
				line++
			}
			scanned = s
			if lineEnd = bytes.IndexByte(data[lineStart:], '\n'); lineEnd < 0 {
				lineEnd = len(data)
			} else {
				lineEnd += lineStart
			}
			ws, we = window(data, lineStart, lineEnd, s)
		}
		if s < we || (s == we && we == lineEnd) {
			ranges = append(ranges, [2]int{s, min(e, we)})
			return 0
		}
		switch {
		case q.multiline:
			return 0
		case lineEnd < len(data):
			return lineEnd + 1
		}
		return -1
	})
	flush()
	return f, len(f.Lines) > 0
}

func window(data []byte, lineStart, lineEnd, first int) (int, int) {
	ws := lineStart
	for ws < first && ws < first-lineLead {
		_, w := utf8.DecodeRune(data[ws:lineEnd])
		ws += w
	}
	we := ws
	for we < lineEnd {
		_, w := utf8.DecodeRune(data[we:lineEnd])
		if we+w > ws+LineWindow {
			break
		}
		we += w
	}
	return ws, we
}

func render(data []byte, number, lineStart, lineEnd, ws, we int, ranges [][2]int) Line {
	marks := make([]int, 0, 2*len(ranges))
	for _, rg := range ranges {
		marks = append(marks, rg[0], rg[1])
	}
	slices.Sort(marks)
	shown := make(map[int]int, len(marks))
	text := make([]byte, 0, we-ws)
	k := 0
	for i := ws; ; {
		for k < len(marks) && marks[k] == i {
			shown[i] = len(text)
			k++
		}
		if i >= we {
			break
		}
		r, w := utf8.DecodeRune(data[i:we])
		text = utf8.AppendRune(text, r)
		i += w
	}
	l := Line{Number: number, Text: string(text), Cut: ws > lineStart || we < lineEnd}
	for _, rg := range ranges {
		l.Ranges = append(l.Ranges, [2]int{shown[rg[0]], shown[rg[1]]})
	}
	return l
}

type wireLine struct {
	Number int      `json:"number"`
	Text   string   `json:"text"`
	Cut    bool     `json:"cut"`
	Ranges [][2]int `json:"ranges"`
}

type wireFile struct {
	Path     string     `json:"path"`
	Blob     string     `json:"blob"`
	LinesCut bool       `json:"lines_cut"`
	Lines    []wireLine `json:"lines"`
}

func (f File) EncodedBytes() int {
	w := wireFile{Path: f.Path, Blob: f.Blob, LinesCut: f.LinesCut, Lines: make([]wireLine, len(f.Lines))}
	for i, l := range f.Lines {
		w.Lines[i] = wireLine(l)
	}
	b, err := json.Marshal(w)
	if err != nil {
		return MaxAnswerBytes + 1
	}
	return len(b) + 1
}
