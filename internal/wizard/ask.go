package wizard

import (
	"bufio"
	"cmp"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode"
	"unicode/utf8"
)

// asker asks one question at a time. The whole wizard shares one, because its reader reads ahead.
type asker struct {
	in       *bufio.Reader
	out, err io.Writer
	terminal bool
}

// question is one line of init. check returns the answer as the file gets it. Its error repeats no
// answer but a file's path or a topic's name, because people type a password at the wrong question.
type question struct {
	name  string // in an error: "the CA file"
	text  string
	def   string // taken on an empty line, and shown in brackets
	shown string // shown in place of def
	none  bool   // an empty line without a default, or a "-", answers ""
	check func(string) (string, error)
}

// fatal ends init on a terminal too, where another bad answer is asked again.
type fatal struct{ error }

func (a *asker) ask(q question) (string, error) {
	prompt := q.text
	if q.def != "" {
		prompt += " [" + cmp.Or(q.shown, q.def) + "]"
	}
	for {
		fmt.Fprint(a.out, prompt+": ")
		line, err := a.in.ReadString('\n')
		if !a.terminal || err != nil {
			fmt.Fprintln(a.out) // no Enter ended the prompt's line: a script, or Ctrl-D
		}
		if err != nil && line == "" {
			return "", fmt.Errorf("%s: the input ended here", q.name)
		}
		v, err := q.answer(line)
		if err == nil {
			return v, nil
		}
		var f fatal
		if !a.terminal || errors.As(err, &f) {
			return "", fmt.Errorf("%s: %w", q.name, err)
		}
		fmt.Fprintln(a.err, err)
	}
}

func (q question) answer(line string) (string, error) {
	v := strings.TrimSpace(line)
	switch {
	case v == "-" && q.none:
		return "", nil
	case v == "" && q.def != "":
		v = q.def
	case v == "" && q.none:
		return "", nil
	case v == "":
		return "", errors.New("an answer is needed")
	case strings.Contains(v, "${"):
		return "", errors.New("${ isn't allowed: the config file would expand it")
	case !printable(v):
		return "", errors.New("it holds a character that can't be printed")
	}
	if q.check == nil {
		return v, nil
	}
	return q.check(v)
}

// printable reports what a YAML string can hold as it is (R9).
func printable(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsFunc(s, func(r rune) bool { return !unicode.IsPrint(r) })
}
