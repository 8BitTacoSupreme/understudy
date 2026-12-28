package wizard

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// script is a wizard that reads answers, one a line, and both its outputs. Where o doesn't say,
// no variable is set and the cluster is fakeCluster.
func script(t *testing.T, o Options, answers ...string) (w *wizard, out, errs *bytes.Buffer) {
	t.Helper()
	out, errs = &bytes.Buffer{}, &bytes.Buffer{}
	o.Out, o.Err = out, errs
	if o.In == nil {
		o.In = strings.NewReader(strings.Join(answers, "\n") + "\n")
	}
	if o.Getenv == nil {
		o.Getenv = env(nil)
	}
	if o.connect == nil {
		o.connect = connectTo(fakeCluster())
	}
	return newWizard(o), out, errs
}

func env(vars map[string]string) func(string) string {
	return func(name string) string { return vars[name] }
}

// prompts is the questions that a script through a pipe was asked, in order. Each is a line.
func prompts(out *bytes.Buffer) []string {
	var qs []string
	for line := range strings.Lines(out.String()) {
		if q, ok := strings.CutSuffix(line, ": \n"); ok {
			qs = append(qs, q)
		}
	}
	return qs
}

// leaked fails when a secret is in anything that init said. It prints neither.
func leaked(t *testing.T, secret string, err error, out, errs *bytes.Buffer) {
	t.Helper()
	for where, said := range map[string]string{"the error": message(err), "stdout": out.String(), "stderr": errs.String()} {
		if strings.Contains(said, secret) {
			t.Errorf("a secret is in %s", where)
		}
	}
}

// message is err's text, "" for nil.
func message(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestAnswer(t *testing.T) {
	upper := func(s string) (string, error) { return strings.ToUpper(s), nil }
	never := func(string) (string, error) { return "", errors.New("checked") }
	for _, tc := range []struct {
		name            string
		q               question
		line, want, err string
	}{
		{"as typed", question{}, "b1\n", "b1", ""},
		{"without the spaces around it", question{}, " b 1\t\r\n", "b 1", ""},
		{"no newline", question{}, "b1", "b1", ""},
		{"checked", question{check: upper}, "b1\n", "B1", ""},
		{"refused", question{check: never}, "b1\n", "", "checked"},
		{"the default", question{def: "x"}, "\n", "x", ""},
		{"the default is checked too", question{def: "x", check: upper}, "\n", "X", ""},
		{"not the default", question{def: "x"}, "y\n", "y", ""},
		{"none, on an empty line", question{none: true, check: never}, "\n", "", ""},
		{"none, typed", question{none: true, check: never}, "-\n", "", ""},
		{"none in place of a default", question{def: "x", none: true, check: never}, "-\n", "", ""},
		{"the default where none is allowed", question{def: "x", none: true}, "\n", "x", ""},
		{"a - where none isn't allowed", question{}, "-\n", "-", ""},
		{"nothing", question{}, " \n", "", "an answer is needed"},
		{"a variable inside", question{}, "b-${HOME}.corp:9092\n", "", "${ isn't allowed: the config file would expand it"},
		{"a variable", question{}, "${HOME}\n", "", "${ isn't allowed: the config file would expand it"},
		{"a dollar sign", question{}, "a$b\n", "a$b", ""},
		{"a control character", question{}, "a\u0007\n", "", "it holds a character that can't be printed"},
		{"a byte-order mark", question{}, "\ufeffb1:9092\n", "", "it holds a character that can't be printed"},
		{"not UTF-8", question{}, "b\xff1\n", "", "it holds a character that can't be printed"},
		{"another alphabet", question{}, "zahlung-größe\n", "zahlung-größe", ""},
	} {
		if got, err := tc.q.answer(tc.line); got != tc.want || message(err) != tc.err {
			t.Errorf("%s: answer(%q) = %q, %v; want %q, %q", tc.name, tc.line, got, err, tc.want, tc.err)
		}
	}
}

// A file from Windows, with no newline at its end.
func TestAnswersFromAFile(t *testing.T) {
	w, _, errs := script(t, Options{In: strings.NewReader("b1:9092\r\nplaintext\r\nMkU3")})
	if err := w.connect(context.Background()); err != nil {
		t.Errorf("connect: %v", err)
	}
	if want := (connection{bootstrap: "b1:9092", protocol: "PLAINTEXT"}); w.conn != want {
		t.Errorf("connection %+v, want %+v", w.conn, want)
	}
	if w.page.ClusterID != "MkU3" || errs.Len() != 0 {
		t.Errorf("the file approves %q, stderr %q; want MkU3 and nothing", w.page.ClusterID, errs)
	}
}

// Each bad answer comes after good ones. A terminal says why and asks again. A pipe ends init, before
// the next question and before init connects.
func TestBadAnswers(t *testing.T) {
	const notHosts, notFour = "must be host:port, comma-separated", "must be one of the four"
	for _, tc := range []struct{ name, reason, after, bad string }{
		{"the bootstrap servers", "an answer is needed", "", ""},
		{"the bootstrap servers", notHosts, "", "b1"},
		{"the bootstrap servers", notHosts, "", "b1:"},
		{"the bootstrap servers", notHosts, "", ":9092"},
		{"the bootstrap servers", notHosts, "", "b1:9092,"},
		{"the bootstrap servers", notHosts, "", "b1:9092,pw-9f@b2:9092"},
		{"the bootstrap servers", notHosts, "", "understudy:pw-9f"},
		{"the security protocol", notFour, "b1:9092", "TLS"},
		{"the SASL mechanism", "must be one of the three: no other is built yet", "b1:9092 SASL_PLAINTEXT", "GSSAPI"},
		{"the user name", "an answer is needed", "b1:9092 SASL_PLAINTEXT PLAIN", ""},
	} {
		good := []string{"b1:9092", "SASL_PLAINTEXT", "PLAIN", "understudy", "IT_PW", "MkU3"}
		before := strings.Fields(tc.after)
		answers := slices.Concat(before, []string{tc.bad}, good[len(before):])
		vars := env(map[string]string{"IT_PW": "s3cret"})

		w, out, errs := script(t, Options{Terminal: true, Getenv: vars}, answers...)
		err := w.connect(context.Background())
		if want := (connection{"b1:9092", "SASL_PLAINTEXT", "PLAIN", "understudy", "IT_PW", "", "", ""}); err != nil || w.conn != want {
			t.Errorf("%s, %q on a terminal: %+v, %v; want it asked again and %+v", tc.name, tc.bad, w.conn, err, want)
		}
		if errs.String() != tc.reason+"\n" {
			t.Errorf("%s, %q on a terminal: stderr %q, want %q", tc.name, tc.bad, errs, tc.reason)
		}
		leaked(t, "pw-9f", err, out, errs)

		connected := false
		w, out, errs = script(t, Options{Getenv: vars, connect: func(context.Context, *config.Cluster, func(string) string) (*cluster, error) {
			connected = true
			return fakeCluster(), nil
		}}, answers...)
		err = w.connect(context.Background())
		if want := tc.name + ": " + tc.reason; message(err) != want || connected {
			t.Errorf("%s, %q through a pipe: %v, connected %t; want %q before it connects", tc.name, tc.bad, err, connected, want)
		}
		if n := len(prompts(out)); n != len(before)+1 {
			t.Errorf("%s, %q through a pipe: %d questions asked, want %d", tc.name, tc.bad, n, len(before)+1)
		}
		leaked(t, "pw-9f", err, out, errs)
	}
	for _, terminal := range []bool{true, false} {
		w, _, _ := script(t, Options{Terminal: terminal}, "b1:9092")
		if err := w.connect(context.Background()); message(err) != "the security protocol: the input ended here" {
			t.Errorf("input that ends after question 1, terminal %t: %v", terminal, err)
		}
	}
}
