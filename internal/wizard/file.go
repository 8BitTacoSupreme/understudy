package wizard

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"text/template"
	"unicode"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// topicPair is a source topic, the topic it is replayed into, and what a comment says about each: Note
// about the first, Holds about the second.
type topicPair struct{ Name, ReplayAs, Note, Holds string }

// page is what the file says. Every string is a value: quoting is the template's work.
type page struct {
	Made                           string // 2026-12-28
	Name, Key, Bootstrap, Protocol string
	Mechanism, User, PasswordEnv   string // empty without SASL
	CA, Cert, CertKey              string // absolute paths, or empty
	Production                     bool
	ClusterID                      string
	Topics                         []topicPair
	WindowNotes                    []string // comment lines, names in them already %q (orders[0] needs none)
	From, To                       string
	Metrics                        []string
	MetricsNotes                   []string // comment lines, endpoints and labels in them already %q
}

// Full addresses: most users have only the binary, and not the repository.
const (
	schemaURL = "https://raw.githubusercontent.com/8BitTacoSupreme/understudy/main/schema/understudy.schema.json"
	rulesURL  = "https://raw.githubusercontent.com/8BitTacoSupreme/understudy/main/telemetry/kafka-broker-rules.yaml"
)

// fileText is understudy.yaml. j makes a value a JSON string, which is YAML too. c is for a comment.
const fileText = `# Written by understudy init on {{c .Made}}. Edit it as you like: understudy validate checks it.
# Every field is described in ` + schemaURL + `
version: 1
name: {{j .Name}}

source:
  mode: mirror                  # replays a recorded window. For shadow and observe, see the README
  # cluster: other              # when the source topics live on another cluster: its key under clusters
  topics:
{{- range .Topics}}
    - name: {{j .Name}}{{with .Note}}   # {{c .}}{{end}}
      replayAs: {{j .ReplayAs}}{{with .Holds}}   # {{c .}}{{end}}
{{- end}}
  window:
{{- range .WindowNotes}}
    # {{c .}}
{{- end}}
    from: {{j .From}}
    to: {{j .To}}
  # conditions:                 # changes the timing of each keep-up step, never the records
  #   jitterMs: 20
  #   events:
  #     - at: 10m
  #       pause: 3m

clusters:
  {{j .Key}}:
    bootstrap: {{j .Bootstrap}}
{{- if .Production}}
    # production: true          # the default: a run asks you to type the cluster's key first
{{- else}}
    production: false           # a run sends its load without asking
{{- end}}
    security:
{{- if eq .Protocol "SASL_SSL"}}
      # protocol: SASL_SSL      # the default
{{- else}}
      protocol: {{j .Protocol}}
{{- end}}
{{- if .Mechanism}}
      sasl:
        mechanism: {{j .Mechanism}}
        username: {{j .User}}
        passwordEnv: {{j .PasswordEnv}}   # the variable that holds the password, never the password
{{- end}}
{{- if or .CA .Cert}}
      tls:
{{- if .CA}}
        caFile: {{j .CA}}
{{- end}}
{{- if .Cert}}
        certFile: {{j .Cert}}
        keyFile: {{j .CertKey}}
{{- end}}
{{- end}}
{{- if .Metrics}}
    metrics:
{{- range .MetricsNotes}}
      # {{c .}}
{{- end}}
      prometheus:
{{- range .Metrics}}
        - {{j .}}
{{- end}}
{{- else}}
    # metrics:                  # needed before a run: each broker's JMX exporter, with ` + rulesURL + `
    #   prometheus: ["broker-1:9404"]
{{- end}}

target:
  cluster: {{j .Key}}
  allowClusterIds: [{{j .ClusterID}}]   # load goes only to these clusters. You approved this one
  # producer:
  #   batchBytes: 131072        # a record above this can't be replayed: raise it if a topic holds larger ones, but not above any replay topic's max.message.bytes

# These are the defaults. To change one, take the "# " off its whole block.
# tests:
#   keepUp:
#     multiples: [1, 2, 3, 5]   # of the window's own rate
#     stepMinutes: 20           # the window may last at most this × the lowest multiple
#     warmupMinutes: 3
#     refineSteps: 2            # steps between the last pass and the first fail
#   catchUp:
#     enabled: true
#     backlogMinutes: 60
#   brokerLoss:
#     enabled: false            # off, because it needs someone to restart a broker when it asks
#   noLoss:
#     enabled: true
# thresholds:
#   p99Ms: 100
#   maxLagGrowthPerMin: 0       # records a minute
#   recoverySeconds: 120
# output:
#   dir: results
`

var fileTemplate = template.Must(template.New("understudy.yaml").Funcs(template.FuncMap{
	"j": func(s string) (string, error) {
		var b strings.Builder
		e := json.NewEncoder(&b)
		e.SetEscapeHTML(false) // a person edits the file: & stays &
		err := e.Encode(s)
		return strings.TrimSuffix(b.String(), "\n"), err
	},
	"c": func(s string) (string, error) { // a newline would end the comment
		for _, r := range s {
			if !unicode.IsPrint(r) {
				return "", fmt.Errorf("a comment can't hold %q", r)
			}
		}
		return s, nil
	},
}).Parse(fileText))

// render is the file for p, or an error and nothing.
func render(p page) ([]byte, error) {
	var b bytes.Buffer
	if err := fileTemplate.Execute(&b, p); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// checkPath says why create couldn't write path. It runs before the first question.
func checkPath(path string) error {
	if path == "" {
		return errors.New("-c needs a file name")
	}
	if _, err := os.Lstat(path); err == nil { // not Stat: create refuses a dangling symlink too
		return fmt.Errorf("%s exists, and init doesn't overwrite a file: move it, or name another with -c", path)
	}
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".understudy-init-*")
	if err == nil {
		err = errors.Join(f.Close(), os.Remove(f.Name()))
	}
	if err != nil {
		return fmt.Errorf("can't write in the folder %s: %w", dir, err)
	}
	return nil
}

// create writes a new file, and leaves none behind when it fails. Only its owner can read it: it
// names users and hosts.
func create(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err = errors.Join(err, f.Close()); err != nil {
		os.Remove(path)
	}
	return err
}

// readBack loads the file as a run does. unsupported is what this build can't run in it.
func readBack(path string) (unsupported []string, err error) {
	c, err := config.Load(path, nil)
	if err != nil {
		return nil, err
	}
	return c.Unsupported(), nil
}
