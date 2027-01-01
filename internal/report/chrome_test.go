//go:build chrome

package report

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// chrome is a headless Chrome of the tests' own. They talk to it through --remote-debugging-pipe, in
// JSON messages that end in a zero byte, so they need no port and no module. The commands and events
// are those of the Chrome DevTools Protocol.
type chrome struct {
	to        *os.File
	process   *os.Process
	downloads string // the folder that a click saves into
	saved     int    // downloads that had the right name and bytes

	// patience is how long the tests wait for any one thing. After one wait in vain it is short, so that
	// a gate in which nothing comes ends too, and says so.
	patience time.Duration

	// url is a server on 127.0.0.1 that no page may ask for anything, and hits is how often one did.
	url  string
	hits atomic.Int64

	mu      sync.Mutex
	calls   int
	replies map[int]chan message
	events  []message
	more    chan struct{} // closed, and made anew, with each event
	gone    chan struct{} // closed when the pipe from Chrome ends
}

// message is a reply, which has an ID, or an event, which has a Method.
type message struct {
	ID             int
	SessionID      string
	Method         string
	Params, Result json.RawMessage
	Error          *struct{ Message string }
}

// findChrome is the path of the Chrome to use.
func findChrome() (string, error) {
	if bin := os.Getenv("CHROME_BIN"); bin != "" {
		path, err := exec.LookPath(bin)
		if err != nil {
			return "", fmt.Errorf("no Chrome found: CHROME_BIN: %w", err)
		}
		return path, nil
	}
	for _, name := range []string{"google-chrome", "google-chrome-stable", "chromium", "chromium-browser",
		"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"} {
		if path, err := exec.LookPath(name); err == nil {
			return path, nil
		}
	}
	return "", errors.New("no Chrome found: install Google Chrome or Chromium, or set CHROME_BIN to its path")
}

// startChrome starts a Chrome that ends with the test. Without one the test fails: a skip would look
// like a page that was checked.
func startChrome(t *testing.T) *chrome {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	bin, err := findChrome()
	must(err)
	profile := t.TempDir()
	// A new Chrome took 4.6 s for its first download.
	c := &chrome{downloads: t.TempDir(), patience: 30 * time.Second,
		replies: map[int]chan message{}, more: make(chan struct{}), gone: make(chan struct{})}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c.hits.Add(1)
		w.Header().Set("Content-Type", "image/svg+xml")
		io.WriteString(w, `<svg xmlns="http://www.w3.org/2000/svg" width="1" height="1"/>`)
	}))
	t.Cleanup(server.Close)
	c.url = server.URL

	in, to, err := os.Pipe()
	must(err)
	from, out, err := os.Pipe()
	must(err)
	c.to = to
	log, err := os.Create(filepath.Join(t.TempDir(), "chrome.log"))
	must(err)
	cmd := exec.Command(bin, "--headless", "--remote-debugging-pipe", "--user-data-dir="+profile,
		"--no-first-run", "--no-default-browser-check", "--hide-scrollbars",
		"--use-mock-keychain", "--password-store=basic", // else macOS asks for the Keychain
		// No calls home, and no name that a page asks for is looked up.
		"--disable-background-networking", "--disable-component-update", "--disable-sync", "--disable-default-apps",
		"--disable-extensions", "--disable-breakpad", "--host-resolver-rules=MAP * ~NOTFOUND , EXCLUDE 127.0.0.1",
		"about:blank")
	cmd.ExtraFiles = []*os.File{in, out} // its file descriptors 3 and 4
	cmd.Stdout, cmd.Stderr = log, log
	must(cmd.Start())
	c.process = cmd.Process
	in.Close()
	out.Close()
	log.Close()
	ended := make(chan struct{})
	go func() {
		cmd.Wait()
		close(ended)
	}()
	go c.listen(from)
	t.Cleanup(func() {
		c.call("", "Browser.close", nil, nil) // whether it did is what the wait below finds out
		select {
		case <-ended:
		case <-time.After(c.patience):
			t.Errorf("waited %v for Chrome to end, and killed it", c.patience)
			c.process.Kill()
			<-ended
		}
		to.Close()
		from.Close()
	})
	if err := c.call("", "Browser.setDownloadBehavior", map[string]any{"behavior": "allowAndName", "downloadPath": c.downloads, "eventsEnabled": true}, nil); err != nil {
		t.Fatalf("%s doesn't start: %v\n%s", bin, err, readFile(t, log.Name()))
	}
	return c
}

// listen hands out what Chrome sends, until the pipe ends.
func (c *chrome) listen(from io.Reader) {
	defer close(c.gone)
	for r := bufio.NewReader(from); ; {
		b, err := r.ReadBytes(0)
		if err != nil {
			return
		}
		var m message
		if json.Unmarshal(b[:len(b)-1], &m) != nil {
			continue // the call that waits for it says what is missing
		}
		c.mu.Lock()
		if m.Method != "" {
			c.events = append(c.events, m)
			close(c.more)
			c.more = make(chan struct{})
		} else if reply := c.replies[m.ID]; reply != nil {
			reply <- m
			delete(c.replies, m.ID)
		}
		c.mu.Unlock()
	}
}

// call sends one command, to the browser or to the tab of a session, and puts its reply into result.
func (c *chrome) call(session, method string, params, result any) error {
	reply := make(chan message, 1)
	c.mu.Lock()
	c.calls++
	id := c.calls
	c.replies[id] = reply
	c.mu.Unlock()
	command := map[string]any{"id": id, "method": method}
	if params != nil {
		command["params"] = params
	}
	if session != "" {
		command["sessionId"] = session
	}
	b, err := json.Marshal(command)
	if err != nil {
		return err
	}
	if err := c.to.SetWriteDeadline(time.Now().Add(c.patience)); err != nil {
		return err
	}
	if _, err := c.to.Write(append(b, 0)); err != nil {
		return fmt.Errorf("Chrome doesn't take the command %s: %w", method, err)
	}
	select {
	case m := <-reply:
		if m.Error != nil {
			return fmt.Errorf("%s: %s", method, m.Error.Message)
		}
		if result == nil {
			return nil
		}
		return json.Unmarshal(m.Result, result)
	case <-c.gone:
		return fmt.Errorf("Chrome ended while the test waited for its reply to %s", method)
	case <-time.After(c.patience):
		c.process.Kill() // it won't reply to the next one either
		return fmt.Errorf("waited %v for Chrome's reply to %s, and killed it", c.patience, method)
	}
}

// since is the events from a mark on, and a channel that closes when there are more.
func (c *chrome) since(mark int) ([]message, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.events[mark:]), c.more
}

// mark is the place in the events where the next one will be.
func (c *chrome) mark() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
}

// wait returns the first event from the mark on that ok accepts. what names it when it never comes.
func (c *chrome) wait(mark int, what string, ok func(message) bool) (message, error) {
	waited, deadline := c.patience, time.After(c.patience)
	for {
		events, more := c.since(mark)
		if i := slices.IndexFunc(events, ok); i >= 0 {
			return events[i], nil
		}
		select {
		case <-more:
		case <-c.gone:
			return message{}, fmt.Errorf("Chrome ended while the test waited for %s", what)
		case <-deadline:
			c.patience = 3 * time.Second
			return message{}, fmt.Errorf("waited %v for %s", waited, what)
		}
	}
}

// view is the window that a page is looked at in.
type view struct {
	width, height int
	scheme        string // light or dark
}

func (v view) String() string { return fmt.Sprintf("%d-%s", v.width, v.scheme) }

// tab is one open page. A fault of the driver ends its test.
type tab struct {
	t               *testing.T
	c               *chrome
	target, session string
	url             string
	from            int // the mark of the page's first event
}

// open opens the page from a file, as a reader does, with scripts on.
func (c *chrome) open(t *testing.T, html []byte, v view) *tab {
	t.Helper()
	path := filepath.Join(t.TempDir(), "report.html")
	if err := os.WriteFile(path, html, 0o644); err != nil {
		t.Fatal(err)
	}
	p := &tab{t: t, c: c, url: (&url.URL{Scheme: "file", Path: path}).String()}
	var target struct{ TargetID string }
	p.must(c.call("", "Target.createTarget", map[string]any{"url": "about:blank"}, &target))
	p.target = target.TargetID
	var session struct{ SessionID string }
	p.must(c.call("", "Target.attachToTarget", map[string]any{"targetId": p.target, "flatten": true}, &session))
	p.session = session.SessionID
	for _, domain := range []string{"Page", "Network", "Runtime", "Log"} {
		p.call(domain+".enable", nil, nil)
	}
	// A window can't be narrower than 500 px, and has the colours of the machine it is on.
	p.call("Emulation.setDeviceMetricsOverride", map[string]any{"width": v.width, "height": v.height, "deviceScaleFactor": 1, "mobile": v.width < 500}, nil)
	p.call("Emulation.setEmulatedMedia", map[string]any{"features": []map[string]string{{"name": "prefers-color-scheme", "value": v.scheme}}}, nil)
	p.from = c.mark()
	var went struct{ ErrorText string }
	p.call("Page.navigate", map[string]any{"url": p.url}, &went)
	if went.ErrorText != "" {
		t.Fatalf("%s doesn't open: %s", p.url, went.ErrorText)
	}
	_, err := c.wait(p.from, "the page to load", func(e message) bool {
		return e.SessionID == p.session && e.Method == "Page.loadEventFired"
	})
	p.must(err)
	return p
}

func (p *tab) must(err error) {
	p.t.Helper()
	if err != nil {
		p.t.Fatal(err)
	}
}

func (p *tab) call(method string, params, result any) {
	p.t.Helper()
	p.must(p.c.call(p.session, method, params, result))
}

func (p *tab) close() {
	p.t.Helper()
	p.must(p.c.call("", "Target.closeTarget", map[string]any{"targetId": p.target}, nil))
}

// eval puts the value of a JavaScript expression into result.
func (p *tab) eval(js string, result any) {
	p.t.Helper()
	var reply struct {
		Result           struct{ Value json.RawMessage }
		ExceptionDetails *struct{ Exception struct{ Description string } }
	}
	p.call("Runtime.evaluate", map[string]any{"expression": js, "returnByValue": true}, &reply)
	if reply.ExceptionDetails != nil {
		p.t.Fatalf("the test's own script fails: %s", reply.ExceptionDetails.Exception.Description)
	}
	p.must(json.Unmarshal(reply.Result.Value, result))
}

// asked is what the page has asked for, itself first, and said what it has put on the console.
func (p *tab) asked() (urls, said []string) {
	events, _ := p.c.since(p.from)
	for _, e := range events {
		if e.SessionID != p.session {
			continue
		}
		switch e.Method {
		case "Network.requestWillBeSent":
			var sent struct{ Request struct{ URL string } }
			p.must(json.Unmarshal(e.Params, &sent))
			urls = append(urls, sent.Request.URL)
		case "Log.entryAdded":
			var added struct{ Entry struct{ Text string } }
			p.must(json.Unmarshal(e.Params, &added))
			said = append(said, added.Entry.Text)
		case "Runtime.consoleAPICalled", "Runtime.exceptionThrown":
			said = append(said, string(e.Params))
		}
	}
	return urls, said
}

// save clicks the page's download link number i with the mouse, and returns the name and the content of
// the file that Chrome saves.
func (p *tab) save(i int) (name string, content []byte, err error) {
	p.t.Helper()
	var at *struct{ X, Y float64 }
	p.eval(fmt.Sprintf(`(() => {
		const e = document.querySelectorAll('a[download]')[%d];
		e.scrollIntoView({block: 'center'});
		const box = e.getClientRects()[0], seen = visualViewport; // a phone zooms out of a page that is too wide
		return box ? {X: (box.left + box.width / 2 - seen.offsetLeft) * seen.scale, Y: (box.top + box.height / 2 - seen.offsetTop) * seen.scale} : null;
	})()`, i), &at)
	if at == nil {
		return "", nil, errors.New("it can't be seen")
	}
	mark := p.c.mark()
	for _, kind := range []string{"mousePressed", "mouseReleased"} {
		p.call("Input.dispatchMouseEvent", map[string]any{"type": kind, "x": at.X, "y": at.Y, "button": "left", "clickCount": 1}, nil)
	}
	var file struct{ GUID, SuggestedFilename, State string }
	if _, err = p.c.wait(mark, "a download to begin", func(e message) bool {
		return e.Method == "Browser.downloadWillBegin" && json.Unmarshal(e.Params, &file) == nil
	}); err != nil {
		return "", nil, err
	}
	name, id := file.SuggestedFilename, file.GUID
	if _, err = p.c.wait(mark, "the download of "+name+" to end", func(e message) bool {
		return e.Method == "Browser.downloadProgress" && json.Unmarshal(e.Params, &file) == nil && file.GUID == id && file.State != "inProgress"
	}); err != nil {
		return name, nil, err
	}
	if file.State != "completed" {
		return name, nil, fmt.Errorf("the download of %s is %s", name, file.State)
	}
	content, err = os.ReadFile(filepath.Join(p.c.downloads, id)) // named by its ID: behavior allowAndName
	return name, content, err
}

// sheet is the paper that a page is printed on: its size in inches, and the scale, where 1 is 100%.
type sheet struct {
	name                 string
	width, height, scale float64
}

// sheets are the paper that the page is made for. At 200%, A4 is narrower than A5.
var sheets = []sheet{{"A4", 8.27, 11.69, 1}, {"A5", 5.83, 8.27, 1}, {"A4 at 200%", 8.27, 11.69, 2}}

// paper is the page as a PDF. Without a size Chrome takes Letter, which is wider than A4.
func (p *tab) paper(s sheet) []byte {
	p.t.Helper()
	var pdf struct{ Data []byte }
	p.call("Page.printToPDF", map[string]any{"preferCSSPageSize": true, "paperWidth": s.width, "paperHeight": s.height, "scale": s.scale}, &pdf)
	return pdf.Data
}

// picture is the whole page as a PNG.
func (p *tab) picture() []byte {
	p.t.Helper()
	var clip struct{ Width, Height float64 }
	p.eval(`({Width: innerWidth, Height: document.documentElement.scrollHeight})`, &clip)
	var png struct{ Data []byte }
	p.call("Page.captureScreenshot", map[string]any{"captureBeyondViewport": true,
		"clip": map[string]any{"x": 0, "y": 0, "width": clip.Width, "height": clip.Height, "scale": 1}}, &png)
	return png.Data
}
