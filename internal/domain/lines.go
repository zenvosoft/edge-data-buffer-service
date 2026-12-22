package domain

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"zenvosoft.com/edge-data-buffer-service/internal/platform/fault"
	"zenvosoft.com/edge-data-buffer-service/internal/platform/store"
)

const (
	maxClients = 200
	lineIdle   = 10 * time.Minute
)

// listener accepts records as lines of text, for devices that can open a TCP
// connection but not speak HTTP.
type listener struct {
	ln      net.Listener
	port    int64
	problem string
	mu      sync.Mutex
	conns   map[net.Conn]bool
	closed  bool
}

// listen opens, moves or closes (port 0) the line port and returns the problem, if any.
func (s *Service) listen(port int64) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lines != nil {
		if s.lines.port == port && s.lines.problem == "" {
			return ""
		}
		s.lines.close()
		s.lines = nil
	}
	if port == 0 {
		return ""
	}
	l := &listener{port: port, conns: map[net.Conn]bool{}}
	s.lines = l
	host := s.Host
	if host == "" {
		host = "127.0.0.1"
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(host, strconv.FormatInt(port, 10)))
	if err != nil {
		l.problem = err.Error()
		slog.Error("line port", "error", err)
		return l.problem
	}
	l.ln = ln
	go s.accept(l)
	return ""
}

func (l *listener) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	if l.ln != nil {
		_ = l.ln.Close()
	}
	for c := range l.conns {
		_ = c.Close()
	}
}

// LineStatus describes the line port for the settings page.
func (s *Service) LineStatus() string {
	s.mu.Lock()
	l := s.lines
	s.mu.Unlock()
	if l == nil {
		return "off"
	}
	if l.problem != "" {
		return "not open: " + l.problem
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return fmt.Sprintf("open on %s, %d connections", l.ln.Addr(), len(l.conns))
}

func (s *Service) accept(l *listener) {
	for {
		c, err := l.ln.Accept()
		if err != nil {
			return
		}
		l.mu.Lock()
		full := l.closed || len(l.conns) >= maxClients
		if !full {
			l.conns[c] = true
		}
		l.mu.Unlock()
		if full {
			_ = c.Close()
			continue
		}
		go func() {
			s.converse(c)
			_ = c.Close()
			l.mu.Lock()
			delete(l.conns, c)
			l.mu.Unlock()
		}()
	}
}

type line struct {
	stream, run string
	in          In
}

// converse answers each line with OK, NO (never send it again like this) or
// WAIT (keep it and send it later). OK means that the record is on the disk.
func (s *Service) converse(c net.Conn) {
	r := bufio.NewReaderSize(c, MaxData+1024)
	_ = c.SetDeadline(time.Now().Add(15 * time.Second))
	first, err := r.ReadSlice('\n')
	if err != nil {
		return
	}
	secret, ok := strings.CutPrefix(strings.TrimSpace(string(first)), "AUTH ")
	if !ok || s.Check == nil || !s.Check(strings.TrimSpace(secret)) {
		time.Sleep(time.Second) // slows down guessing
		_, _ = fmt.Fprintln(c, "NO the first line must be AUTH and a valid API token of an operator")
		return
	}
	if _, err := fmt.Fprintln(c, "OK"); err != nil {
		return
	}
	for {
		_ = c.SetDeadline(time.Now().Add(lineIdle))
		var group []line
		var broken error // of the line after the group
		// Lines that have already arrived are stored together with one disk write.
		for len(group) < 500 {
			raw, err := r.ReadSlice('\n')
			if errors.Is(err, bufio.ErrBufferFull) {
				_, _ = fmt.Fprintf(c, "NO the line is longer than %d KB\n", MaxData>>10)
				return
			}
			if err != nil {
				s.answer(c, group)
				return
			}
			x, err := parseLine(string(raw))
			if err != nil {
				broken = err
				break
			}
			if len(group) > 0 && (group[0].stream != x.stream || group[0].run != x.run) {
				if !s.answer(c, group) {
					return
				}
				group = nil
			}
			group = append(group, x)
			if more, _ := r.Peek(r.Buffered()); bytes.IndexByte(more, '\n') < 0 {
				break
			}
		}
		if !s.answer(c, group) {
			return
		}
		if broken != nil {
			if _, err := fmt.Fprintln(c, "NO "+broken.Error()); err != nil {
				return
			}
		}
	}
}

// answer stores lines of one stream and answers each of them.
func (s *Service) answer(c net.Conn, group []line) bool {
	if len(group) == 0 {
		return true
	}
	in := make([]In, len(group))
	for i, x := range group {
		in[i] = x.in
	}
	var out bytes.Buffer
	if _, err := s.Ingest(group[0].stream, group[0].run, in); err == nil {
		for _, x := range group {
			fmt.Fprintf(&out, "OK %d\n", x.in.Seq)
		}
	} else {
		// Find out which lines are at fault. Nothing was stored so far.
		for _, x := range group {
			_, err := s.Ingest(x.stream, x.run, []In{x.in})
			f, known := fault.As(err)
			switch {
			case err == nil:
				fmt.Fprintf(&out, "OK %d\n", x.in.Seq)
			case known:
				fmt.Fprintf(&out, "NO %s\n", f.Message)
			default:
				fmt.Fprintf(&out, "WAIT %s\n", err)
			}
		}
	}
	_, err := c.Write(out.Bytes())
	return err == nil
}

// parseLine reads "STREAM[@RUN] NUMBER TIME DATA". A dash stands for no number
// or for the time of arrival. Data that is not JSON is kept as text.
func parseLine(raw string) (line, error) {
	var l line
	parts := strings.SplitN(strings.TrimSpace(raw), " ", 4)
	if len(parts) < 4 {
		return l, errors.New("a line needs stream, number, time and data, with one space between them")
	}
	l.stream, l.run, _ = strings.Cut(parts[0], "@")
	if parts[1] != "-" {
		n, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || n < 1 {
			return l, fmt.Errorf("%q is not a number from 1 on", parts[1])
		}
		l.in.Seq = n
	}
	if parts[2] != "-" {
		t, err := time.Parse(time.RFC3339, parts[2])
		if err != nil {
			return l, fmt.Errorf("%q is not a time such as 2026-03-01T06:00:00Z", parts[2])
		}
		l.in.At = &t
	}
	l.in.Data = asJSON(parts[3])
	return l, nil
}

func asJSON(text string) json.RawMessage {
	if json.Valid([]byte(text)) {
		return json.RawMessage(text)
	}
	raw, _ := json.Marshal(text) // a string always works
	return raw
}

// Import is a file that was loaded by hand.
type Import struct {
	store.Meta
	Name       string `json:"name"`
	SHA        string `json:"sha"`
	By         string `json:"by"`
	Records    int64  `json:"records"`
	Duplicates int64  `json:"duplicates"`
}

type importGroup struct {
	stream, run string
	in          []In
}

// parseImport reads NDJSON, as this program writes it, or a CSV table with
// column names in the first line. It returns groups in the order of the file.
func parseImport(raw []byte, stream string) ([]importGroup, error) {
	raw = bytes.TrimSpace(bytes.TrimPrefix(raw, []byte("\xef\xbb\xbf")))
	if len(raw) == 0 {
		return nil, fault.Invalid("file", "The file is empty.")
	}
	if !utf8.Valid(raw) || bytes.IndexByte(raw, 0) >= 0 {
		return nil, fault.Invalid("file", "This is not a text file in UTF-8.")
	}
	var out []importGroup
	add := func(stream, run string, in In) {
		if n := len(out); n == 0 || out[n-1].stream != stream || out[n-1].run != run || len(out[n-1].in) == MaxBatch {
			out = append(out, importGroup{stream: stream, run: run})
		}
		g := &out[len(out)-1]
		g.in = append(g.in, in)
	}
	if raw[0] == '{' {
		for i, text := range bytes.Split(raw, []byte("\n")) {
			if text = bytes.TrimSpace(text); len(text) == 0 {
				continue
			}
			var x struct {
				Buffer string          `json:"buffer"`
				Stream string          `json:"stream"`
				N      int64           `json:"n"`
				Seq    int64           `json:"seq"`
				Run    string          `json:"run"`
				At     *time.Time      `json:"at"`
				Data   json.RawMessage `json:"data"`
			}
			if err := json.Unmarshal(text, &x); err != nil || len(x.Data) == 0 {
				return nil, fault.Invalid("file", "Line %d is not a record in JSON with data.", i+1)
			}
			if x.Stream == "" || stream != "" {
				x.Stream = stream
			}
			if x.Stream == "" {
				return nil, fault.Invalid("stream", "Line %d names no stream. Choose one.", i+1)
			}
			if x.Buffer != "" && x.N > 0 {
				x.Seq, x.Run = x.N, x.Buffer // the numbers of the other buffer have no gaps
			}
			add(Code(x.Stream), x.Run, In{Seq: x.Seq, At: x.At, Data: x.Data})
		}
		return out, nil
	}
	if stream == "" {
		return nil, fault.Invalid("stream", "Choose the stream of this table.")
	}
	r := csv.NewReader(bytes.NewReader(raw))
	if head, _, _ := bytes.Cut(raw, []byte("\n")); bytes.Count(head, []byte(";")) > bytes.Count(head, []byte(",")) {
		r.Comma = ';'
	}
	rows, err := r.ReadAll()
	if err != nil {
		return nil, fault.Invalid("file", "The table cannot be read: %v", err)
	}
	if len(rows) < 2 {
		return nil, fault.Invalid("file", "The table has no rows below the column names.")
	}
	for i, row := range rows[1:] {
		var in In
		data := map[string]json.RawMessage{}
		for k, cell := range row {
			cell = strings.TrimSpace(cell)
			switch name := strings.TrimSpace(rows[0][k]); strings.ToLower(name) {
			case "seq", "number":
				if cell == "" {
					continue
				}
				if in.Seq, err = strconv.ParseInt(cell, 10, 64); err != nil || in.Seq < 1 {
					return nil, fault.Invalid("file", "Row %d: %q is not a number from 1 on.", i+2, cell)
				}
			case "at", "time", "timestamp":
				t, err := parseTime(cell)
				if err != nil {
					return nil, fault.Invalid("file", "Row %d: %q is not a time such as 2026-03-01 06:00:00.", i+2, cell)
				}
				in.At = &t
			case "":
				return nil, fault.Invalid("file", "Column %d has no name.", k+1)
			default:
				if cell == "" {
					data[name] = json.RawMessage("null")
				} else {
					data[name] = number(cell)
				}
			}
		}
		if in.Data, err = json.Marshal(data); err != nil {
			return nil, err
		}
		add(Code(stream), "", in)
	}
	return out, nil
}

var reNumber = regexp.MustCompile(`^-?(0|[1-9]\d{0,14})(\.\d+)?$`)

// number keeps codes such as 00123 as text.
func number(cell string) json.RawMessage {
	if reNumber.MatchString(cell) || cell == "true" || cell == "false" {
		return json.RawMessage(cell)
	}
	raw, _ := json.Marshal(cell) // a string always works
	return raw
}

func parseTime(text string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, text); err == nil {
		return t, nil
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02 15:04"} {
		if t, err := time.ParseInLocation(layout, text, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, errors.New("no time")
}
