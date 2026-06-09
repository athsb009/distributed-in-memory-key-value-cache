// Package protocol defines the text-based wire format used by distcache.
//
// Commands:
//   SET <key> <ttl_ms> <value_len>\r\n<value>\r\n
//   GET <key>\r\n
//   DEL <key>\r\n
//
// Responses:
//   +OK\r\n
//   +VALUE <len>\r\n<value>\r\n
//   -NIL\r\n
//   -ERR <message>\r\n
//
// Design note: a custom text protocol (vs HTTP/JSON) is intentional.
// It minimises per-request overhead and is a common pattern in real caches
// (Redis, Memcached). The \r\n framing makes it easy to test with netcat/telnet.
package protocol

import (
	"bufio"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// CmdType identifies which operation a parsed command requests.
type CmdType int

const (
	CmdSet CmdType = iota
	CmdGet
	CmdDel
)

// Command is a fully-parsed client request.
type Command struct {
	Type  CmdType
	Key   string
	Value []byte
	TTL   time.Duration // only meaningful for SET
}

// ParseCommand reads exactly one command from r.
// It blocks until a complete command is available or an error occurs.
func ParseCommand(r *bufio.Reader) (*Command, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}

	parts := strings.Fields(line)
	if len(parts) == 0 {
		return nil, fmt.Errorf("empty command")
	}

	switch strings.ToUpper(parts[0]) {
	case "GET":
		if len(parts) != 2 {
			return nil, fmt.Errorf("GET requires exactly 1 argument")
		}
		return &Command{Type: CmdGet, Key: parts[1]}, nil

	case "DEL":
		if len(parts) != 2 {
			return nil, fmt.Errorf("DEL requires exactly 1 argument")
		}
		return &Command{Type: CmdDel, Key: parts[1]}, nil

	case "SET":
		// SET <key> <ttl_ms> <value_len>
		if len(parts) != 4 {
			return nil, fmt.Errorf("SET requires key, ttl_ms, value_len")
		}
		key := parts[1]
		ttlMs, err := strconv.ParseInt(parts[2], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid ttl_ms: %w", err)
		}
		vlen, err := strconv.Atoi(parts[3])
		if err != nil {
			return nil, fmt.Errorf("invalid value_len: %w", err)
		}
		value, err := readBytes(r, vlen)
		if err != nil {
			return nil, fmt.Errorf("reading value: %w", err)
		}
		var ttl time.Duration
		if ttlMs > 0 {
			ttl = time.Duration(ttlMs) * time.Millisecond
		}
		return &Command{Type: CmdSet, Key: key, Value: value, TTL: ttl}, nil

	default:
		return nil, fmt.Errorf("unknown command: %s", parts[0])
	}
}

// WriteOK writes a success acknowledgement.
func WriteOK(w *bufio.Writer) error {
	_, err := fmt.Fprint(w, "+OK\r\n")
	if err != nil {
		return err
	}
	return w.Flush()
}

// WriteValue writes a value response.
func WriteValue(w *bufio.Writer, value []byte) error {
	_, err := fmt.Fprintf(w, "+VALUE %d\r\n", len(value))
	if err != nil {
		return err
	}
	_, err = w.Write(value)
	if err != nil {
		return err
	}
	_, err = fmt.Fprint(w, "\r\n")
	if err != nil {
		return err
	}
	return w.Flush()
}

// WriteNil writes a cache-miss response.
func WriteNil(w *bufio.Writer) error {
	_, err := fmt.Fprint(w, "-NIL\r\n")
	if err != nil {
		return err
	}
	return w.Flush()
}

// WriteErr writes an error response.
func WriteErr(w *bufio.Writer, msg string) error {
	_, err := fmt.Fprintf(w, "-ERR %s\r\n", msg)
	if err != nil {
		return err
	}
	return w.Flush()
}

// readLine reads up to and including \r\n, returning the line without the delimiter.
func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}

// readBytes reads exactly n bytes and then consumes the trailing \r\n.
func readBytes(r *bufio.Reader, n int) ([]byte, error) {
	buf := make([]byte, n)
	_, err := r.Read(buf)
	if err != nil {
		return nil, err
	}
	// consume \r\n
	if _, err := readLine(r); err != nil {
		return nil, err
	}
	return buf, nil
}
