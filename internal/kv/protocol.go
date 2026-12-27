package kv

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
)

// DefaultMaxLineBytes caps a single inbound command line to defend against OOM DoS.
const DefaultMaxLineBytes = 64 * 1024

// ErrLineTooLong is returned when a client sends a command exceeding MaxLineBytes.
var ErrLineTooLong = errors.New("command line too long")

const maxTTLSeconds = math.MaxInt64 / int64(time.Second)

// StoreAPI is a consumer-side interface: only the methods the protocol needs.
// In Go, interfaces are satisfied implicitly — *Store doesn't declare "implements".
type StoreAPI interface {
	Set(key string, value []byte, ttl time.Duration) error
	SetNX(key string, value []byte, ttl time.Duration) (bool, error)
	Get(key string) ([]byte, error)
	Delete(key string) bool
	Incr(key string) (int64, error)
	Expire(key string, ttl time.Duration) (bool, error)
	TTL(key string) int64
	Keys() []string
}

// StreamOptions configures HandleStreamWithOptions.
type StreamOptions struct {
	MaxLineBytes int
	OnCommand    func(cmd string)
}

// HandleStream speaks a bounded, line-oriented protocol over ANY io.Reader / io.Writer:
//   - PING                   -> PONG
//   - SET key val [ttl_s]    -> OK
//   - SETNX key val [ttl_s]  -> 1 | 0
//   - GET key                -> <val> | (nil)
//   - DEL key                -> 1 | 0
//   - INCR key               -> <new_int>
//   - EXPIRE key ttl_s       -> 1 | 0
//   - TTL key                -> <secs> | -1 (no expiry) | -2 (missing)
//   - KEYS                   -> k1,k2,... | (empty)
//   - QUIT                   -> BYE (closes stream)
//
// Values containing spaces can be double-quoted (supports \", \\, \n, \t).
func HandleStream(ctx context.Context, r io.Reader, w io.Writer, store StoreAPI) error {
	return HandleStreamWithOptions(ctx, r, w, store, StreamOptions{})
}

// HandleStreamWithOptions runs the protocol loop with configurable limits and hooks.
func HandleStreamWithOptions(ctx context.Context, r io.Reader, w io.Writer, store StoreAPI, opts StreamOptions) error {
	maxBytes := opts.MaxLineBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxLineBytes
	}

	br := bufio.NewReaderSize(r, min(maxBytes, 4096))
	bw := bufio.NewWriter(w)

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		line, err := readLineBounded(br, maxBytes)
		if errors.Is(err, ErrLineTooLong) {
			_, _ = fmt.Fprintf(bw, "ERR %s (max %d bytes)\n", ErrLineTooLong.Error(), maxBytes)
			_ = bw.Flush()
			return err
		}

		if len(line) > 0 {
			resp, cmd, quit := execLine(strings.TrimSpace(line), store)
			if cmd != "" && opts.OnCommand != nil {
				opts.OnCommand(cmd)
			}
			if resp != "" {
				if _, werr := fmt.Fprintf(bw, "%s\n", resp); werr != nil {
					return werr
				}
				if ferr := bw.Flush(); ferr != nil {
					return ferr
				}
			}
			if quit {
				return nil
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func readLineBounded(br *bufio.Reader, maxBytes int) (string, error) {
	var buf []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(buf)+len(frag) > maxBytes {
			return "", ErrLineTooLong
		}
		if err == nil {
			if len(buf) == 0 {
				return string(frag), nil
			}
			buf = append(buf, frag...)
			return string(buf), nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			buf = append(buf, frag...)
			continue
		}
		if len(buf) == 0 {
			return string(frag), err
		}
		buf = append(buf, frag...)
		return string(buf), err
	}
}

func tokenize(line string) ([]string, error) {
	var tokens []string
	var cur strings.Builder
	inQuote := false
	hasToken := false

	for i := 0; i < len(line); i++ {
		ch := line[i]
		if inQuote {
			if ch == '\\' && i+1 < len(line) {
				i++
				switch line[i] {
				case '"':
					cur.WriteByte('"')
				case '\\':
					cur.WriteByte('\\')
				case 'n':
					cur.WriteByte('\n')
				case 't':
					cur.WriteByte('\t')
				default:
					cur.WriteByte(line[i])
				}
				continue
			}
			if ch == '"' {
				inQuote = false
				continue
			}
			cur.WriteByte(ch)
			continue
		}

		switch ch {
		case ' ', '\t', '\r', '\n':
			if hasToken {
				tokens = append(tokens, cur.String())
				cur.Reset()
				hasToken = false
			}
		case '"':
			inQuote = true
			hasToken = true
		default:
			cur.WriteByte(ch)
			hasToken = true
		}
	}

	if inQuote {
		return nil, errors.New("unterminated quoted string")
	}
	if hasToken {
		tokens = append(tokens, cur.String())
	}
	return tokens, nil
}

func parseTTLSeconds(raw string) (time.Duration, error) {
	secs, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || secs < 0 {
		return 0, errors.New("ttl_seconds must be a non-negative integer")
	}
	if secs > maxTTLSeconds {
		return 0, fmt.Errorf("ttl_seconds exceeds maximum (%d)", maxTTLSeconds)
	}
	return time.Duration(secs) * time.Second, nil
}

func formatStoreErr(err error) string {
	var argErr *InvalidArgError
	if errors.As(err, &argErr) {
		return fmt.Sprintf("ERR bad %s arg: %s", argErr.Command, argErr.Reason)
	}
	return "ERR " + err.Error()
}

func execLine(line string, store StoreAPI) (resp string, cmd string, quit bool) {
	if line == "" {
		return "", "", false
	}

	parts, err := tokenize(line)
	if err != nil {
		return "ERR " + err.Error(), "", false
	}
	if len(parts) == 0 {
		return "", "", false
	}

	cmd = strings.ToUpper(parts[0])

	switch cmd {
	case "PING":
		if len(parts) != 1 {
			return "ERR usage: PING", cmd, false
		}
		return "PONG", cmd, false

	case "QUIT":
		if len(parts) != 1 {
			return "ERR usage: QUIT", cmd, false
		}
		return "BYE", cmd, true

	case "KEYS":
		if len(parts) != 1 {
			return "ERR usage: KEYS", cmd, false
		}
		keys := store.Keys()
		if len(keys) == 0 {
			return "(empty)", cmd, false
		}
		return strings.Join(keys, ","), cmd, false

	case "GET":
		if len(parts) != 2 {
			return "ERR usage: GET key", cmd, false
		}
		val, err := store.Get(parts[1])
		if errors.Is(err, ErrNotFound) {
			return "(nil)", cmd, false
		}
		if err != nil {
			return formatStoreErr(err), cmd, false
		}
		return string(val), cmd, false

	case "DEL":
		if len(parts) != 2 {
			return "ERR usage: DEL key", cmd, false
		}
		if store.Delete(parts[1]) {
			return "1", cmd, false
		}
		return "0", cmd, false

	case "SET":
		if len(parts) < 3 || len(parts) > 4 {
			return "ERR usage: SET key value [ttl_seconds]", cmd, false
		}
		var ttl time.Duration
		if len(parts) == 4 {
			ttl, err = parseTTLSeconds(parts[3])
			if err != nil {
				return "ERR " + err.Error(), cmd, false
			}
		}
		if err := store.Set(parts[1], []byte(parts[2]), ttl); err != nil {
			return formatStoreErr(err), cmd, false
		}
		return "OK", cmd, false

	case "SETNX":
		if len(parts) < 3 || len(parts) > 4 {
			return "ERR usage: SETNX key value [ttl_seconds]", cmd, false
		}
		var ttl time.Duration
		if len(parts) == 4 {
			ttl, err = parseTTLSeconds(parts[3])
			if err != nil {
				return "ERR " + err.Error(), cmd, false
			}
		}
		ok, err := store.SetNX(parts[1], []byte(parts[2]), ttl)
		if err != nil {
			return formatStoreErr(err), cmd, false
		}
		if ok {
			return "1", cmd, false
		}
		return "0", cmd, false

	case "INCR":
		if len(parts) != 2 {
			return "ERR usage: INCR key", cmd, false
		}
		n, err := store.Incr(parts[1])
		if err != nil {
			return formatStoreErr(err), cmd, false
		}
		return strconv.FormatInt(n, 10), cmd, false

	case "EXPIRE":
		if len(parts) != 3 {
			return "ERR usage: EXPIRE key ttl_seconds", cmd, false
		}
		ttl, err := parseTTLSeconds(parts[2])
		if err != nil {
			return "ERR " + err.Error(), cmd, false
		}
		ok, err := store.Expire(parts[1], ttl)
		if err != nil {
			return formatStoreErr(err), cmd, false
		}
		if ok {
			return "1", cmd, false
		}
		return "0", cmd, false

	case "TTL":
		if len(parts) != 2 {
			return "ERR usage: TTL key", cmd, false
		}
		return strconv.FormatInt(store.TTL(parts[1]), 10), cmd, false

	default:
		return "ERR unknown command: " + cmd, cmd, false
	}
}
