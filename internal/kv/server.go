package kv

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// ServerOption customizes Server behavior.
type ServerOption func(*Server)

// WithMaxConns limits concurrent TCP connections (0 = unlimited).
func WithMaxConns(n int) ServerOption {
	return func(s *Server) {
		if n > 0 {
			s.sem = make(chan struct{}, n)
		}
	}
}

// WithReadTimeout sets a per-read deadline on client connections (0 = none).
func WithReadTimeout(d time.Duration) ServerOption {
	return func(s *Server) {
		if d >= 0 {
			s.readTimeout = d
		}
	}
}

// WithWriteTimeout sets a per-write deadline on client connections (0 = none).
func WithWriteTimeout(d time.Duration) ServerOption {
	return func(s *Server) {
		if d >= 0 {
			s.writeTimeout = d
		}
	}
}

// WithMaxLineBytes caps the maximum inbound command size in bytes.
func WithMaxLineBytes(n int) ServerOption {
	return func(s *Server) {
		if n > 0 {
			s.maxLineBytes = n
		}
	}
}

// Server accepts TCP connections and handles them concurrently.
// It enforces connection caps, optional I/O timeouts, tracks metrics,
// and drains all handler goroutines cleanly on shutdown.
type Server struct {
	store        StoreAPI
	logger       *slog.Logger
	sem          chan struct{}
	readTimeout  time.Duration
	writeTimeout time.Duration
	maxLineBytes int

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup

	activeConns   atomic.Int64
	totalConns    atomic.Uint64
	rejectedConns atomic.Uint64
	commandsTotal atomic.Uint64
}

func NewServer(store StoreAPI, logger *slog.Logger, opts ...ServerOption) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{
		store:        store,
		logger:       logger,
		maxLineBytes: DefaultMaxLineBytes,
		conns:        make(map[net.Conn]struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// ServerStats captures runtime server counters.
type ServerStats struct {
	ActiveConns   int64
	TotalConns    uint64
	RejectedConns uint64
	CommandsTotal uint64
}

// Stats returns a snapshot of server connection and command counters.
func (s *Server) Stats() ServerStats {
	return ServerStats{
		ActiveConns:   s.activeConns.Load(),
		TotalConns:    s.totalConns.Load(),
		RejectedConns: s.rejectedConns.Load(),
		CommandsTotal: s.commandsTotal.Load(),
	}
}

// Serve runs until ctx is cancelled or ln returns a fatal error.
// Passing net.Listener directly makes tests bind port :0 with zero port collisions.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	// Close the listener and all active connections when ctx is cancelled.
	// Closing a net.Conn unblocks any goroutine stuck inside Read().
	stop := context.AfterFunc(ctx, func() {
		_ = ln.Close()
		s.closeAllConns()
	})
	defer stop()

	// Wait for all connection goroutines to finish before Serve returns.
	defer s.wg.Wait()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}

		if s.sem != nil {
			select {
			case s.sem <- struct{}{}:
			default:
				s.rejectedConns.Add(1)
				_, _ = conn.Write([]byte("ERR max connections reached\n"))
				_ = conn.Close()
				continue
			}
		}

		s.totalConns.Add(1)
		s.activeConns.Add(1)
		s.trackConn(conn, true)
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				if s.sem != nil {
					<-s.sem
				}
			}()
			defer s.activeConns.Add(-1)
			defer s.trackConn(c, false)
			defer c.Close()

			dc := &deadlineConn{
				Conn:         c,
				readTimeout:  s.readTimeout,
				writeTimeout: s.writeTimeout,
			}

			opts := StreamOptions{
				MaxLineBytes: s.maxLineBytes,
				OnCommand: func(_ string) {
					s.commandsTotal.Add(1)
				},
			}

			if err := HandleStreamWithOptions(ctx, dc, dc, s.store, opts); err != nil && ctx.Err() == nil && !errors.Is(err, net.ErrClosed) {
				s.logger.Debug("connection error", "remote", c.RemoteAddr().String(), "err", err)
			}
		}(conn)
	}
}

func (s *Server) trackConn(c net.Conn, add bool) {
	s.mu.Lock()
	if add {
		s.conns[c] = struct{}{}
	} else {
		delete(s.conns, c)
	}
	s.mu.Unlock()
}

func (s *Server) closeAllConns() {
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
}

// deadlineConn refreshes per-operation read/write deadlines before each I/O call.
type deadlineConn struct {
	net.Conn
	readTimeout  time.Duration
	writeTimeout time.Duration
}

func (d *deadlineConn) Read(p []byte) (int, error) {
	if d.readTimeout > 0 {
		_ = d.Conn.SetReadDeadline(time.Now().Add(d.readTimeout))
	}
	return d.Conn.Read(p)
}

func (d *deadlineConn) Write(p []byte) (int, error) {
	if d.writeTimeout > 0 {
		_ = d.Conn.SetWriteDeadline(time.Now().Add(d.writeTimeout))
	}
	return d.Conn.Write(p)
}
