package kv

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestStoreSliceAliasingProtection(t *testing.T) {
	s := NewStore()
	buf := []byte("hello")

	if err := s.Set("k", buf, 0); err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	// Mutate caller's slice AFTER Set.
	buf[0] = 'X'

	got, err := s.Get("k")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("store was corrupted by caller mutation: got %q, want %q", got, "hello")
	}

	// Mutate returned slice AFTER Get.
	got[0] = 'Y'

	gotAgain, err := s.Get("k")
	if err != nil {
		t.Fatalf("second Get failed: %v", err)
	}
	if string(gotAgain) != "hello" {
		t.Fatalf("store was corrupted by getter mutation: got %q, want %q", gotAgain, "hello")
	}
}

func TestStoreErrors(t *testing.T) {
	s := NewStore()

	_, err := s.Get("missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	err = s.Set("", []byte("v"), 0)
	var argErr *InvalidArgError
	if !errors.As(err, &argErr) {
		t.Fatalf("expected *InvalidArgError, got %T (%v)", err, err)
	}
	if argErr.Command != "SET" {
		t.Fatalf("unexpected command: %q", argErr.Command)
	}
}

func TestHandleStreamWithoutTCP(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "basic round trip",
			input: "PING\nSET a 1\nGET a\nKEYS\nDEL a\nGET a\nQUIT\n",
			want:  "PONG\nOK\n1\na\n1\n(nil)\nBYE\n",
		},
		{
			name:  "bad args",
			input: "GET\nSET x y -5\nFOO\n",
			want:  "ERR usage: GET key\nERR ttl_seconds must be a non-negative integer\nERR unknown command: FOO\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := NewStore()
			var out bytes.Buffer
			err := HandleStream(context.Background(), strings.NewReader(tc.input), &out, store)
			if err != nil {
				t.Fatalf("HandleStream error: %v", err)
			}
			if out.String() != tc.want {
				t.Fatalf("got:\n%q\nwant:\n%q", out.String(), tc.want)
			}
		})
	}
}

func TestServerConcurrentAndGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := NewStore()
	srv := NewServer(store, nil)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ctx, ln)
	}()

	const workers = 16
	const ops = 20
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Errorf("worker %d dial: %v", id, err)
				return
			}
			defer conn.Close()
			rd := bufio.NewReader(conn)

			for i := range ops {
				key := fmt.Sprintf("k-%d-%d", id, i)
				fmt.Fprintf(conn, "SET %s v%d\n", key, i)
				resp, _ := rd.ReadString('\n')
				if strings.TrimSpace(resp) != "OK" {
					t.Errorf("SET resp = %q", resp)
				}
				fmt.Fprintf(conn, "GET %s\n", key)
				resp, _ = rd.ReadString('\n')
				if strings.TrimSpace(resp) != fmt.Sprintf("v%d", i) {
					t.Errorf("GET resp = %q", resp)
				}
			}
		}(w)
	}
	wg.Wait()

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve returned error on shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not shut down cleanly in time")
	}
}

func BenchmarkStoreGet(b *testing.B) {
	s := NewStore()
	_ = s.Set("bench", []byte("value-payload"), 0)
	b.ResetTimer()
	for range b.N {
		_, _ = s.Get("bench")
	}
}
