package kv

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// FsyncMode controls the durability vs. throughput trade-off for WAL appends.
type FsyncMode int

const (
	// FsyncAlways fsyncs every mutation (safest, slowest).
	FsyncAlways FsyncMode = iota
	// FsyncEverySec fsyncs once per second in the background (Redis default).
	FsyncEverySec
	// FsyncNone delegates flushing to the OS page cache (fastest, least durable).
	FsyncNone
)

// ParseFsyncMode converts a CLI flag string into a FsyncMode.
func ParseFsyncMode(s string) (FsyncMode, error) {
	switch s {
	case "always":
		return FsyncAlways, nil
	case "everysec":
		return FsyncEverySec, nil
	case "none":
		return FsyncNone, nil
	default:
		return 0, fmt.Errorf("invalid fsync mode %q (want always, everysec, or none)", s)
	}
}

const (
	opSet    byte = 1
	opDelete byte = 2

	// headerSize = crc32(4) + op(1) + expiresAtUnixNano(8) + keyLen(4) + valLen(4).
	walHeaderSize = 4 + 1 + 8 + 4 + 4
)

type walRecord struct {
	op        byte
	key       string
	value     []byte
	expiresAt time.Time
}

// ReplayResult reports what happened during WAL crash recovery.
type ReplayResult struct {
	Applied       int
	TruncatedBytes int64
}

// WAL is an append-only, CRC32-checksummed write-ahead log.
//
// Record wire format:
//   [4B CRC32-IEEE][1B op][8B expiresAtUnixNano][4B keyLen][4B valLen][key][val]
type WAL struct {
	mu    sync.Mutex
	path  string
	file  *os.File
	mode  FsyncMode
	dirty bool

	cancel context.CancelFunc
	bgWG   sync.WaitGroup
}

// OpenWAL opens (or creates) the WAL file at path.
func OpenWAL(path string, mode FsyncMode) (*WAL, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}

	w := &WAL{
		path: path,
		file: f,
		mode: mode,
	}

	if mode == FsyncEverySec {
		ctx, cancel := context.WithCancel(context.Background())
		w.cancel = cancel
		w.bgWG.Add(1)
		go func() {
			defer w.bgWG.Done()
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					w.mu.Lock()
					if w.dirty && w.file != nil {
						_ = w.file.Sync()
						w.dirty = false
					}
					w.mu.Unlock()
				}
			}
		}()
	}

	return w, nil
}

// Path returns the filesystem path backing this WAL.
func (w *WAL) Path() string {
	return w.path
}

// AppendSet appends a SET mutation record to the WAL.
func (w *WAL) AppendSet(key string, value []byte, expiresAt time.Time) error {
	return w.appendRecord(walRecord{
		op:        opSet,
		key:       key,
		value:     value,
		expiresAt: expiresAt,
	})
}

// AppendDelete appends a DELETE mutation record to the WAL.
func (w *WAL) AppendDelete(key string) error {
	return w.appendRecord(walRecord{
		op:  opDelete,
		key: key,
	})
}

func (w *WAL) appendRecord(rec walRecord) error {
	buf := encodeRecord(rec)

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return errors.New("wal is closed")
	}
	if _, err := w.file.Write(buf); err != nil {
		return err
	}
	switch w.mode {
	case FsyncAlways:
		if err := w.file.Sync(); err != nil {
			return err
		}
	case FsyncEverySec:
		w.dirty = true
	}
	return nil
}

// Replay reads valid records from offset 0 and invokes apply for each.
// If a torn or corrupted trailing record is found, the file is truncated back
// to the last clean record boundary so future appends stay valid.
func (w *WAL) Replay(apply func(walRecord) error) (ReplayResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	var res ReplayResult
	if w.file == nil {
		return res, errors.New("wal is closed")
	}
	info, err := w.file.Stat()
	if err != nil {
		return res, err
	}
	if info.Size() == 0 {
		return res, nil
	}

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return res, err
	}
	br := bufio.NewReader(w.file)
	var offset int64
	var header [walHeaderSize]byte

	for {
		_, err := io.ReadFull(br, header[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			res.TruncatedBytes = info.Size() - offset
			break
		}
		if err != nil {
			return res, err
		}

		expectedCRC := binary.BigEndian.Uint32(header[0:4])
		op := header[4]
		expNano := int64(binary.BigEndian.Uint64(header[5:13]))
		keyLen := binary.BigEndian.Uint32(header[13:17])
		valLen := binary.BigEndian.Uint32(header[17:21])

		// Guard against corrupt length fields causing huge allocations.
		recordLen := int64(walHeaderSize) + int64(keyLen) + int64(valLen)
		if offset+recordLen > info.Size() {
			res.TruncatedBytes = info.Size() - offset
			break
		}

		payload := make([]byte, int(keyLen)+int(valLen))
		if _, err := io.ReadFull(br, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				res.TruncatedBytes = info.Size() - offset
				break
			}
			return res, err
		}

		h := crc32.NewIEEE()
		_, _ = h.Write(header[4:])
		_, _ = h.Write(payload)
		if h.Sum32() != expectedCRC {
			res.TruncatedBytes = info.Size() - offset
			break
		}

		var exp time.Time
		if expNano != 0 {
			exp = time.Unix(0, expNano)
		}
		rec := walRecord{
			op:        op,
			key:       string(payload[:keyLen]),
			value:     payload[keyLen:],
			expiresAt: exp,
		}
		if err := apply(rec); err != nil {
			return res, err
		}
		res.Applied++
		offset += recordLen
	}

	if res.TruncatedBytes > 0 {
		if err := w.file.Truncate(offset); err != nil {
			return res, err
		}
		if err := w.file.Sync(); err != nil {
			return res, err
		}
	}
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return res, err
	}
	return res, nil
}

// Rewrite atomically compacts the WAL by writing snapshot to a temp file,
// fsyncing it, renaming it over the active WAL path, and reopening the handle.
func (w *WAL) Rewrite(snapshot []walRecord) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return errors.New("wal is closed")
	}

	tmpPath := w.path + ".tmp"
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	bw := bufio.NewWriter(tmp)
	for _, rec := range snapshot {
		if _, err := bw.Write(encodeRecord(rec)); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	if err := os.Rename(tmpPath, w.path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	// Reopen the renamed file and close the old descriptor.
	old := w.file
	newFile, err := os.OpenFile(w.path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	w.file = newFile
	w.dirty = false
	_ = old.Close()
	return nil
}

// Close stops background syncing, flushes, and closes the underlying file.
func (w *WAL) Close() error {
	if w.cancel != nil {
		w.cancel()
		w.bgWG.Wait()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	var err error
	if w.dirty || w.mode != FsyncNone {
		err = w.file.Sync()
	}
	if cerr := w.file.Close(); err == nil {
		err = cerr
	}
	w.file = nil
	w.dirty = false
	return err
}

func encodeRecord(rec walRecord) []byte {
	total := walHeaderSize + len(rec.key) + len(rec.value)
	buf := make([]byte, total)

	buf[4] = rec.op
	var expNano int64
	if !rec.expiresAt.IsZero() {
		expNano = rec.expiresAt.UnixNano()
	}
	binary.BigEndian.PutUint64(buf[5:13], uint64(expNano))
	binary.BigEndian.PutUint32(buf[13:17], uint32(len(rec.key)))
	binary.BigEndian.PutUint32(buf[17:21], uint32(len(rec.value)))
	n := copy(buf[walHeaderSize:], rec.key)
	copy(buf[walHeaderSize+n:], rec.value)

	sum := crc32.ChecksumIEEE(buf[4:])
	binary.BigEndian.PutUint32(buf[0:4], sum)
	return buf
}
