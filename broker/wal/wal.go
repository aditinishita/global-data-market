package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
	"time"

	"go.uber.org/zap"
)

// LogEntry represents a single record in the WAL
type LogEntry struct {
	Sequence    uint64
	Term        uint64
	SourceTime  int64 // nanoseconds
	ReceiveTime int64 // nanoseconds
	BrokerTime  int64 // nanoseconds
	Data        []byte
	Checksum    uint32
}

// WAL is a write-ahead log for a single partition
type WAL struct {
	file        *os.File
	offset      uint64
	committed   uint64
	mu          sync.RWMutex
	segmentSize int64
	baseOffset  uint64
	positions   map[uint64]int64
	logger      *zap.SugaredLogger
}

// recoverIndex scans valid records and returns the next offset and file index.
func recoverIndex(f *os.File, logger *zap.SugaredLogger) (uint64, map[uint64]int64) {
	var nextOffset uint64
	positions := make(map[uint64]int64)
	if _, err := f.Seek(0, 0); err != nil {
		logger.Warnw("Failed to seek for recovery", "error", err)
		return 0, positions
	}
	var position int64
	for {
		header := make([]byte, 48)
		if _, err := io.ReadFull(f, header); err != nil {
			break // EOF or error, stop scanning
		}
		seq := binary.BigEndian.Uint64(header[0:8])
		dataLen := binary.BigEndian.Uint32(header[40:44])
		positions[seq] = position

		// Seek past the data to the next header
		if _, err := f.Seek(int64(dataLen), 1); err != nil {
			break
		}
		nextOffset = seq + 1
		position += 48 + int64(dataLen)
	}
	return nextOffset, positions
}

// NewWAL creates or opens a WAL segment
func NewWAL(path string, baseOffset uint64, logger *zap.SugaredLogger) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	// Get current file size for offset calculation
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}

	// Calculate current offset based on file size
	var currentOffset uint64 = baseOffset
	positions := make(map[uint64]int64)
	if info.Size() > 0 {
		currentOffset, positions = recoverIndex(f, logger)

		logger.Infow("📂 Opened existing WAL",
			"path", path,
			"bytes", info.Size(),
			"recovered_offset", currentOffset)
	} else {
		logger.Infow("📄 Created new WAL", "path", path)
	}

	return &WAL{
		file:        f,
		baseOffset:  baseOffset,
		offset:      currentOffset,
		positions:   positions,
		segmentSize: 1024 * 1024 * 1024, // 1GB segments
		logger:      logger,
	}, nil
}

// Append writes an entry to the WAL
func (w *WAL) Append(data []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.logger.Infow("📀 WAL APPEND START",
		"data_len", len(data),
		"current_offset", w.offset,
		"time", time.Now().UnixNano())

	now := time.Now().UnixNano()
	seq := w.offset
	info, err := w.file.Stat()
	if err != nil {
		return 0, fmt.Errorf("stat failed: %w", err)
	}

	w.logger.Infow("📀 Building header", "seq", seq)

	// Calculate checksum using CRC32
	checksum := crc32.ChecksumIEEE(data)

	// Binary format: [seq(8)][term(8)][sourceTime(8)][receiveTime(8)][brokerTime(8)][dataLen(4)][checksum(4)][data]
	buf := make([]byte, 0, 48+len(data))
	buf = binary.BigEndian.AppendUint64(buf, seq)
	buf = binary.BigEndian.AppendUint64(buf, 0)                   // term (for Raft consensus)
	buf = binary.BigEndian.AppendUint64(buf, uint64(now-1000000)) // source time (simulated 1ms ago)
	buf = binary.BigEndian.AppendUint64(buf, uint64(now))         // receive time
	buf = binary.BigEndian.AppendUint64(buf, uint64(now))         // broker time
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(data)))
	buf = binary.BigEndian.AppendUint32(buf, checksum)
	buf = append(buf, data...)

	w.logger.Infow("📀 Writing to disk", "bytes", len(buf))
	n, err := w.file.Write(buf)
	if err != nil {
		w.logger.Errorw("🔴 Write failed", "error", err)
		return 0, fmt.Errorf("write failed: %w", err)
	}

	w.logger.Infow("📀 Write successful", "bytes_written", n)

	w.offset = seq + 1
	w.positions[seq] = info.Size()
	w.logger.Infow("📀 WAL APPEND COMPLETE",
		"next_offset", w.offset,
		"time", time.Now().UnixNano())

	return seq, nil
}

// ReadRange reads entries in the half-open range [startOffset, endOffset).
func (w *WAL) ReadRange(startOffset, endOffset uint64) ([][]byte, error) {
	w.logger.Infow("📖 WAL ReadRange",
		"start", startOffset,
		"end", endOffset,
		"current_offset", w.offset)

	w.mu.RLock()
	defer w.mu.RUnlock()

	var results [][]byte
	for offset := startOffset; offset < endOffset; offset++ {
		position, ok := w.positions[offset]
		if !ok {
			continue
		}
		entry, err := w.readAt(position)
		if err != nil {
			return nil, err
		}
		results = append(results, entry.Data)
	}

	w.logger.Infow("📖 ReadRange complete",
		"start", startOffset,
		"end", endOffset,
		"events_found", len(results))

	return results, nil
}

// Read reads an entry at a specific offset (needs index in production)
func (w *WAL) Read(offset uint64) (*LogEntry, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	w.logger.Debugw("Read at offset - scanning (inefficient)", "offset", offset)

	position, ok := w.positions[offset]
	if !ok {
		return nil, fmt.Errorf("offset %d not found", offset)
	}
	return w.readAt(position)
}

// ReadAt reads an entry at a specific file position (used by index)
func (w *WAL) ReadAt(pos int64) (*LogEntry, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.readAt(pos)
}

func (w *WAL) readAt(pos int64) (*LogEntry, error) {
	// Read header (48 bytes)
	header := make([]byte, 48)
	if _, err := w.file.ReadAt(header, pos); err != nil {
		w.logger.Errorw("❌ ReadAt failed", "pos", pos, "error", err)
		return nil, err
	}

	entry := &LogEntry{
		Sequence:    binary.BigEndian.Uint64(header[0:8]),
		Term:        binary.BigEndian.Uint64(header[8:16]),
		SourceTime:  int64(binary.BigEndian.Uint64(header[16:24])),
		ReceiveTime: int64(binary.BigEndian.Uint64(header[24:32])),
		BrokerTime:  int64(binary.BigEndian.Uint64(header[32:40])),
	}

	dataLen := binary.BigEndian.Uint32(header[40:44])
	entry.Checksum = binary.BigEndian.Uint32(header[44:48])

	// Read data
	dataBuf := make([]byte, dataLen)
	if _, err := w.file.ReadAt(dataBuf, pos+48); err != nil {
		w.logger.Errorw("❌ ReadAt data failed", "pos", pos+48, "error", err)
		return nil, err
	}
	entry.Data = dataBuf

	// Verify checksum
	if crc32.ChecksumIEEE(dataBuf) != entry.Checksum {
		w.logger.Warnw("⚠️ Checksum mismatch", "pos", pos, "seq", entry.Sequence)
		// Return data anyway - corruption detected but we'll try
	}

	w.logger.Debugw("✅ ReadAt success", "pos", pos, "seq", entry.Sequence)
	return entry, nil
}

// Commit marks an offset as committed (available to consumers)
func (w *WAL) Commit(offset uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if offset > w.offset {
		return nil
	}
	w.committed = offset
	w.logger.Infow("✅ Committed offset", "offset", offset)

	// In production, write commit marker to separate commit log
	return nil
}

// GetCommittedOffset returns the last committed offset
func (w *WAL) GetCommittedOffset() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.committed
}

// GetLastOffset returns the next offset (the exclusive end of the log).
func (w *WAL) GetLastOffset() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.offset
}

// Sync ensures all writes are on disk
func (w *WAL) Sync() error {
	w.mu.RLock()
	defer w.mu.RUnlock()
	w.logger.Debugw("Syncing WAL to disk")
	return w.file.Sync()
}

// Close closes the WAL
func (w *WAL) Close() error {
	w.logger.Infow("Closing WAL")
	w.Sync()
	return w.file.Close()
}

// Truncate removes all data after the given offset
func (w *WAL) Truncate(offset uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if offset < w.baseOffset || offset > w.offset {
		return fmt.Errorf("offset %d out of range [%d, %d]", offset, w.baseOffset, w.offset)
	}

	w.logger.Infow("Truncating WAL", "to_offset", offset)
	// In production, truncate the file and rebuild index
	w.offset = offset
	return nil
}
