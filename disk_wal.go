package tstorage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang/snappy"
)

// diskWAL contains multiple segment files. One segment is responsible for one partition.
// Segment names are monotonically increasing numeric indexes. New segments are
// created lazily and never reuse a name that an existing segment already uses.
// Macro layout is like:
/*
  .wal/
  ├── 0
  └── 1
*/
type diskWAL struct {
	dir           string
	bufferedSize  int
	flushInterval time.Duration
	// Buffered-writer to the active segment
	w *bufio.Writer
	// Snappy streaming writer
	sw *snappy.Writer
	// File descriptor to the active segment
	fd *os.File

	index     uint64
	mu        sync.Mutex
	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func newDiskWAL(dir string, bufferedSize int) (wal, error) {
	return newDiskWALWithFlushInterval(dir, bufferedSize, defaultWALFlushInterval)
}

func newDiskWALWithFlushInterval(dir string, bufferedSize int, flushInterval time.Duration) (wal, error) {
	if flushInterval <= 0 {
		flushInterval = defaultWALFlushInterval
	}
	if err := os.MkdirAll(dir, fs.ModePerm); err != nil {
		return nil, fmt.Errorf("failed to make WAL dir: %w", err)
	}
	segments, err := listWALSegments(dir)
	if err != nil {
		return nil, err
	}
	w := &diskWAL{
		dir:           dir,
		bufferedSize:  bufferedSize,
		flushInterval: flushInterval,
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	if len(segments) > 0 {
		atomic.StoreUint64(&w.index, segments[len(segments)-1].index+1)
	}
	go w.flushLoop()

	return w, nil
}

// initWriter sets up the writer chain: bufio.Writer → snappy.Writer → os.File.
func (w *diskWAL) initWriter(f *os.File) {
	w.fd = f
	w.sw = snappy.NewBufferedWriter(f)
	w.w = bufio.NewWriterSize(w.sw, w.bufferedSize)
}

// closeWriter flushes and closes the entire writer chain.
func (w *diskWAL) closeWriter() error {
	if w.w == nil {
		return nil
	}
	if err := w.w.Flush(); err != nil {
		return fmt.Errorf("failed to flush buffered-data into the underlying WAL file: %w", err)
	}
	if err := w.sw.Close(); err != nil {
		return fmt.Errorf("failed to close snappy writer: %w", err)
	}
	if err := w.fd.Sync(); err != nil {
		return fmt.Errorf("failed to sync WAL segment: %w", err)
	}
	if err := w.fd.Close(); err != nil {
		return fmt.Errorf("failed to close WAL segment: %w", err)
	}
	w.w = nil
	w.sw = nil
	w.fd = nil
	return nil
}

// append appends the given entry to the end of a file via the file descriptor it has.
func (w *diskWAL) append(op walOperation, rows []Row) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.w == nil {
		f, err := w.createSegmentFile(w.dir)
		if err != nil {
			return err
		}
		w.initWriter(f)
	}

	switch op {
	case operationInsert:
		for _, row := range rows {
			// Write the operation type
			if err := w.w.WriteByte(byte(op)); err != nil {
				return fmt.Errorf("failed to write operation: %w", err)
			}
			name := marshalMetricName(row.Metric, row.Labels)
			// Write the length of the metric name
			lBuf := make([]byte, binary.MaxVarintLen64)
			n := binary.PutUvarint(lBuf, uint64(len(name)))
			if _, err := w.w.Write(lBuf[:n]); err != nil {
				return fmt.Errorf("failed to write the length of the metric name: %w", err)
			}
			// Write the metric name
			if _, err := w.w.WriteString(name); err != nil {
				return fmt.Errorf("failed to write the metric name: %w", err)
			}
			// Write the timestamp
			tsBuf := make([]byte, binary.MaxVarintLen64)
			n = binary.PutVarint(tsBuf, row.DataPoint.Timestamp)
			if _, err := w.w.Write(tsBuf[:n]); err != nil {
				return fmt.Errorf("failed to write the timestamp: %w", err)
			}
			// Write the value
			vBuf := make([]byte, binary.MaxVarintLen64)
			n = binary.PutUvarint(vBuf, math.Float64bits(row.DataPoint.Value))
			if _, err := w.w.Write(vBuf[:n]); err != nil {
				return fmt.Errorf("failed to write the value: %w", err)
			}
		}
	default:
		return fmt.Errorf("unknown operation %v given", op)
	}
	if w.bufferedSize == 0 {
		return w.flushLocked()
	}

	return nil
}

// flush flushes all buffered entries to the underlying file.
func (w *diskWAL) flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushLocked()
}

func (w *diskWAL) flushLocked() error {
	if w.w == nil {
		return nil
	}
	if err := w.w.Flush(); err != nil {
		return fmt.Errorf("failed to flush buffered-data into the underlying WAL file: %w", err)
	}
	if err := w.sw.Flush(); err != nil {
		return fmt.Errorf("failed to flush snappy writer: %w", err)
	}
	if err := w.fd.Sync(); err != nil {
		return fmt.Errorf("failed to sync WAL segment: %w", err)
	}
	return nil
}

func (w *diskWAL) flushLoop() {
	ticker := time.NewTicker(w.flushInterval)
	defer ticker.Stop()
	defer close(w.doneCh)

	for {
		select {
		case <-w.stopCh:
			return
		case <-ticker.C:
			_ = w.flush()
		}
	}
}

func (w *diskWAL) close() error {
	w.closeOnce.Do(func() {
		close(w.stopCh)
		<-w.doneCh

		w.mu.Lock()
		defer w.mu.Unlock()
		w.closeErr = w.closeWriter()
	})
	return w.closeErr
}

// punctuate closes the active segment. The next append creates a new segment.
func (w *diskWAL) punctuate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.w != nil {
		if err := w.closeWriter(); err != nil {
			return err
		}
	}
	return nil
}

// truncateOldest removes only the oldest segment.
func (w *diskWAL) removeOldest() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	files, err := listWALSegments(w.dir)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("no segment found")
	}
	if err := os.Remove(filepath.Join(w.dir, files[0].name)); err != nil {
		return fmt.Errorf("failed to remove oldest WAL segment: %w", err)
	}
	return syncDir(w.dir)
}

// removeAll removes all segment files.
func (w *diskWAL) removeAll() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.w != nil {
		if err := w.closeWriter(); err != nil {
			return err
		}
	}
	if err := os.RemoveAll(w.dir); err != nil {
		return fmt.Errorf("failed to remove files under %q: %w", w.dir, err)
	}
	if err := os.MkdirAll(w.dir, fs.ModePerm); err != nil {
		return fmt.Errorf("failed to make WAL dir: %w", err)
	}
	atomic.StoreUint64(&w.index, 0)
	return syncDir(filepath.Dir(w.dir))
}

// refresh removes all segment files and make a new segment.
func (w *diskWAL) refresh() error {
	if err := w.removeAll(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	f, err := w.createSegmentFile(w.dir)
	if err != nil {
		return err
	}
	w.initWriter(f)
	return nil
}

// createSegmentFile creates a new file with the name of the numbering index.
func (w *diskWAL) createSegmentFile(dir string) (*os.File, error) {
	index := atomic.LoadUint64(&w.index)
	name := strconv.FormatUint(index, 10)
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_APPEND|os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to create segment file: %w", err)
	}
	atomic.StoreUint64(&w.index, index+1)
	return f, nil
}

type walSegmentFile struct {
	name  string
	index uint64
}

func listWALSegments(dir string) ([]walSegmentFile, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("failed to read the WAL dir: %w", err)
	}
	segments := make([]walSegmentFile, 0, len(files))
	for _, file := range files {
		if file.IsDir() {
			return nil, fmt.Errorf("unexpected directory found under the WAL directory: %s", file.Name())
		}
		index, err := strconv.ParseUint(file.Name(), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("unexpected WAL segment name %q: %w", file.Name(), err)
		}
		segments = append(segments, walSegmentFile{name: file.Name(), index: index})
	}
	sort.Slice(segments, func(i, j int) bool {
		return segments[i].index < segments[j].index
	})
	return segments, nil
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("failed to open directory %q: %w", dir, err)
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return fmt.Errorf("failed to sync directory %q: %w", dir, err)
	}
	return nil
}

type walRecord struct {
	op  walOperation
	row Row
}

type diskWALReader struct {
	dir          string
	files        []walSegmentFile
	rowsToInsert []Row
}

func newDiskWALReader(dir string) (*diskWALReader, error) {
	files, err := listWALSegments(dir)
	if err != nil {
		return nil, err
	}

	return &diskWALReader{
		dir:          dir,
		files:        files,
		rowsToInsert: make([]Row, 0),
	}, nil
}

// readAll reads all segment files and caches the result for each operation.
func (f *diskWALReader) readAll() error {
	for _, file := range f.files {
		fd, err := os.Open(filepath.Join(f.dir, file.name))
		if err != nil {
			return fmt.Errorf("failed to open WAL segment file: %w", err)
		}
		segment := &segment{
			file: fd,
			r:    bufio.NewReader(snappy.NewReader(fd)),
		}
		for segment.next() {
			rec := segment.record()
			switch rec.op {
			case operationInsert:
				f.rowsToInsert = append(f.rowsToInsert, rec.row)
			}
		}
		if err := segment.close(); err != nil {
			return err
		}
		if err := segment.error(); err != nil {
			// A crash can leave only the tail of one segment incomplete. Keep all
			// records already decoded from that segment and continue with later ones.
			continue
		}
	}
	return nil
}

// segment represents a segment file.
type segment struct {
	file *os.File
	r    *bufio.Reader
	// FIXME: Use interface to support other operation type
	current walRecord
	err     error
}

func (f *segment) next() bool {
	op, err := f.r.ReadByte()
	if errors.Is(err, io.EOF) {
		return false
	}
	if err != nil {
		f.err = err
		return false
	}
	switch walOperation(op) {
	case operationInsert:
		// Read the length of metric name.
		metricLen, err := binary.ReadUvarint(f.r)
		if err != nil {
			f.err = fmt.Errorf("failed to read the length of metric name: %w", err)
			return false
		}
		// Read the metric name.
		metric := make([]byte, int(metricLen))
		if _, err := io.ReadFull(f.r, metric); err != nil {
			f.err = fmt.Errorf("failed to read the metric name: %w", err)
			return false
		}
		// Read timestamp.
		ts, err := binary.ReadVarint(f.r)
		if err != nil {
			f.err = fmt.Errorf("failed to read timestamp: %w", err)
			return false
		}
		// Read value.
		val, err := binary.ReadUvarint(f.r)
		if err != nil {
			f.err = fmt.Errorf("failed to read value: %w", err)
			return false
		}
		f.current = walRecord{
			op: walOperation(op),
			row: Row{
				Metric: string(metric),
				DataPoint: DataPoint{
					Timestamp: ts,
					Value:     math.Float64frombits(val),
				},
			},
		}
	default:
		f.err = fmt.Errorf("unknown operation %v found", op)
		return false
	}

	return true
}

// error gives back an error if it has been facing an error while reading.
func (f *segment) error() error {
	return f.err
}

func (f *segment) record() *walRecord {
	return &f.current
}

func (f *segment) close() error {
	return f.file.Close()
}
