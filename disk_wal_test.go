package tstorage

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_diskWAL_append_read(t *testing.T) {
	var (
		op   = operationInsert
		rows = []Row{
			{Metric: "metric-1", DataPoint: DataPoint{Value: 0.1, Timestamp: 1600000000}},
			{Metric: "metric-2", DataPoint: DataPoint{Value: 0.2, Timestamp: 1600000001}},
			{Metric: "metric-1", DataPoint: DataPoint{Value: 0.1, Timestamp: 1600000001}},
			{Metric: "metric-2", DataPoint: DataPoint{Value: 0.2, Timestamp: 1600000003}},
		}
	)
	// Append rows into wal
	tmpDir, err := os.MkdirTemp("", "tstorage-test")
	defer os.RemoveAll(tmpDir)
	require.NoError(t, err)
	path := filepath.Join(tmpDir, "wal")

	wal, err := newDiskWAL(path, 4096)
	require.NoError(t, err)
	defer wal.close()

	// Append into two segments
	err = wal.append(op, rows[:2])
	require.NoError(t, err)

	err = wal.punctuate()
	require.NoError(t, err)

	err = wal.append(op, rows[2:])
	require.NoError(t, err)

	err = wal.flush()
	require.NoError(t, err)

	// Recover rows.
	reader, err := newDiskWALReader(path)
	require.NoError(t, err)
	err = reader.readAll()
	require.NoError(t, err)
	got := reader.rowsToInsert
	assert.Equal(t, rows, got)
}

func Test_diskWAL_snappy_compressed(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "tstorage-test")
	defer os.RemoveAll(tmpDir)
	require.NoError(t, err)
	path := filepath.Join(tmpDir, "wal")

	wal, err := newDiskWAL(path, 4096)
	require.NoError(t, err)
	defer wal.close()

	rows := []Row{
		{Metric: "metric-1", DataPoint: DataPoint{Value: 0.1, Timestamp: 1600000000}},
	}
	err = wal.append(operationInsert, rows)
	require.NoError(t, err)
	err = wal.flush()
	require.NoError(t, err)

	// Read the segment file and check for snappy stream magic bytes.
	files, err := os.ReadDir(path)
	require.NoError(t, err)
	require.NotEmpty(t, files)

	data, err := os.ReadFile(filepath.Join(path, files[0].Name()))
	require.NoError(t, err)

	// Snappy stream format magic: 0xff 0x06 0x00 0x00 s N a P p Y
	snappyMagic := []byte{0xff, 0x06, 0x00, 0x00, 0x73, 0x4e, 0x61, 0x50, 0x70, 0x59}
	require.True(t, len(data) >= len(snappyMagic), "segment file too small")
	assert.Equal(t, snappyMagic, data[:len(snappyMagic)], "segment file should start with snappy stream magic bytes")
}

func Test_diskWAL_removeOldest(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "tstorage-test")
	require.NoError(t, err)
	for i := 10; i < 13; i++ {
		err := os.WriteFile(filepath.Join(tmpDir, strconv.Itoa(i)), nil, 0644)
		require.NoError(t, err)
	}
	w := &diskWAL{
		dir: tmpDir,
	}
	err = w.removeOldest()
	require.NoError(t, err)
	files, err := os.ReadDir(w.dir)
	require.NoError(t, err)
	want := []string{"11", "12"}
	got := []string{}
	for _, f := range files {
		got = append(got, f.Name())
	}
	assert.Equal(t, want, got)
}

func Test_diskWAL_reader_numeric_order(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "wal")

	first, err := newDiskWAL(path, 4096)
	require.NoError(t, err)

	var want []Row
	for i := 0; i < 12; i++ {
		row := Row{
			Metric:    "metric",
			DataPoint: DataPoint{Timestamp: int64(i), Value: float64(i)},
		}
		require.NoError(t, first.append(operationInsert, []Row{row}))
		want = append(want, row)
		if i < 11 {
			require.NoError(t, first.punctuate())
		}
	}
	require.NoError(t, first.close())

	segments, err := listWALSegments(path)
	require.NoError(t, err)
	require.Len(t, segments, 12)
	for i, segment := range segments {
		assert.Equal(t, strconv.Itoa(i), segment.name)
	}

	reader, err := newDiskWALReader(path)
	require.NoError(t, err)
	require.NoError(t, reader.readAll())
	assert.Equal(t, want, reader.rowsToInsert)
}

func Test_diskWAL_reader_corrupt_segment_keeps_other_segments(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "wal")

	first, err := newDiskWAL(path, 4096)
	require.NoError(t, err)
	goodRow := Row{Metric: "good", DataPoint: DataPoint{Timestamp: 1, Value: 1}}
	require.NoError(t, first.append(operationInsert, []Row{goodRow}))
	require.NoError(t, first.punctuate())
	require.NoError(t, first.append(operationInsert, []Row{
		{Metric: "corrupt", DataPoint: DataPoint{Timestamp: 2, Value: 2}},
	}))
	require.NoError(t, first.punctuate())
	lastRow := Row{Metric: "last", DataPoint: DataPoint{Timestamp: 3, Value: 3}}
	require.NoError(t, first.append(operationInsert, []Row{lastRow}))
	require.NoError(t, first.close())

	segments, err := listWALSegments(path)
	require.NoError(t, err)
	corruptPath := filepath.Join(path, segments[1].name)
	require.NoError(t, os.WriteFile(corruptPath, []byte("not a snappy stream"), 0644))

	reader, err := newDiskWALReader(path)
	require.NoError(t, err)
	require.NoError(t, reader.readAll())
	assert.Equal(t, []Row{goodRow, lastRow}, reader.rowsToInsert)
}

func Test_diskWAL_reader_incomplete_segment_keeps_decoded_prefix(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "wal")

	first, err := newDiskWAL(path, 4096)
	require.NoError(t, err)
	prefixRow := Row{Metric: "prefix", DataPoint: DataPoint{Timestamp: 1, Value: 1}}
	require.NoError(t, first.append(operationInsert, []Row{prefixRow}))
	require.NoError(t, first.punctuate())
	require.NoError(t, first.append(operationInsert, []Row{
		{Metric: "incomplete", DataPoint: DataPoint{Timestamp: 2, Value: 2}},
	}))
	require.NoError(t, first.punctuate())
	lastRow := Row{Metric: "last", DataPoint: DataPoint{Timestamp: 3, Value: 3}}
	require.NoError(t, first.append(operationInsert, []Row{lastRow}))
	require.NoError(t, first.close())

	segments, err := listWALSegments(path)
	require.NoError(t, err)
	incompletePath := filepath.Join(path, segments[1].name)
	info, err := os.Stat(incompletePath)
	require.NoError(t, err)
	require.Greater(t, info.Size(), int64(2))
	require.NoError(t, os.Truncate(incompletePath, info.Size()-2))

	reader, err := newDiskWALReader(path)
	require.NoError(t, err)
	require.NoError(t, reader.readAll())
	assert.Equal(t, []Row{prefixRow, lastRow}, reader.rowsToInsert)
}

func Test_diskWAL_reopen_continues_segment_numbering(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "wal")

	first, err := newDiskWAL(path, 4096)
	require.NoError(t, err)
	require.NoError(t, first.append(operationInsert, []Row{
		{Metric: "metric", DataPoint: DataPoint{Timestamp: 1}},
	}))
	require.NoError(t, first.close())

	second, err := newDiskWAL(path, 4096)
	require.NoError(t, err)
	defer second.close()

	require.NoError(t, second.append(operationInsert, []Row{
		{Metric: "metric", DataPoint: DataPoint{Timestamp: 2}},
	}))
	require.NoError(t, second.flush())

	segments, err := listWALSegments(path)
	require.NoError(t, err)
	require.Len(t, segments, 2)
	assert.Equal(t, "0", segments[0].name)
	assert.Equal(t, "1", segments[1].name)
}

func Test_diskWAL_createSegmentFile_does_not_overwrite(t *testing.T) {
	tmpDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(tmpDir, "0"), nil, 0644))
	w := &diskWAL{dir: tmpDir}

	_, err := w.createSegmentFile(tmpDir)
	assert.Error(t, err)
}

func Test_diskWAL_periodic_flush(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "wal")

	wal, err := newDiskWALWithFlushInterval(path, 4096, 20*time.Millisecond)
	require.NoError(t, err)
	require.NoError(t, wal.append(operationInsert, []Row{
		{Metric: "metric", DataPoint: DataPoint{Timestamp: 1}},
	}))
	time.Sleep(60 * time.Millisecond)
	require.NoError(t, wal.close())

	reader, err := newDiskWALReader(path)
	require.NoError(t, err)
	require.NoError(t, reader.readAll())
	require.Len(t, reader.rowsToInsert, 1)
	assert.Equal(t, int64(1), reader.rowsToInsert[0].Timestamp)
}
