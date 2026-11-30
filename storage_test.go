package tstorage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_storage_Select(t *testing.T) {
	tests := []struct {
		name    string
		storage storage
		metric  string
		labels  []Label
		start   int64
		end     int64
		want    []*DataPoint
		wantErr bool
	}{
		{
			name:   "select from single partition",
			metric: "metric1",
			start:  1,
			end:    4,
			storage: func() storage {
				part1 := newMemoryPartition(nil, 1*time.Hour, Seconds)
				_, err := part1.insertRows([]Row{
					{DataPoint: DataPoint{Timestamp: 1}, Metric: "metric1"},
					{DataPoint: DataPoint{Timestamp: 2}, Metric: "metric1"},
					{DataPoint: DataPoint{Timestamp: 3}, Metric: "metric1"},
				})
				if err != nil {
					panic(err)
				}
				list := newPartitionList()
				list.insert(part1)
				return storage{
					partitionList:  list,
					workersLimitCh: make(chan struct{}, defaultWorkersLimit),
				}
			}(),
			want: []*DataPoint{
				{Timestamp: 1},
				{Timestamp: 2},
				{Timestamp: 3},
			},
		},
		{
			name:   "select from three partitions",
			metric: "metric1",
			start:  1,
			end:    10,
			storage: func() storage {
				part1 := newMemoryPartition(nil, 1*time.Hour, Seconds)
				_, err := part1.insertRows([]Row{
					{DataPoint: DataPoint{Timestamp: 1}, Metric: "metric1"},
					{DataPoint: DataPoint{Timestamp: 2}, Metric: "metric1"},
					{DataPoint: DataPoint{Timestamp: 3}, Metric: "metric1"},
				})
				if err != nil {
					panic(err)
				}
				part2 := newMemoryPartition(nil, 1*time.Hour, Seconds)
				_, err = part2.insertRows([]Row{
					{DataPoint: DataPoint{Timestamp: 4}, Metric: "metric1"},
					{DataPoint: DataPoint{Timestamp: 5}, Metric: "metric1"},
					{DataPoint: DataPoint{Timestamp: 6}, Metric: "metric1"},
				})
				if err != nil {
					panic(err)
				}
				part3 := newMemoryPartition(nil, 1*time.Hour, Seconds)
				_, err = part3.insertRows([]Row{
					{DataPoint: DataPoint{Timestamp: 7}, Metric: "metric1"},
					{DataPoint: DataPoint{Timestamp: 8}, Metric: "metric1"},
					{DataPoint: DataPoint{Timestamp: 9}, Metric: "metric1"},
				})
				if err != nil {
					panic(err)
				}
				list := newPartitionList()
				list.insert(part1)
				list.insert(part2)
				list.insert(part3)

				return storage{
					partitionList:  list,
					workersLimitCh: make(chan struct{}, defaultWorkersLimit),
				}
			}(),
			want: []*DataPoint{
				{Timestamp: 1},
				{Timestamp: 2},
				{Timestamp: 3},
				{Timestamp: 4},
				{Timestamp: 5},
				{Timestamp: 6},
				{Timestamp: 7},
				{Timestamp: 8},
				{Timestamp: 9},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.storage.Select(tt.metric, tt.labels, tt.start, tt.end)
			assert.Equal(t, tt.wantErr, err != nil)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestStorageWALRecoveryPreservesSegmentsAndContinuesNumbering(t *testing.T) {
	dataPath := t.TempDir()
	first, err := NewStorage(
		WithDataPath(dataPath),
		WithPartitionDuration(time.Hour),
		WithTimestampPrecision(Seconds),
	)
	require.NoError(t, err)
	require.NoError(t, first.InsertRows([]Row{
		{Metric: "metric", DataPoint: DataPoint{Timestamp: 1, Value: 1}},
	}))
	require.NoError(t, first.(*storage).wal.close())

	reopened, err := NewStorage(
		WithDataPath(dataPath),
		WithPartitionDuration(time.Hour),
		WithTimestampPrecision(Seconds),
	)
	require.NoError(t, err)

	segments, err := listWALSegments(filepath.Join(dataPath, walDirName))
	require.NoError(t, err)
	require.NotEmpty(t, segments)

	require.NoError(t, reopened.InsertRows([]Row{
		{Metric: "metric", DataPoint: DataPoint{Timestamp: 2, Value: 2}},
	}))

	segments, err = listWALSegments(filepath.Join(dataPath, walDirName))
	require.NoError(t, err)
	require.Len(t, segments, 2)
	assert.Equal(t, "0", segments[0].name)
	assert.Equal(t, "1", segments[1].name)
	require.NoError(t, reopened.Close())
}

func TestStorageFlushDoesNotOverwriteFinalizedPartition(t *testing.T) {
	dataPath := t.TempDir()
	partitionDir := filepath.Join(dataPath, "p-1-1")
	require.NoError(t, os.MkdirAll(partitionDir, os.ModePerm))
	original := []byte("finalized")
	require.NoError(t, os.WriteFile(filepath.Join(partitionDir, dataFileName), original, 0644))
	require.NoError(t, os.WriteFile(filepath.Join(partitionDir, metaFileName), []byte("{}"), 0644))

	s := &storage{
		dataPath: dataPath,
		logger:   &nopLogger{},
	}
	part := newMemoryPartition(nil, time.Hour, Seconds).(*memoryPartition)
	_, err := part.insertRows([]Row{
		{Metric: "metric", DataPoint: DataPoint{Timestamp: 1, Value: 1}},
	})
	require.NoError(t, err)

	err = s.flush(partitionDir, part)
	require.Error(t, err)

	got, err := os.ReadFile(filepath.Join(partitionDir, dataFileName))
	require.NoError(t, err)
	assert.Equal(t, original, got)
}
