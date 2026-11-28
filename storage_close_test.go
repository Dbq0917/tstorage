package tstorage

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type blockingWAL struct {
	nopWAL

	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (w *blockingWAL) append(_ walOperation, _ []Row) error {
	w.once.Do(func() {
		close(w.started)
	})
	<-w.release
	return nil
}

func TestStorage_CloseWaitsForInFlightWrites(t *testing.T) {
	w := &blockingWAL{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	s := &storage{
		partitionList:      newPartitionList(),
		wal:                w,
		workersLimitCh:     make(chan struct{}, defaultWorkersLimit),
		partitionDuration:  defaultPartitionDuration,
		timestampPrecision: Seconds,
		writeTimeout:       defaultWriteTimeout,
		logger:             &nopLogger{},
		doneCh:             make(chan struct{}),
	}
	require.NoError(t, s.newPartition(nil, false))

	insertDone := make(chan error, 1)
	go func() {
		insertDone <- s.InsertRows([]Row{
			{Metric: "metric1", DataPoint: DataPoint{Timestamp: 1}},
		})
	}()
	select {
	case <-w.started:
	case <-time.After(5 * time.Second):
		t.Fatal("insert did not reach WAL")
	}

	closeDone := make(chan error, 2)
	go func() { closeDone <- s.Close() }()
	go func() { closeDone <- s.Close() }()

	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before in-flight write finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	err := s.InsertRows([]Row{
		{Metric: "metric1", DataPoint: DataPoint{Timestamp: 2}},
	})
	require.ErrorIs(t, err, ErrStorageClosed)

	close(w.release)

	select {
	case err := <-insertDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight insert did not finish")
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-closeDone:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("Close did not finish")
		}
	}
	require.NoError(t, s.Close())
}

func TestStorage_SelectAfterClose(t *testing.T) {
	s, err := NewStorage(
		WithDataPath(t.TempDir()),
		WithPartitionDuration(time.Hour),
		WithTimestampPrecision(Seconds),
		WithWALBufferedSize(0),
	)
	require.NoError(t, err)

	require.NoError(t, s.InsertRows([]Row{
		{Metric: "metric1", DataPoint: DataPoint{Timestamp: 1, Value: 0.1}},
		{Metric: "metric1", DataPoint: DataPoint{Timestamp: 2, Value: 0.2}},
	}))
	require.NoError(t, s.Close())

	points, err := s.Select("metric1", nil, 0, 3)
	require.NoError(t, err)
	require.Equal(t, []*DataPoint{
		{Timestamp: 1, Value: 0.1},
		{Timestamp: 2, Value: 0.2},
	}, points)

	err = s.InsertRows([]Row{
		{Metric: "metric1", DataPoint: DataPoint{Timestamp: 3, Value: 0.3}},
	})
	require.ErrorIs(t, err, ErrStorageClosed)
}
