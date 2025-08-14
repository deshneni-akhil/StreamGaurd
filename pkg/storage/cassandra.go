package storage

import (
	"context"
	"encoding/json"
	"time"

	"github.com/gocql/gocql"
	"github.com/yourdomain/event-processing-platform/pkg/metrics"
	"github.com/yourdomain/event-processing-platform/pkg/models"
	"go.uber.org/zap"
)

// CassandraStorage implements event storage using Cassandra
type CassandraStorage struct {
	session *gocql.Session
	logger  *zap.Logger
}

// NewCassandraStorage creates a new Cassandra storage
func NewCassandraStorage(hosts []string, keyspace string, logger *zap.Logger) (*CassandraStorage, error) {
	cluster := gocql.NewCluster(hosts...)
	cluster.Keyspace = keyspace
	cluster.Consistency = gocql.Quorum
	cluster.NumConns = 10
	cluster.Timeout = 5 * time.Second
	cluster.ConnectTimeout = 10 * time.Second

	// Enable retry policy
	cluster.RetryPolicy = &gocql.ExponentialBackoffRetryPolicy{
		Min:        time.Second,
		Max:        10 * time.Second,
		NumRetries: 5,
	}

	session, err := cluster.CreateSession()
	if err != nil {
		return nil, err
	}

	return &CassandraStorage{
		session: session,
		logger:  logger,
	}, nil
}

// StoreEvent stores an event in Cassandra
func (s *CassandraStorage) StoreEvent(ctx context.Context, event *models.Event) error {
	start := time.Now()

	// Convert data map to JSON for storage
	dataJSON, err := json.Marshal(event.Data)
	if err != nil {
		return err
	}

	// Store the event using time-based partitioning
	query := `INSERT INTO events (
		id, source, event_type, timestamp, year_month, data
	) VALUES (?, ?, ?, ?, ?, ?)`

	// Format year_month as YYYYMM for partitioning
	yearMonth := event.Timestamp.Format("200601")

	// Execute the query
	err = s.session.Query(query,
		event.ID,
		event.Source,
		event.Type,
		event.Timestamp,
		yearMonth,
		dataJSON,
	).WithContext(ctx).Exec()

	elapsed := time.Since(start)
	metrics.RecordWriteLatency("cassandra", "store_event", elapsed)

	if err != nil {
		metrics.RecordWriteError("cassandra", "store_event")
		s.logger.Error("Failed to store event in Cassandra",
			zap.String("event_id", event.ID),
			zap.Error(err))
		return err
	}

	s.logger.Debug("Stored event in Cassandra",
		zap.String("event_id", event.ID),
		zap.Duration("latency", elapsed))

	return nil
}

// StoreBatch stores a batch of events in Cassandra
func (s *CassandraStorage) StoreBatch(ctx context.Context, events []*models.Event) error {
	start := time.Now()

	// Create a batch statement
	batch := s.session.NewBatch(gocql.LoggedBatch)

	// Add each event to the batch
	for _, event := range events {
		// Convert data map to JSON for storage
		dataJSON, err := json.Marshal(event.Data)
		if err != nil {
			return err
		}

		// Format year_month as YYYYMM for partitioning
		yearMonth := event.Timestamp.Format("200601")

		// Add to batch
		batch.Query(`INSERT INTO events (
			id, source, event_type, timestamp, year_month, data
		) VALUES (?, ?, ?, ?, ?, ?)`,
			event.ID,
			event.Source,
			event.Type,
			event.Timestamp,
			yearMonth,
			dataJSON,
		)
	}

	// Execute the batch
	err := s.session.ExecuteBatch(batch)

	elapsed := time.Since(start)
	metrics.RecordWriteLatency("cassandra", "store_batch", elapsed)
	metrics.RecordBatchSize("cassandra", len(events))

	if err != nil {
		metrics.RecordWriteError("cassandra", "store_batch")
		s.logger.Error("Failed to store event batch in Cassandra",
			zap.Int("batch_size", len(events)),
			zap.Error(err))
		return err
	}

	s.logger.Debug("Stored event batch in Cassandra",
		zap.Int("batch_size", len(events)),
		zap.Duration("latency", elapsed))

	return nil
}

// GetEvent retrieves an event by ID
func (s *CassandraStorage) GetEvent(ctx context.Context, id string) (*models.Event, error) {
	start := time.Now()

	var (
		eventID     string
		source      string
		eventType   string
		timestamp   time.Time
		dataJSON    string
	)

	query := `SELECT id, source, event_type, timestamp, data FROM events WHERE id = ? LIMIT 1`
	err := s.session.Query(query, id).WithContext(ctx).Scan(
		&eventID, &source, &eventType, &timestamp, &dataJSON,
	)

	elapsed := time.Since(start)

	if err != nil {
		if err == gocql.ErrNotFound {
			return nil, nil
		}
		s.logger.Error("Failed to get event from Cassandra",
			zap.String("event_id", id),
			zap.Error(err))
		return nil, err
	}

	// Parse data JSON
	var data map[string]interface{}
	if err := json.Unmarshal([]byte(dataJSON), &data); err != nil {
		return nil, err
	}

	// Create event
	event := &models.Event{
		ID:        eventID,
		Source:    source,
		Type:      eventType,
		Timestamp: timestamp,
		Data:      data,
	}

	s.logger.Debug("Retrieved event from Cassandra",
		zap.String("event_id", id),
		zap.Duration("latency", elapsed))

	return event, nil
}

// Close closes the Cassandra session
func (s *CassandraStorage) Close() {
	s.session.Close()
}
