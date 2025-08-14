package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/yourdomain/event-processing-platform/pkg/metrics"
	"github.com/yourdomain/event-processing-platform/pkg/models"
	"go.uber.org/zap"
)

// ElasticsearchStorage implements event storage using Elasticsearch
type ElasticsearchStorage struct {
	client     *elasticsearch.Client
	indexPrefix string
	logger     *zap.Logger
}

// NewElasticsearchStorage creates a new Elasticsearch storage
func NewElasticsearchStorage(addresses []string, indexPrefix string, logger *zap.Logger) (*ElasticsearchStorage, error) {
	config := elasticsearch.Config{
		Addresses: addresses,
		MaxRetries: 5,
	}

	client, err := elasticsearch.NewClient(config)
	if err != nil {
		return nil, err
	}

	// Check connection
	info, err := client.Info()
	if err != nil {
		return nil, err
	}
	defer info.Body.Close()

	logger.Info("Connected to Elasticsearch")

	return &ElasticsearchStorage{
		client:     client,
		indexPrefix: indexPrefix,
		logger:     logger,
	}, nil
}

// StoreEvent stores a redacted event in Elasticsearch
func (s *ElasticsearchStorage) StoreEvent(ctx context.Context, event *models.RedactedEvent) error {
	start := time.Now()

	// Convert event to JSON
	document, err := json.Marshal(event)
	if err != nil {
		return err
	}

	// Determine index name based on date
	indexName := fmt.Sprintf("%s-%s", s.indexPrefix, event.Timestamp.Format("2006.01.02"))

	// Index the document
	req := esapi.IndexRequest{
		Index:      indexName,
		DocumentID: event.ID,
		Body:       bytes.NewReader(document),
		Refresh:    "false", // Don't wait for refresh
	}

	res, err := req.Do(ctx, s.client)

	elapsed := time.Since(start)
	metrics.RecordWriteLatency("elasticsearch", "store_event", elapsed)

	if err != nil {
		metrics.RecordWriteError("elasticsearch", "store_event")
		s.logger.Error("Failed to index event in Elasticsearch",
			zap.String("event_id", event.ID),
			zap.Error(err))
		return err
	}
	defer res.Body.Close()

	if res.IsError() {
		metrics.RecordWriteError("elasticsearch", "store_event")
		s.logger.Error("Elasticsearch returned error",
			zap.String("event_id", event.ID),
			zap.Int("status_code", res.StatusCode),
			zap.String("response", res.String()))
		return fmt.Errorf("elasticsearch error: %s", res.String())
	}

	s.logger.Debug("Indexed event in Elasticsearch",
		zap.String("event_id", event.ID),
		zap.String("index", indexName),
		zap.Duration("latency", elapsed))

	return nil
}

// StoreBatch stores a batch of redacted events in Elasticsearch
func (s *ElasticsearchStorage) StoreBatch(ctx context.Context, events []*models.RedactedEvent) error {
	start := time.Now()

	if len(events) == 0 {
		return nil
	}

	// Group events by index
	indexedEvents := make(map[string][]*models.RedactedEvent)
	for _, event := range events {
		indexName := fmt.Sprintf("%s-%s", s.indexPrefix, event.Timestamp.Format("2006.01.02"))
		indexedEvents[indexName] = append(indexedEvents[indexName], event)
	}

	// Prepare bulk request body
	var buf bytes.Buffer
	for indexName, indexEvents := range indexedEvents {
		for _, event := range indexEvents {
			// Add metadata line
			meta := map[string]interface{}{
				"index": map[string]interface{}{
					"_index": indexName,
					"_id":    event.ID,
				},
			}
			metaJSON, err := json.Marshal(meta)
			if err != nil {
				return err
			}
			buf.Write(metaJSON)
			buf.WriteByte('\n')

			// Add document line
			document, err := json.Marshal(event)
			if err != nil {
				return err
			}
			buf.Write(document)
			buf.WriteByte('\n')
		}
	}

	// Execute bulk request
	res, err := s.client.Bulk(bytes.NewReader(buf.Bytes()))

	elapsed := time.Since(start)
	metrics.RecordWriteLatency("elasticsearch", "store_batch", elapsed)
	metrics.RecordBatchSize("elasticsearch", len(events))

	if err != nil {
		metrics.RecordWriteError("elasticsearch", "store_batch")
		s.logger.Error("Failed to execute bulk request in Elasticsearch",
			zap.Int("batch_size", len(events)),
			zap.Error(err))
		return err
	}
	defer res.Body.Close()

	if res.IsError() {
		metrics.RecordWriteError("elasticsearch", "store_batch")
		s.logger.Error("Elasticsearch bulk request returned error",
			zap.Int("batch_size", len(events)),
			zap.Int("status_code", res.StatusCode),
			zap.String("response", res.String()))
		return fmt.Errorf("elasticsearch bulk error: %s", res.String())
	}

	s.logger.Debug("Indexed event batch in Elasticsearch",
		zap.Int("batch_size", len(events)),
		zap.Duration("latency", elapsed))

	return nil
}

// Close closes the Elasticsearch client
func (s *ElasticsearchStorage) Close() {
	// Elasticsearch client doesn't need explicit closing
}