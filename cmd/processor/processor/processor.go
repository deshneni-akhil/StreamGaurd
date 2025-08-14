package processor

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/yourdomain/event-processing-platform/cmd/processor/config"
	"github.com/yourdomain/event-processing-platform/pkg/kafka"
	"github.com/yourdomain/event-processing-platform/pkg/metrics"
	"github.com/yourdomain/event-processing-platform/pkg/models"
	"github.com/yourdomain/event-processing-platform/pkg/pii"
	"github.com/yourdomain/event-processing-platform/pkg/storage"
	"go.uber.org/zap"
)

// EventProcessor processes events from Kafka
type EventProcessor struct {
	cfg                *config.Config
	consumer           *kafka.Consumer
	cassandraStorage   *storage.CassandraStorage
	elasticsearchStorage *storage.ElasticsearchStorage
	piiDetector        *pii.PIIDetector
	logger             *zap.Logger
	workerWg           sync.WaitGroup
	shutdownChan       chan struct{}
}

// NewEventProcessor creates a new event processor
func NewEventProcessor(
	cfg *config.Config,
	consumer *kafka.Consumer,
	cassandraStorage *storage.CassandraStorage,
	elasticsearchStorage *storage.ElasticsearchStorage,
	piiDetector *pii.PIIDetector,
	logger *zap.Logger,
) *EventProcessor {
	return &EventProcessor{
		cfg:                cfg,
		consumer:           consumer,
		cassandraStorage:   cassandraStorage,
		elasticsearchStorage: elasticsearchStorage,
		piiDetector:        piiDetector,
		logger:             logger,
		shutdownChan:       make(chan struct{}),
	}
}

// Start starts the event processor
func (p *EventProcessor) Start(ctx context.Context) error {
	// Register message handler
	p.consumer.RegisterHandler(p.cfg.Kafka.Topic, p.handleMessage)

	// Start consumer
	if err := p.consumer.Start(ctx); err != nil {
		return err
	}

	p.logger.Info("Event processor started")
	return nil
}

// Stop stops the event processor
func (p *EventProcessor) Stop(ctx context.Context) {
	p.logger.Info("Stopping event processor")

	// Close the shutdown channel to signal workers
	close(p.shutdownChan)

	// Wait for all workers to finish
	p.workerWg.Wait()

	p.logger.Info("Event processor stopped")
}

// handleMessage processes a message from Kafka
func (p *EventProcessor) handleMessage(ctx context.Context, key string, value []byte) error {
	start := time.Now()

	// Parse event
	var event models.Event
	if err := json.Unmarshal(value, &event); err != nil {
		p.logger.Error("Failed to unmarshal event", zap.Error(err))
		return err
	}

	p.logger.Debug("Processing event", 
		zap.String("event_id", event.ID),
		zap.String("source", event.Source),
		zap.String("type", event.Type))

	// Record event received metric
	metrics.RecordEventReceived(event.Source, event.Type)

	// Store raw event in Cassandra
	if err := p.cassandraStorage.StoreEvent(ctx, &event); err != nil {
		p.logger.Error("Failed to store event in Cassandra", 
			zap.String("event_id", event.ID),
			zap.Error(err))
		return err
	}

	// Redact PII from event
	redactedEvent := p.piiDetector.RedactEvent(&event)

	// Store redacted event in Elasticsearch
	if err := p.elasticsearchStorage.StoreEvent(ctx, redactedEvent); err != nil {
		p.logger.Error("Failed to store event in Elasticsearch", 
			zap.String("event_id", event.ID),
			zap.Error(err))
		return err
	}

	// Record processing latency and completion
	elapsed := time.Since(start)
	metrics.RecordProcessingLatency("event_processor", elapsed)
	metrics.RecordEventProcessed(event.Source, event.Type)

	p.logger.Debug("Event processed successfully", 
		zap.String("event_id", event.ID),
		zap.Duration("processing_time", elapsed))

	return nil
}
