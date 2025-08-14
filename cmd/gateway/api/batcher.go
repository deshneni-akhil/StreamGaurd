package api

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/yourdomain/event-processing-platform/pkg/kafka"
	"github.com/yourdomain/event-processing-platform/pkg/metrics"
	"github.com/yourdomain/event-processing-platform/pkg/models"
	"go.uber.org/zap"
)

// EventBatcher batches events before sending to Kafka
type EventBatcher struct {
	maxBatchSize  int
	maxInterval   time.Duration
	eventQueue    chan *models.Event
	producer      *kafka.Producer
	topic         string
	logger        *zap.Logger
	workerCount   int
	workerWg      sync.WaitGroup
	shutdownChan  chan struct{}
}

// NewEventBatcher creates a new event batcher
func NewEventBatcher(
	maxBatchSize int,
	maxInterval time.Duration,
	queueCapacity int,
	workerCount int,
	producer *kafka.Producer,
	topic string,
	logger *zap.Logger,
) *EventBatcher {
	b := &EventBatcher{
		maxBatchSize:  maxBatchSize,
		maxInterval:   maxInterval,
		eventQueue:    make(chan *models.Event, queueCapacity),
		producer:      producer,
		topic:         topic,
		logger:        logger,
		workerCount:   workerCount,
		shutdownChan:  make(chan struct{}),
	}

	// Start worker goroutines
	for i := 0; i < workerCount; i++ {
		b.workerWg.Add(1)
		go b.worker(i)
	}

	return b
}

// Add adds an event to the batch queue
func (b *EventBatcher) Add(event *models.Event) error {
	select {
	case b.eventQueue <- event:
		return nil
	case <-b.shutdownChan:
		return errors.New("batcher is shutting down")
	default:
		// Queue is full
		return errors.New("event queue is full")
	}
}

// Shutdown stops the batcher and waits for all workers to finish
func (b *EventBatcher) Shutdown(ctx context.Context) {
	b.logger.Info("Shutting down event batcher")

	// Signal workers to stop
	close(b.shutdownChan)

	// Wait for workers to finish with timeout
	done := make(chan struct{})
	go func() {
		b.workerWg.Wait()
		close(done)
	}()

	select {
	case <-done:
		b.logger.Info("Event batcher shut down successfully")
	case <-ctx.Done():
		b.logger.Warn("Event batcher shutdown timed out")
	}
}

// worker processes events in batches
func (b *EventBatcher) worker(id int) {
	defer b.workerWg.Done()

	b.logger.Info("Starting event batcher worker", zap.Int("worker_id", id))

	batch := make([]*models.Event, 0, b.maxBatchSize)
	timer := time.NewTimer(b.maxInterval)

	for {
		select {
		case event := <-b.eventQueue:
			// Add event to batch
			batch = append(batch, event)

			// Send batch if it reaches max size
			if len(batch) >= b.maxBatchSize {
				b.sendBatch(batch)
				batch = make([]*models.Event, 0, b.maxBatchSize)
				timer.Reset(b.maxInterval)
			}

		case <-timer.C:
			// Send batch if interval elapsed and batch is not empty
			if len(batch) > 0 {
				b.sendBatch(batch)
				batch = make([]*models.Event, 0, b.maxBatchSize)
			}
			timer.Reset(b.maxInterval)

		case <-b.shutdownChan:
			// Send any remaining events on shutdown
			if len(batch) > 0 {
				b.sendBatch(batch)
			}
			b.logger.Info("Event batcher worker stopped", zap.Int("worker_id", id))
			return
		}
	}
}

// sendBatch sends a batch of events to Kafka
func (b *EventBatcher) sendBatch(batch []*models.Event) {
	if len(batch) == 0 {
		return
	}

	b.logger.Debug("Sending event batch", zap.Int("batch_size", len(batch)))

	// Create key-value pairs for Kafka
	keyValuePairs := make([]kafka.KeyValuePair, len(batch))
	for i, event := range batch {
		keyValuePairs[i] = kafka.KeyValuePair{
			Key:   event.ID,
			Value: event,
		}
	}

	// Send batch to Kafka
	start := time.Now()
	ctx := context.Background()
	err := b.producer.SendMessages(ctx, b.topic, keyValuePairs)

	if err != nil {
		b.logger.Error("Failed to send event batch to Kafka", 
			zap.Int("batch_size", len(batch)), 
			zap.Error(err))
	} else {
		// Record metrics for successful batch
		metrics.RecordBatchSize("batcher", len(batch))
		metrics.RecordWriteLatency("batcher", "send_batch", time.Since(start))

		// Mark events as processed
		for _, event := range batch {
			metrics.RecordEventProcessed(event.Source, event.Type)
		}
	}
}
