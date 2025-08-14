package kafka

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Shopify/sarama"
	"github.com/yourdomain/event-processing-platform/pkg/metrics"
	"go.uber.org/zap"
)

// Producer is a wrapper around the Sarama producer
type Producer struct {
	producer sarama.SyncProducer
	logger   *zap.Logger
}

// NewProducer creates a new Kafka producer
func NewProducer(brokers []string, logger *zap.Logger) (*Producer, error) {
	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5
	config.Producer.Return.Successes = true

	// Use newer Kafka protocol versions for better performance
	config.Version = sarama.V2_8_0_0

	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, err
	}

	return &Producer{
		producer: producer,
		logger:   logger,
	}, nil
}

// SendMessage sends a message to a Kafka topic
func (p *Producer) SendMessage(ctx context.Context, topic string, key string, value interface{}) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}

	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(data),
	}

	start := time.Now()
	partition, offset, err := p.producer.SendMessage(msg)
	elapsed := time.Since(start)

	// Record write latency
	metrics.RecordWriteLatency("kafka", "send", elapsed)

	if err != nil {
		metrics.RecordWriteError("kafka", "send")
		p.logger.Error("Failed to send message to Kafka",
			zap.String("topic", topic),
			zap.String("key", key),
			zap.Error(err))
		return err
	}

	p.logger.Debug("Sent message to Kafka",
		zap.String("topic", topic),
		zap.String("key", key),
		zap.Int32("partition", partition),
		zap.Int64("offset", offset),
		zap.Duration("latency", elapsed))

	return nil
}

// SendMessages sends a batch of messages to Kafka
func (p *Producer) SendMessages(ctx context.Context, topic string, keyValuePairs []KeyValuePair) error {
	messages := make([]*sarama.ProducerMessage, len(keyValuePairs))

	for i, kv := range keyValuePairs {
		data, err := json.Marshal(kv.Value)
		if err != nil {
			return err
		}

		messages[i] = &sarama.ProducerMessage{
			Topic: topic,
			Key:   sarama.StringEncoder(kv.Key),
			Value: sarama.ByteEncoder(data),
		}
	}

	start := time.Now()
	err := p.producer.SendMessages(messages)
	elapsed := time.Since(start)

	// Record metrics
	metrics.RecordWriteLatency("kafka", "send_batch", elapsed)
	metrics.RecordBatchSize("kafka", len(messages))

	if err != nil {
		metrics.RecordWriteError("kafka", "send_batch")
		p.logger.Error("Failed to send message batch to Kafka",
			zap.String("topic", topic),
			zap.Int("batch_size", len(messages)),
			zap.Error(err))
		return err
	}

	p.logger.Debug("Sent message batch to Kafka",
		zap.String("topic", topic),
		zap.Int("batch_size", len(messages)),
		zap.Duration("latency", elapsed))

	return nil
}

// Close closes the producer
func (p *Producer) Close() error {
	return p.producer.Close()
}

// KeyValuePair represents a key-value pair for Kafka messages
type KeyValuePair struct {
	Key   string
	Value interface{}
}
