package kafka

import (
	"context"
	"time"

	"github.com/Shopify/sarama"
	"github.com/yourdomain/event-processing-platform/pkg/metrics"
	"go.uber.org/zap"
)

// MessageHandler is a function that processes a Kafka message
type MessageHandler func(ctx context.Context, key string, value []byte) error

// Consumer is a wrapper around the Sarama consumer
type Consumer struct {
	consumer   sarama.ConsumerGroup
	handlers   map[string]MessageHandler
	logger     *zap.Logger
	cancelFunc context.CancelFunc
}

// NewConsumer creates a new Kafka consumer
func NewConsumer(brokers []string, groupID string, logger *zap.Logger) (*Consumer, error) {
	config := sarama.NewConfig()
	// Use newer Kafka protocol versions for better performance
	config.Version = sarama.V2_8_0_0
	// Consumer group requires these settings
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	consumer, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		return nil, err
	}

	return &Consumer{
		consumer: consumer,
		handlers: make(map[string]MessageHandler),
		logger:   logger,
	}, nil
}

// RegisterHandler registers a handler for a topic
func (c *Consumer) RegisterHandler(topic string, handler MessageHandler) {
	c.handlers[topic] = handler
}

// Start starts consuming messages from the registered topics
func (c *Consumer) Start(ctx context.Context) error {
	// Create a new context with cancellation
	ctx, cancel := context.WithCancel(ctx)
	c.cancelFunc = cancel

	// Get all topics with handlers
	topics := make([]string, 0, len(c.handlers))
	for topic := range c.handlers {
		topics = append(topics, topic)
	}

	if len(topics) == 0 {
		c.logger.Warn("No topics registered for consumption")
		return nil
	}

	// Create consumer group handler
	handler := &consumerGroupHandler{
		handlers: c.handlers,
		logger:   c.logger,
	}

	// Start consuming in a goroutine
	go func() {
		for {
			select {
			case <-ctx.Done():
				c.logger.Info("Stopping Kafka consumer")
				return
			default:
				if err := c.consumer.Consume(ctx, topics, handler); err != nil {
					c.logger.Error("Error from consumer", zap.Error(err))
					time.Sleep(time.Second) // Don't retry too quickly
				}
			}
		}
	}()

	c.logger.Info("Kafka consumer started", zap.Strings("topics", topics))
	return nil
}

// Stop stops the consumer
func (c *Consumer) Stop() error {
	if c.cancelFunc != nil {
		c.cancelFunc()
	}
	return c.consumer.Close()
}

// consumerGroupHandler implements sarama.ConsumerGroupHandler
type consumerGroupHandler struct {
	handlers map[string]MessageHandler
	logger   *zap.Logger
}

// Setup is called at the beginning of a new session
func (h *consumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	h.logger.Info("Consumer group session started",
		zap.String("member_id", session.MemberID()))
	return nil
}

// Cleanup is called at the end of a session
func (h *consumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	h.logger.Info("Consumer group session ended",
		zap.String("member_id", session.MemberID()))
	return nil
}

// ConsumeClaim is called for each consumer group partition
func (h *consumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	topic := claim.Topic()
	handler, ok := h.handlers[topic]
	if !ok {
		h.logger.Warn("No handler registered for topic", zap.String("topic", topic))
		return nil
	}

	h.logger.Debug("Starting to consume from partition",
		zap.String("topic", topic),
		zap.Int32("partition", claim.Partition()),
		zap.Int64("initial_offset", claim.InitialOffset()))

	for message := range claim.Messages() {
		start := time.Now()
		ctx := context.Background()

		// Process message with handler
		key := string(message.Key)
		err := handler(ctx, key, message.Value)
		elapsed := time.Since(start)

		// Record metrics
		metrics.RecordProcessingLatency("kafka_consumer", elapsed)

		if err != nil {
			h.logger.Error("Failed to process message",
				zap.String("topic", topic),
				zap.Int32("partition", message.Partition),
				zap.Int64("offset", message.Offset),
				zap.Error(err))
		} else {
			// Mark message as processed
			session.MarkMessage(message, "")

			h.logger.Debug("Processed message",
				zap.String("topic", topic),
				zap.Int32("partition", message.Partition),
				zap.Int64("offset", message.Offset),
				zap.Duration("processing_time", elapsed))
		}
	}

	return nil
}