package api

import (
	"context"
	"encoding/json"
	"io/ioutil"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/yourdomain/event-processing-platform/cmd/gateway/config"
	"github.com/yourdomain/event-processing-platform/pkg/kafka"
	"github.com/yourdomain/event-processing-platform/pkg/metrics"
	"github.com/yourdomain/event-processing-platform/pkg/models"
	"go.uber.org/zap"
)

// Server represents the API server
type Server struct {
	cfg      *config.Config
	producer *kafka.Producer
	logger   *zap.Logger
	batcher  *EventBatcher
}

// NewServer creates a new API server
func NewServer(cfg *config.Config, producer *kafka.Producer, logger *zap.Logger) *Server {
	// Create event batcher if enabled
	var batcher *EventBatcher
	if cfg.Batching.Enabled {
		maxInterval, _ := time.ParseDuration(cfg.Batching.MaxInterval)
		batcher = NewEventBatcher(
			cfg.Batching.MaxSize,
			maxInterval,
			cfg.Batching.QueueCapacity,
			cfg.Batching.WorkerCount,
			producer,
			cfg.Kafka.Topic,
			logger,
		)
	}

	return &Server{
		cfg:      cfg,
		producer: producer,
		logger:   logger,
		batcher:  batcher,
	}
}

// Router returns the HTTP router
func (s *Server) Router() http.Handler {
	// Set Gin mode
	if gin.Mode() == gin.DebugMode {
		gin.SetMode(gin.DebugMode)
	} else {
		gin.SetMode(gin.ReleaseMode)
	}

	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(s.loggerMiddleware)

	// Apply rate limiting if enabled
	if s.cfg.RateLimit.Enabled {
		r.Use(s.rateLimitMiddleware())
	}

	// API routes
	v1 := r.Group("/api/v1")
	{
		v1.POST("/events", s.handlePostEvent)
		v1.POST("/events/batch", s.handlePostEventBatch)
	}

	return r
}

// Shutdown gracefully shuts down the server
func (s *Server) Shutdown(ctx context.Context) {
	if s.batcher != nil {
		s.batcher.Shutdown(ctx)
	}
}

// handlePostEvent handles a single event
func (s *Server) handlePostEvent(c *gin.Context) {
	start := time.Now()

	// Parse request body
	body, err := ioutil.ReadAll(c.Request.Body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid request body"})
		return
	}

	// Record event size
	metrics.RecordEventSize("api", len(body))

	// Parse event
	var event models.Event
	if err := json.Unmarshal(body, &event); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid event format"})
		return
	}

	// Validate event
	if event.Source == "" || event.Type == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Event must have source and type"})
		return
	}

	// Set ID and timestamp if not provided
	if event.ID == "" {
		event := models.NewEvent(event.Source, event.Type, event.Data)
		event.Timestamp = time.Now().UTC()
	}

	// Record metrics
	metrics.RecordEventReceived(event.Source, event.Type)

	ctx := c.Request.Context()

	// If batching is enabled, add to batch
	if s.batcher != nil {
		if err := s.batcher.Add(&event); err != nil {
			s.logger.Error("Failed to add event to batch", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to process event"})
			return
		}
	} else {
		// Otherwise, send directly to Kafka
		if err := s.producer.SendMessage(ctx, s.cfg.Kafka.Topic, event.ID, event); err != nil {
			s.logger.Error("Failed to send event to Kafka", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to process event"})
			return
		}
	}

	// Record ingestion latency
	metrics.RecordIngestionLatency(event.Source, time.Since(start))

	c.JSON(http.StatusAccepted, gin.H{
		"id":      event.ID,
		"message": "Event accepted for processing",
	})
}

// handlePostEventBatch handles a batch of events
func (s *Server) handlePostEventBatch(c *gin.Context) {
	start := time.Now()

	// Parse request body
	body, err := ioutil.ReadAll(c.Request.Body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid request body"})
		return
	}

	// Record event size
	metrics.RecordEventSize("api_batch", len(body))

	// Parse events
	var events []*models.Event
	if err := json.Unmarshal(body, &events); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid event batch format"})
		return
	}

	// Validate batch size
	if len(events) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Empty batch"})
		return
	}

	// Process events
	ids := make([]string, 0, len(events))
	ctx := c.Request.Context()

	// Set IDs and timestamps for events
	for i, event := range events {
		// Validate event
		if event.Source == "" || event.Type == "" {
			c.JSON(http.StatusBadRequest, gin.H{
				"error": "All events must have source and type", 
				"index": i,
			})
			return
		}

		// Set ID and timestamp if not provided
		if event.ID == "" {
			newEvent := models.NewEvent(event.Source, event.Type, event.Data)
			events[i] = newEvent
		}

		ids = append(ids, events[i].ID)

		// Record metrics
		metrics.RecordEventReceived(event.Source, event.Type)
	}

	// If batching is enabled, add all events to batch
	if s.batcher != nil {
		for _, event := range events {
			if err := s.batcher.Add(event); err != nil {
				s.logger.Error("Failed to add event to batch", zap.Error(err))
				c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to process event batch"})
				return
			}
		}
	} else {
		// Otherwise, create key-value pairs for Kafka
		keyValuePairs := make([]kafka.KeyValuePair, len(events))
		for i, event := range events {
			keyValuePairs[i] = kafka.KeyValuePair{
				Key:   event.ID,
				Value: event,
			}
		}

		// Send batch to Kafka
		if err := s.producer.SendMessages(ctx, s.cfg.Kafka.Topic, keyValuePairs); err != nil {
			s.logger.Error("Failed to send event batch to Kafka", zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to process event batch"})
			return
		}
	}

	// Record batch size and latency
	metrics.RecordBatchSize("api", len(events))
	metrics.RecordIngestionLatency("batch", time.Since(start))

	c.JSON(http.StatusAccepted, gin.H{
		"message": "Event batch accepted for processing",
		"count":   len(events),
		"ids":     ids,
	})
}

// loggerMiddleware logs HTTP requests
func (s *Server) loggerMiddleware(c *gin.Context) {
	start := time.Now()
	c.Next()

	s.logger.Info("HTTP request",
		zap.String("method", c.Request.Method),
		zap.String("path", c.Request.URL.Path),
		zap.Int("status", c.Writer.Status()),
		zap.Int("size", c.Writer.Size()),
		zap.Duration("latency", time.Since(start)))
}
