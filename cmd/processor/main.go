package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/yourdomain/event-processing-platform/cmd/processor/config"
	"github.com/yourdomain/event-processing-platform/cmd/processor/processor"
	"github.com/yourdomain/event-processing-platform/pkg/kafka"
	"github.com/yourdomain/event-processing-platform/pkg/pii"
	"github.com/yourdomain/event-processing-platform/pkg/storage"
	"go.uber.org/zap"
)

func main() {
	// Parse command-line flags
	configPath := flag.String("config", "configs/processor.yaml", "Path to configuration file")
	flag.Parse()

	// Load configuration
	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	// Initialize logger
	logger, err := initLogger(cfg.LogLevel)
	if err != nil {
		log.Fatalf("Failed to initialize logger: %v", err)
	}
	defer logger.Sync()

	logger.Info("Starting event processor",
		zap.String("version", "1.0.0"),
		zap.String("config_path", *configPath))

	// Initialize PII detector
	piiDetector := pii.NewPIIDetector()

	// Initialize Cassandra storage
	cassandraHosts := strings.Split(cfg.Cassandra.Hosts, ",")
	cassandraStorage, err := storage.NewCassandraStorage(
		cassandraHosts,
		cfg.Cassandra.Keyspace,
		logger,
	)
	if err != nil {
		logger.Fatal("Failed to connect to Cassandra", zap.Error(err))
	}
	defer cassandraStorage.Close()

	// Initialize Elasticsearch storage
	elasticsearchAddresses := strings.Split(cfg.Elasticsearch.Addresses, ",")
	elasticsearchStorage, err := storage.NewElasticsearchStorage(
		elasticsearchAddresses,
		cfg.Elasticsearch.IndexPrefix,
		logger,
	)
	if err != nil {
		logger.Fatal("Failed to connect to Elasticsearch", zap.Error(err))
	}
	defer elasticsearchStorage.Close()

	// Initialize Kafka consumer
	consumer, err := kafka.NewConsumer(
		strings.Split(cfg.Kafka.Brokers, ","),
		cfg.Kafka.ConsumerGroup,
		logger,
	)
	if err != nil {
		logger.Fatal("Failed to create Kafka consumer", zap.Error(err))
	}
	defer consumer.Stop()

	// Create event processor
	eventProcessor := processor.NewEventProcessor(
		cfg,
		consumer,
		cassandraStorage,
		elasticsearchStorage,
		piiDetector,
		logger,
	)

	// Start event processor
	if err := eventProcessor.Start(context.Background()); err != nil {
		logger.Fatal("Failed to start event processor", zap.Error(err))
	}

	// Start HTTP server for metrics
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		mux.HandleFunc("/health", healthHandler)

		addr := cfg.Metrics.Address
		logger.Info("Starting metrics server", zap.String("address", addr))
		if err := http.ListenAndServe(addr, mux); err != nil && err != http.ErrServerClosed {
			logger.Error("Metrics server error", zap.Error(err))
		}
	}()

	// Setup signal handler for graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Wait for termination signal
	sig := <-sigCh
	logger.Info("Received signal, shutting down", zap.String("signal", sig.String()))

	// Perform cleanup and graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Stop the event processor
	eventProcessor.Stop(ctx)

	logger.Info("Processor shutdown complete")
}

func initLogger(level string) (*zap.Logger, error) {
	var config zap.Config

	if os.Getenv("ENVIRONMENT") == "production" {
		config = zap.NewProductionConfig()
	} else {
		config = zap.NewDevelopmentConfig()
	}

	// Set log level from config
	switch strings.ToLower(level) {
	case "debug":
		config.Level = zap.NewAtomicLevelAt(zap.DebugLevel)
	case "info":
		config.Level = zap.NewAtomicLevelAt(zap.InfoLevel)
	case "warn":
		config.Level = zap.NewAtomicLevelAt(zap.WarnLevel)
	case "error":
		config.Level = zap.NewAtomicLevelAt(zap.ErrorLevel)
	default:
		config.Level = zap.NewAtomicLevelAt(zap.InfoLevel)
	}

	return config.Build()
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status":"ok"}`)) 
}
