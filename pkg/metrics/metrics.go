package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Event metrics
	eventsReceived = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "events_received_total",
			Help: "The total number of received events",
		},
		[]string{"source", "type"},
	)

	eventsProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "events_processed_total",
			Help: "The total number of processed events",
		},
		[]string{"source", "type"},
	)

	eventsSizeBytes = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "events_size_bytes",
			Help:    "The size of events in bytes",
			Buckets: prometheus.ExponentialBuckets(256, 2, 10),
		},
		[]string{"source"},
	)

	// Latency metrics
	ingestionLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "ingestion_latency_milliseconds",
			Help:    "Latency of event ingestion in milliseconds",
			Buckets: prometheus.ExponentialBuckets(1, 2, 15), // 1ms to ~16 seconds
		},
		[]string{"source"},
	)

	processingLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "processing_latency_milliseconds",
			Help:    "Latency of event processing in milliseconds",
			Buckets: prometheus.ExponentialBuckets(1, 2, 15),
		},
		[]string{"processor"},
	)

	// Batch metrics
	batchSize = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "batch_size",
			Help:    "The size of event batches",
			Buckets: prometheus.LinearBuckets(10, 10, 10), // 10 to 100 by steps of 10
		},
		[]string{"destination"},
	)

	// Storage metrics
	writeLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "storage_write_latency_milliseconds",
			Help:    "Latency of storage writes in milliseconds",
			Buckets: prometheus.ExponentialBuckets(1, 2, 15),
		},
		[]string{"storage", "operation"},
	)

	writeErrors = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "storage_write_errors_total",
			Help: "The total number of storage write errors",
		},
		[]string{"storage", "operation"},
	)

	// Rate limiting metrics
	throttledRequests = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "throttled_requests_total",
			Help: "The total number of throttled requests",
		},
		[]string{"source"},
	)
)

// RecordEventReceived increments the count of received events
func RecordEventReceived(source, eventType string) {
	eventsReceived.WithLabelValues(source, eventType).Inc()
}

// RecordEventProcessed increments the count of processed events
func RecordEventProcessed(source, eventType string) {
	eventsProcessed.WithLabelValues(source, eventType).Inc()
}

// RecordEventSize records the size of an event in bytes
func RecordEventSize(source string, sizeBytes int) {
	eventsSizeBytes.WithLabelValues(source).Observe(float64(sizeBytes))
}

// RecordIngestionLatency records the latency of event ingestion
func RecordIngestionLatency(source string, latency time.Duration) {
	ingestionLatency.WithLabelValues(source).Observe(float64(latency.Milliseconds()))
}

// RecordProcessingLatency records the latency of event processing
func RecordProcessingLatency(processor string, latency time.Duration) {
	processingLatency.WithLabelValues(processor).Observe(float64(latency.Milliseconds()))
}

// RecordBatchSize records the size of an event batch
func RecordBatchSize(destination string, size int) {
	batchSize.WithLabelValues(destination).Observe(float64(size))
}

// RecordWriteLatency records the latency of a storage write operation
func RecordWriteLatency(storage, operation string, latency time.Duration) {
	writeLatency.WithLabelValues(storage, operation).Observe(float64(latency.Milliseconds()))
}

// RecordWriteError increments the count of storage write errors
func RecordWriteError(storage, operation string) {
	writeErrors.WithLabelValues(storage, operation).Inc()
}

// RecordThrottledRequest increments the count of throttled requests
func RecordThrottledRequest(source string) {
	throttledRequests.WithLabelValues(source).Inc()
}
