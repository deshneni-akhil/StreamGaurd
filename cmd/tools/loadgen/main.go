package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yourdomain/event-processing-platform/pkg/models"
)

var (
	// Command-line flags
	rate     = flag.Int("rate", 100, "Events per second to generate")
	duration = flag.Duration("duration", 60*time.Second, "Duration to run the load test")
	endpoint = flag.String("endpoint", "http://localhost:8080/api/v1/events", "API endpoint to send events to")
	batchSize = flag.Int("batch-size", 0, "Batch size (0 for single event mode)")
	concurrency = flag.Int("concurrency", 10, "Number of concurrent workers")

	// Event type and sources
	eventTypes = []string{"user_login", "page_view", "button_click", "form_submit", "api_call"}
	eventSources = []string{"web", "mobile", "api", "system"}

	// Statistics
	totalRequests   int64
	successRequests int64
	failedRequests  int64
	totalLatency    int64
)

func main() {
	flag.Parse()

	// Print configuration
	fmt.Printf("Load Generator Configuration:\n")
	fmt.Printf("  Endpoint:    %s\n", *endpoint)
	fmt.Printf("  Rate:        %d events/second\n", *rate)
	fmt.Printf("  Duration:    %s\n", *duration)
	fmt.Printf("  Batch Size:  %d\n", *batchSize)
	fmt.Printf("  Concurrency: %d\n", *concurrency)
	fmt.Println()

	// Seed random number generator
	rand.Seed(time.Now().UnixNano())

	// Start load generator
	fmt.Println("Starting load generation...")
	startTime := time.Now()
	endTime := startTime.Add(*duration)

	// Calculate interval between requests
	interval := time.Second / time.Duration(*rate)

	// Create worker pool
	jobChan := make(chan interface{}, *concurrency*2)
	var wg sync.WaitGroup

	// Start workers
	for i := 0; i < *concurrency; i++ {
		wg.Add(1)
		go worker(jobChan, &wg)
	}

	// Generate events
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for tick := range ticker.C {
		if tick.After(endTime) {
			break
		}

		if *batchSize > 0 {
			// Batch mode
			events := generateEventBatch(*batchSize)
			jobChan <- events
		} else {
			// Single event mode
			event := generateEvent()
			jobChan <- event
		}
	}

	// Close job channel and wait for workers to finish
	close(jobChan)
	wg.Wait()

	// Print results
	elapsed := time.Since(startTime)
	fmt.Printf("\nLoad test completed in %s\n", elapsed)
	fmt.Printf("Total Requests:   %d\n", atomic.LoadInt64(&totalRequests))
	fmt.Printf("Success Requests: %d\n", atomic.LoadInt64(&successRequests))
	fmt.Printf("Failed Requests:  %d\n", atomic.LoadInt64(&failedRequests))

	if atomic.LoadInt64(&successRequests) > 0 {
		avgLatency := time.Duration(atomic.LoadInt64(&totalLatency) / atomic.LoadInt64(&successRequests))
		fmt.Printf("Average Latency:  %s\n", avgLatency)
	}

	actualRate := float64(atomic.LoadInt64(&totalRequests)) / elapsed.Seconds()
	fmt.Printf("Actual Rate:      %.2f events/second\n", actualRate)
}

// worker processes jobs from the job channel
func worker(jobChan <-chan interface{}, wg *sync.WaitGroup) {
	defer wg.Done()

	for job := range jobChan {
		switch v := job.(type) {
		case *models.Event:
			sendEvent(v)
		case []*models.Event:
			sendEventBatch(v)
		}
	}
}

// sendEvent sends a single event to the API
func sendEvent(event *models.Event) {
	atomic.AddInt64(&totalRequests, 1)

	// Marshal event to JSON
	data, err := json.Marshal(event)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error marshaling event: %v\n", err)
		atomic.AddInt64(&failedRequests, 1)
		return
	}

	// Send request
	start := time.Now()
	resp, err := http.Post(*endpoint, "application/json", bytes.NewBuffer(data))
	latency := time.Since(start)

	if err != nil {
		fmt.Fprintf(os.Stderr, "Error sending request: %v\n", err)
		atomic.AddInt64(&failedRequests, 1)
		return
	}
	defer resp.Body.Close()

	// Check response
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		atomic.AddInt64(&successRequests, 1)
		atomic.AddInt64(&totalLatency, int64(latency))
	} else {
		fmt.Fprintf(os.Stderr, "Request failed with status: %d\n", resp.StatusCode)
		atomic.AddInt64(&failedRequests, 1)
	}
}

// sendEventBatch sends a batch of events to the API
func sendEventBatch(events []*models.Event) {
	atomic.AddInt64(&totalRequests, 1)

	// Marshal events to JSON
	data, err := json.Marshal(events)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error marshaling event batch: %v\n", err)
		atomic.AddInt64(&failedRequests, 1)
		return
	}

	// Send request
	start := time.Now()
	resp, err := http.Post(*endpoint+"/batch", "application/json", bytes.NewBuffer(data))
	latency := time.Since(start)

	if err != nil {
		fmt.Fprintf(os.Stderr, "Error sending batch request: %v\n", err)
		atomic.AddInt64(&failedRequests, 1)
		return
	}
	defer resp.Body.Close()

	// Check response
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		atomic.AddInt64(&successRequests, 1)
		atomic.AddInt64(&totalLatency, int64(latency))
	} else {
		fmt.Fprintf(os.Stderr, "Batch request failed with status: %d\n", resp.StatusCode)
		atomic.AddInt64(&failedRequests, 1)
	}
}

// generateEvent generates a random event
func generateEvent() *models.Event {
	source := eventSources[rand.Intn(len(eventSources))]
	eventType := eventTypes[rand.Intn(len(eventTypes))]

	// Generate random data based on event type
	data := make(map[string]interface{})

	switch eventType {
	case "user_login":
		data["user_id"] = fmt.Sprintf("user_%d", rand.Intn(10000))
		data["email"] = fmt.Sprintf("user%d@example.com", rand.Intn(10000))
		data["ip"] = fmt.Sprintf("%d.%d.%d.%d", rand.Intn(256), rand.Intn(256), rand.Intn(256), rand.Intn(256))
		data["success"] = rand.Intn(10) < 9 // 90% success rate

	case "page_view":
		data["user_id"] = fmt.Sprintf("user_%d", rand.Intn(10000))
		data["page"] = fmt.Sprintf("/page/%d", rand.Intn(100))
		data["referrer"] = fmt.Sprintf("/page/%d", rand.Intn(100))
		data["session_id"] = fmt.Sprintf("session_%d", rand.Intn(5000))
		data["time_on_page"] = rand.Intn(300) // seconds

	case "button_click":
		data["user_id"] = fmt.Sprintf("user_%d", rand.Intn(10000))
		data["button_id"] = fmt.Sprintf("btn_%d", rand.Intn(20))
		data["page"] = fmt.Sprintf("/page/%d", rand.Intn(100))

	case "form_submit":
		data["user_id"] = fmt.Sprintf("user_%d", rand.Intn(10000))
		data["form_id"] = fmt.Sprintf("form_%d", rand.Intn(10))
		data["fields_count"] = rand.Intn(10) + 1
		data["duration"] = rand.Intn(120) // seconds to fill form
		data["email"] = fmt.Sprintf("user%d@example.com", rand.Intn(10000))

	case "api_call":
		data["api_key"] = fmt.Sprintf("key_%d", rand.Intn(100))
		data["endpoint"] = fmt.Sprintf("/api/v1/resource/%d", rand.Intn(50))
		data["method"] = []string{"GET", "POST", "PUT", "DELETE"}[rand.Intn(4)]
		data["response_time"] = rand.Intn(500) // ms
		data["status_code"] = []int{200, 200, 200, 200, 201, 400, 404, 500}[rand.Intn(8)]
	}

	return models.NewEvent(source, eventType, data)
}

// generateEventBatch generates a batch of random events
func generateEventBatch(size int) []*models.Event {
	events := make([]*models.Event, size)
	for i := 0; i < size; i++ {
		events[i] = generateEvent()
	}
	return events
}
