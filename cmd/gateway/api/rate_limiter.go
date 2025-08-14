package api

import (
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/yourdomain/event-processing-platform/pkg/metrics"
	"golang.org/x/time/rate"
)

// rateLimiter manages rate limiting for the API
type rateLimiter struct {
	global    *rate.Limiter
	perSource map[string]*rate.Limiter
	mu        sync.RWMutex
	enabled   bool
	perSourceEnabled bool
	rps       int
	burst     int
}

// newRateLimiter creates a new rate limiter
func newRateLimiter(rps, burst int, perSource bool) *rateLimiter {
	return &rateLimiter{
		global:    rate.NewLimiter(rate.Limit(rps), burst),
		perSource: make(map[string]*rate.Limiter),
		enabled:   true,
		perSourceEnabled: perSource,
		rps:       rps,
		burst:     burst,
	}
}

// getLimiter gets or creates a rate limiter for a source
func (r *rateLimiter) getLimiter(source string) *rate.Limiter {
	if !r.perSourceEnabled {
		return r.global
	}

	r.mu.RLock()
	limiter, exists := r.perSource[source]
	r.mu.RUnlock()

	if !exists {
		r.mu.Lock()
		// Check again to avoid race condition
		limiter, exists = r.perSource[source]
		if !exists {
			limiter = rate.NewLimiter(rate.Limit(r.rps), r.burst)
			r.perSource[source] = limiter
		}
		r.mu.Unlock()
	}

	return limiter
}

// cleanup removes old limiters
func (r *rateLimiter) cleanup() {
	if !r.perSourceEnabled {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	// Simple cleanup for demonstration
	// In production, you'd want to track last access time and clean up periodically
	if len(r.perSource) > 10000 {
		r.perSource = make(map[string]*rate.Limiter)
	}
}

// rateLimitMiddleware returns a middleware function that applies rate limiting
func (s *Server) rateLimitMiddleware() gin.HandlerFunc {
	limiter := newRateLimiter(
		s.cfg.RateLimit.RPS,
		s.cfg.RateLimit.Burst,
		s.cfg.RateLimit.PerSource,
	)

	// Start cleanup goroutine
	go func() {
		ticker := time.NewTicker(10 * time.Minute)
		defer ticker.Stop()
		for range ticker.C {
			limiter.cleanup()
		}
	}()

	return func(c *gin.Context) {
		if !limiter.enabled {
			c.Next()
			return
		}

		// Determine source for per-source rate limiting
		source := "global"
		if limiter.perSourceEnabled {
			// Use IP address as source instead of trying to parse JSON body
			// This avoids consuming the request body
			source = c.ClientIP()
			
			// Optionally, you could also check headers for source information:
			if headerSource := c.GetHeader("X-Source"); headerSource != "" {
				source = headerSource
			}
		}

		// Get limiter for the source
		srcLimiter := limiter.getLimiter(source)

		// Check if rate limit is exceeded
		if !srcLimiter.Allow() {
			metrics.RecordThrottledRequest(source)
			c.JSON(http.StatusTooManyRequests, gin.H{
				"error": "Rate limit exceeded",
			})
			c.Abort()
			return
		}

		c.Next()
	}
}