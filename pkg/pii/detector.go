package pii

import (
	"regexp"
	"strings"

	"github.com/yourdomain/event-processing-platform/pkg/models"
)

var (
	// Common PII detection patterns
	emailPattern    = regexp.MustCompile(`[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}`) 
	phonePattern    = regexp.MustCompile(`\+?[0-9]{10,15}`)
	ssnPattern      = regexp.MustCompile(`\d{3}-\d{2}-\d{4}`)
	creditCardPattern = regexp.MustCompile(`\d{4}[- ]?\d{4}[- ]?\d{4}[- ]?\d{4}`)
	ipv4Pattern     = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
)

// PIIDetector is responsible for detecting and redacting PII
type PIIDetector struct {
	patterns map[string]*regexp.Regexp
	fields   map[string]bool // Field names known to contain PII
}

// NewPIIDetector creates a new PII detector
func NewPIIDetector() *PIIDetector {
	return &PIIDetector{
		patterns: map[string]*regexp.Regexp{
			"email":       emailPattern,
			"phone":       phonePattern,
			"ssn":         ssnPattern,
			"credit_card": creditCardPattern,
			"ipv4":        ipv4Pattern,
		},
		fields: map[string]bool{
			"email":       true,
			"phone":       true,
			"ssn":         true,
			"credit_card": true,
			"ip":          true,
			"password":    true,
			"address":     true,
			"user_id":     true,
			"full_name":   true,
		},
	}
}

// AddPIIField adds a custom field name to be considered as PII
func (p *PIIDetector) AddPIIField(fieldName string) {
	p.fields[strings.ToLower(fieldName)] = true
}

// AddPIIPattern adds a custom pattern to detect PII
func (p *PIIDetector) AddPIIPattern(name string, pattern *regexp.Regexp) {
	p.patterns[name] = pattern
}

// RedactEvent creates a redacted copy of the event
func (p *PIIDetector) RedactEvent(event *models.Event) *models.RedactedEvent {
	redacted := &models.RedactedEvent{
		Event: models.Event{
			ID:        event.ID,
			Source:    event.Source,
			Timestamp: event.Timestamp,
			Type:      event.Type,
			Data:      make(map[string]interface{}),
		},
		RedactedFields: []string{},
	}

	// Copy and redact data fields
	for key, value := range event.Data {
		if p.isPIIField(key) {
			redacted.Data[key] = "[REDACTED]"
			redacted.RedactedFields = append(redacted.RedactedFields, key)
		} else if strValue, ok := value.(string); ok {
			if p.containsPII(strValue) {
				redacted.Data[key] = p.redactString(strValue)
				redacted.RedactedFields = append(redacted.RedactedFields, key)
			} else {
				redacted.Data[key] = value
			}
		} else {
			redacted.Data[key] = value
		}
	}

	return redacted
}

// isPIIField checks if a field name is known to contain PII
func (p *PIIDetector) isPIIField(fieldName string) bool {
	_, isPII := p.fields[strings.ToLower(fieldName)]
	return isPII
}

// containsPII checks if a string contains any PII patterns
func (p *PIIDetector) containsPII(s string) bool {
	for _, pattern := range p.patterns {
		if pattern.MatchString(s) {
			return true
		}
	}
	return false
}

// redactString redacts PII patterns in a string
func (p *PIIDetector) redactString(s string) string {
	result := s
	for name, pattern := range p.patterns {
		result = pattern.ReplaceAllString(result, "[REDACTED-"+name+"]")
	}
	return result
}
