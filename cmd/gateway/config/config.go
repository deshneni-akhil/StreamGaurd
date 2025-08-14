package config

import (
	"github.com/spf13/viper"
)

// Config represents the configuration for the gateway service
type Config struct {
	Server   ServerConfig   `mapstructure:"server"`
	Kafka    KafkaConfig    `mapstructure:"kafka"`
	RateLimit RateLimitConfig `mapstructure:"rate_limit"`
	Batching BatchingConfig  `mapstructure:"batching"`
	LogLevel string        `mapstructure:"log_level"`
}

// ServerConfig represents HTTP server configuration
type ServerConfig struct {
	Host string `mapstructure:"host"`
	Port int    `mapstructure:"port"`
}

// KafkaConfig represents Kafka configuration
type KafkaConfig struct {
	Brokers string `mapstructure:"brokers"`
	Topic   string `mapstructure:"topic"`
}

// RateLimitConfig represents rate limiting configuration
type RateLimitConfig struct {
	Enabled   bool `mapstructure:"enabled"`
	RPS       int  `mapstructure:"rps"`         // Requests per second
	Burst     int  `mapstructure:"burst"`       // Burst size
	PerSource bool `mapstructure:"per_source"` // Apply rate limit per source
}

// BatchingConfig represents event batching configuration
type BatchingConfig struct {
	Enabled       bool          `mapstructure:"enabled"`
	MaxSize       int           `mapstructure:"max_size"`
	MaxInterval   string        `mapstructure:"max_interval"`
	WorkerCount   int           `mapstructure:"worker_count"`
	QueueCapacity int           `mapstructure:"queue_capacity"`
}

// Load loads the configuration from file
func Load(configPath string) (*Config, error) {
	v := viper.New()

	// Set default values
	v.SetDefault("server.host", "0.0.0.0")
	v.SetDefault("server.port", 8080)
	v.SetDefault("kafka.brokers", "localhost:9092")
	v.SetDefault("kafka.topic", "events")
	v.SetDefault("rate_limit.enabled", true)
	v.SetDefault("rate_limit.rps", 5000)
	v.SetDefault("rate_limit.burst", 1000)
	v.SetDefault("rate_limit.per_source", true)
	v.SetDefault("batching.enabled", true)
	v.SetDefault("batching.max_size", 100)
	v.SetDefault("batching.max_interval", "1s")
	v.SetDefault("batching.worker_count", 5)
	v.SetDefault("batching.queue_capacity", 10000)
	v.SetDefault("log_level", "info")

	// Load configuration from file
	v.SetConfigFile(configPath)
	if err := v.ReadInConfig(); err != nil {
		return nil, err
	}

	// Load configuration from environment variables
	v.SetEnvPrefix("GATEWAY")
	v.AutomaticEnv()

	// Parse configuration
	var config Config
	if err := v.Unmarshal(&config); err != nil {
		return nil, err
	}

	return &config, nil
}
