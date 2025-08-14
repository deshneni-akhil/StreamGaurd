package config

import (
	"github.com/spf13/viper"
)

// Config represents the configuration for the processor service
type Config struct {
	Kafka         KafkaConfig         `mapstructure:"kafka"`
	Cassandra     CassandraConfig     `mapstructure:"cassandra"`
	Elasticsearch ElasticsearchConfig `mapstructure:"elasticsearch"`
	Processing    ProcessingConfig    `mapstructure:"processing"`
	Metrics       MetricsConfig       `mapstructure:"metrics"`
	LogLevel      string             `mapstructure:"log_level"`
}

// KafkaConfig represents Kafka configuration
type KafkaConfig struct {
	Brokers       string `mapstructure:"brokers"`
	Topic         string `mapstructure:"topic"`
	ConsumerGroup string `mapstructure:"consumer_group"`
}

// CassandraConfig represents Cassandra configuration
type CassandraConfig struct {
	Hosts    string `mapstructure:"hosts"`
	Keyspace string `mapstructure:"keyspace"`
}

// ElasticsearchConfig represents Elasticsearch configuration
type ElasticsearchConfig struct {
	Addresses   string `mapstructure:"addresses"`
	IndexPrefix string `mapstructure:"index_prefix"`
}

// ProcessingConfig represents event processing configuration
type ProcessingConfig struct {
	BatchSize       int    `mapstructure:"batch_size"`
	WorkerCount     int    `mapstructure:"worker_count"`
	CommitInterval  string `mapstructure:"commit_interval"`
	MaxRetries      int    `mapstructure:"max_retries"`
	RetryDelay      string `mapstructure:"retry_delay"`
}

// MetricsConfig represents metrics configuration
type MetricsConfig struct {
	Address string `mapstructure:"address"`
}

// Load loads the configuration from file
func Load(configPath string) (*Config, error) {
	v := viper.New()

	// Set default values
	v.SetDefault("kafka.brokers", "localhost:9092")
	v.SetDefault("kafka.topic", "events")
	v.SetDefault("kafka.consumer_group", "event-processor")
	v.SetDefault("cassandra.hosts", "localhost")
	v.SetDefault("cassandra.keyspace", "events")
	v.SetDefault("elasticsearch.addresses", "http://localhost:9200")
	v.SetDefault("elasticsearch.index_prefix", "events")
	v.SetDefault("processing.batch_size", 100)
	v.SetDefault("processing.worker_count", 5)
	v.SetDefault("processing.commit_interval", "5s")
	v.SetDefault("processing.max_retries", 3)
	v.SetDefault("processing.retry_delay", "1s")
	v.SetDefault("metrics.address", ":9090")
	v.SetDefault("log_level", "info")

	// Load configuration from file
	v.SetConfigFile(configPath)
	if err := v.ReadInConfig(); err != nil {
		return nil, err
	}

	// Load configuration from environment variables
	v.SetEnvPrefix("PROCESSOR")
	v.AutomaticEnv()

	// Parse configuration
	var config Config
	if err := v.Unmarshal(&config); err != nil {
		return nil, err
	}

	return &config, nil
}
