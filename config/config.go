// Package config loads all environment/file-based configuration for ShopFlow.
// Uses Viper so values can come from config.yaml OR environment variables.
package config

import (
	"strings"

	"github.com/spf13/viper"
)

type Config struct {
	Server    ServerConfig
	Postgres  PostgresConfig
	Redis     RedisConfig
	Mongo     MongoConfig
	Kafka     KafkaConfig
	RabbitMQ  RabbitMQConfig
	GRPC      GRPCConfig
	JWT       JWTConfig
}

type ServerConfig struct {
	Port         string `mapstructure:"port"`
	ReadTimeout  int    `mapstructure:"read_timeout"`
	WriteTimeout int    `mapstructure:"write_timeout"`
}

type PostgresConfig struct {
	DSN          string `mapstructure:"dsn"`
	MaxOpenConns int    `mapstructure:"max_open_conns"`
	MaxIdleConns int    `mapstructure:"max_idle_conns"`
}

type RedisConfig struct {
	Addr     string `mapstructure:"addr"`
	Password string `mapstructure:"password"`
	DB       int    `mapstructure:"db"`
}

type MongoConfig struct {
	URI      string `mapstructure:"uri"`
	Database string `mapstructure:"database"`
}

type KafkaConfig struct {
	Brokers       []string `mapstructure:"brokers"`
	OrderTopic    string   `mapstructure:"order_topic"`
	ConsumerGroup string   `mapstructure:"consumer_group"`
}

type RabbitMQConfig struct {
	URL              string `mapstructure:"url"`
	NotificationQueue string `mapstructure:"notification_queue"`
	DeadLetterQueue  string `mapstructure:"dead_letter_queue"`
}

type GRPCConfig struct {
	OrderServiceAddr string `mapstructure:"order_service_addr"`
	Port             string `mapstructure:"port"`
}

type JWTConfig struct {
	Secret     string `mapstructure:"secret"`
	ExpiryHours int   `mapstructure:"expiry_hours"`
}

// Load reads config.yaml from the project root, then overlays any
// SHOPFLOW_* environment variables (e.g. SHOPFLOW_POSTGRES_DSN).
func Load() (*Config, error) {
	v := viper.New()
	v.SetConfigName("config")
	v.SetConfigType("yaml")
	v.AddConfigPath(".")
	v.AddConfigPath("./config")

	// Allow env overrides: SHOPFLOW_POSTGRES_DSN → postgres.dsn
	v.SetEnvPrefix("SHOPFLOW")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	// Defaults — used when running locally without a full config file.
	v.SetDefault("server.port", "8080")
	v.SetDefault("server.read_timeout", 10)
	v.SetDefault("server.write_timeout", 10)
	v.SetDefault("postgres.dsn", "postgres://shopflow:shopflow@localhost:5432/shopflow?sslmode=disable")
	v.SetDefault("postgres.max_open_conns", 25)
	v.SetDefault("postgres.max_idle_conns", 5)
	v.SetDefault("redis.addr", "localhost:6379")
	v.SetDefault("redis.db", 0)
	v.SetDefault("mongo.uri", "mongodb://localhost:27017")
	v.SetDefault("mongo.database", "shopflow")
	v.SetDefault("kafka.brokers", []string{"localhost:9092"})
	v.SetDefault("kafka.order_topic", "orders")
	v.SetDefault("kafka.consumer_group", "shopflow-workers")
	v.SetDefault("rabbitmq.url", "amqp://guest:guest@localhost:5672/")
	v.SetDefault("rabbitmq.notification_queue", "notifications")
	v.SetDefault("rabbitmq.dead_letter_queue", "notifications.dlq")
	v.SetDefault("grpc.order_service_addr", "localhost:50051")
	v.SetDefault("grpc.port", "50051")
	v.SetDefault("jwt.secret", "change-me-in-production")
	v.SetDefault("jwt.expiry_hours", 24)

	_ = v.ReadInConfig() // not fatal — defaults + env vars are enough for dev

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}
