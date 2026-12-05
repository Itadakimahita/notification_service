package config

import "github.com/caarlos0/env/v11"

type Base struct {
	ServiceName  string `env:"SERVICE_NAME"`
	LogLevel     string `env:"LOG_LEVEL" envDefault:"info"`
	AdminAddr    string `env:"ADMIN_ADDR"`
	OTLPEndpoint string `env:"OTEL_EXPORTER_OTLP_ENDPOINT"`
}

type Kafka struct {
	Brokers []string `env:"KAFKA_BROKERS" envSeparator:"," envDefault:"localhost:9092,localhost:9094,localhost:9096"`
}

type Dynamo struct {
	Endpoint    string `env:"DYNAMO_ENDPOINT"`
	Region      string `env:"AWS_REGION" envDefault:"us-east-1"`
	TablePrefix string `env:"DYNAMO_TABLE_PREFIX" envDefault:"notif_"`
}

type Redis struct {
	Addr string `env:"REDIS_ADDR" envDefault:"localhost:6380"`
}

type S3 struct {
	Endpoint string `env:"S3_ENDPOINT"`
	Bucket   string `env:"S3_BUCKET" envDefault:"notif-campaigns"`
}

// Load parses environment variables into a new T.
func Load[T any]() (T, error) {
	var c T
	err := env.Parse(&c)
	return c, err
}

type CacheRedis struct {
	CacheAddr string `env:"CACHE_REDIS_ADDR" envDefault:"localhost:6381"`
}

type Scylla struct {
	Hosts            []string `env:"SCYLLA_HOSTS" envSeparator:"," envDefault:"localhost:9042"`
	Keyspace         string   `env:"SCYLLA_KEYSPACE" envDefault:"notif_live"`
	DisableDiscovery bool     `env:"SCYLLA_DISABLE_DISCOVERY"`
}
