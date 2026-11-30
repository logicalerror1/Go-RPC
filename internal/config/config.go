package config

import (
	"os"
	"time"
)

// Config holds runtime configuration for both Directory and Store services.
type Config struct {
	DirPort   string
	StorePort string
	MySQLDSN  string
	RedisAddr string
	DataDir   string
	CacheTTL  time.Duration
}

// Load reads configuration from environment variables with Laragon defaults.
func Load() Config {
	ttl, err := time.ParseDuration(getEnv("CACHE_TTL", "10m"))
	if err != nil {
		ttl = 10 * time.Minute
	}

	return Config{
		DirPort:   getEnv("DIR_PORT", "8081"),
		StorePort: getEnv("STORE_PORT", "8082"),
		MySQLDSN:  getEnv("MYSQL_DSN", "root:@tcp(127.0.0.1:3306)/haystack?parseTime=true"),
		RedisAddr: getEnv("REDIS_ADDR", "127.0.0.1:6379"),
		DataDir:   getEnv("DATA_DIR", "./data"),
		CacheTTL:  ttl,
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
