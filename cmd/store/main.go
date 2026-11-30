package main

import (
	"log"
	"net/http"

	"haystack/internal/cache"
	"haystack/internal/config"
	"haystack/internal/store"
)

func main() {
	cfg := config.Load()

	redisClient, err := cache.NewRedisClient(cfg.RedisAddr)
	if err != nil {
		log.Fatalf("store redis init: %v", err)
	}
	defer redisClient.Close()

	volumes, err := store.NewVolumeManager(cfg.DataDir)
	if err != nil {
		log.Fatalf("store volume init: %v", err)
	}

	mux := http.NewServeMux()
	handler := store.NewHandler(volumes, redisClient, cfg.CacheTTL)
	handler.RegisterRoutes(mux)

	addr := ":" + cfg.StorePort
	log.Printf("Photo Store service listening on %s (data_dir=%s)", addr, cfg.DataDir)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("store server error: %v", err)
	}
}
