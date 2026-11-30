package main

import (
	"database/sql"
	"log"
	"net/http"

	_ "github.com/go-sql-driver/mysql"

	"haystack/internal/cache"
	"haystack/internal/config"
	"haystack/internal/directory"
)

func main() {
	cfg := config.Load()

	db, err := sql.Open("mysql", cfg.MySQLDSN)
	if err != nil {
		log.Fatalf("mysql open: %v", err)
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		log.Fatalf("mysql ping: %v", err)
	}

	redisClient, err := cache.NewRedisClient(cfg.RedisAddr)
	if err != nil {
		log.Fatalf("directory redis init: %v", err)
	}
	defer redisClient.Close()

	repo := directory.NewRepo(db)
	svc := directory.NewService(repo, redisClient, cfg.CacheTTL)
	handler := directory.NewHandler(svc)

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	addr := ":" + cfg.DirPort
	log.Printf("Directory service listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("directory server error: %v", err)
	}
}
