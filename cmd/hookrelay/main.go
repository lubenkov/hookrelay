package main

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/lubenkov/hookrelay/internal/config"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config: %v\n", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(logger)
	logger.Info("hookrelay starting", "http_addr", cfg.HTTPAddr, "workers", cfg.Workers)
}
