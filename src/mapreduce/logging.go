package mapreduce

import (
	"log/slog"
	"os"
	"strings"
)

// ConfigureLogging sets up the default logger based on the LOG_LEVEL environment variable.
// Valid log levels: debug, info, warn/warning, error
// Default level is info if LOG_LEVEL is not set or invalid.
func ConfigureLogging() {
	logLevel := os.Getenv("LOG_LEVEL")
	var level slog.Level

	switch strings.ToLower(logLevel) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{
		Level: level,
	}
	handler := slog.NewTextHandler(os.Stderr, opts)
	logger := slog.New(handler)
	slog.SetDefault(logger)
}
