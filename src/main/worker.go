package main

//
// start a worker process, which is implemented
// in ../mr/worker.go. typically there will be
// multiple worker processes, talking to one master.
//
// go run mrworker.go wc.so
//
// Please do not change this file.
//

import (
	"fmt"
	"log/slog"
	"os"
	"plugin"
	"strings"

	mr "github.com/mjn/mapreduce/src/mapreduce"
)

func main() {
	// Configure logging level based on LOG_LEVEL environment variable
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

	if len(os.Args) != 2 {
		fmt.Fprintf(os.Stderr, "Usage: mrworker xxx.so\n")
		os.Exit(1)
	}

	mapf, reducef := loadPlugin(os.Args[1])

	mr.Worker(mapf, reducef)
}

//
// load the application Map and Reduce functions
// from a plugin file, e.g. ../mrapps/wc.so
//
func loadPlugin(filename string) (func(string, string) []mr.KeyValue, func(string, []string) string) {
	p, err := plugin.Open(filename)
	if err != nil {
		slog.Error("failed to load plugin", "error", err, "filename", filename)
		os.Exit(1)
	}
	xmapf, err := p.Lookup("Map")
	if err != nil {
		slog.Error("failed to find Map function in plugin", "error", err, "filename", filename)
		os.Exit(1)
	}
	mapf := xmapf.(func(string, string) []mr.KeyValue)
	xreducef, err := p.Lookup("Reduce")
	if err != nil {
		slog.Error("failed to find Reduce function in plugin", "error", err, "filename", filename)
		os.Exit(1)
	}
	reducef := xreducef.(func(string, []string) string)

	return mapf, reducef
}

