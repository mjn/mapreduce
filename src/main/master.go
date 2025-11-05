package main

import (
	"fmt"
	"os"
	"time"

	mr "github.com/mjn/mapreduce/src/mapreduce"
)

func main() {
	// Configure logging level based on LOG_LEVEL environment variable
	mr.ConfigureLogging()

	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: master inputfiles...\n")
		os.Exit(1)
	}

	m := mr.MakeMaster(os.Args[1:], 10)
	for m.Done() == false {
		time.Sleep(time.Second)
	}

	time.Sleep(time.Second)
}

