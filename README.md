# MapReduce

A fault-tolerant MapReduce implementation in Go, featuring a master/worker architecture with hybrid locking for high-performance task distribution.

## Overview

This project implements the MapReduce programming model for processing large datasets across multiple worker processes. The system automatically handles work distribution, fault tolerance through task timeouts/retries, and coordinates the two-phase computation (map and reduce).

**Important**: This implementation uses a shared local filesystem rather than a distributed filesystem (like GFS or HDFS). Therefore, **all processes (master and workers) must run on the same machine** to access input files and intermediate data.

## Architecture

### Components

#### Master (`src/mapreduce/master.go`)

The master coordinates the entire MapReduce job:

- **Task Management**: Creates and assigns map/reduce tasks to workers
- **Fault Tolerance**: Monitors task execution and reschedules timed-out tasks (10s timeout)
- **Phase Coordination**: Ensures all map tasks complete before starting reduce tasks
- **RPC Server**: Listens on Unix domain socket for worker requests

Key data structures:
```go
type Master struct {
    tasks   map[int]*Task  // All tasks indexed by ID
    pending chan int       // Lock-free task queue (buffered channel)
    running map[int]int64  // Running tasks with start timestamps
    finished []int         // Completed tasks

    // Phase tracking
    nMapTotal       int
    nMapCompleted   int
    reduceTaskIDs   []int
    mapsInProgress  atomic.Bool  // Fast lock-free phase check
}
```

#### Worker (`src/mapreduce/worker.go`)

Workers execute map and reduce tasks:

1. **Request Task**: Call `Master.GetTask()` via RPC
2. **Execute**:
   - **Map**: Read input file, apply map function, partition output by hash(key) % nReduce
   - **Reduce**: Read intermediate files for partition, sort by key, apply reduce function
3. **Report Completion**: Call `Master.FinishedTask()` via RPC
4. **Repeat**: Loop until master shuts down

#### Task Types (`src/mapreduce/task.go`)

```go
type Task struct {
    ID        int      // Unique identifier
    Type      TaskType // MapTask or ReduceTask
    Input     string   // For map: input file path
    Partition int      // For reduce: partition number
    StartTime int64    // Timestamp when assigned (0 if pending)
}
```

### Filesystem Architecture

Unlike the original MapReduce design (which used Google's distributed filesystem GFS), this implementation relies on a **shared local filesystem**:

- **Input files**: Read directly from local paths (e.g., `input/pg-*.txt`)
- **Intermediate files**: Written to local `output/` directory by map tasks
- **Final output**: Written to local `output/` directory by reduce tasks
- **Communication**: Unix domain sockets for RPC (local only)

**Implication**: All processes must run on the same physical machine with access to the same filesystem. Workers cannot run on separate machines unless using network filesystem (NFS/etc), which is not configured by default.

**Why this design?**
- Simplified implementation (no distributed storage layer)
- Suitable for testing and demonstration purposes
- Still achieves parallelism through multiple worker processes
- Could be extended to support distributed filesystems in the future

### Communication Flow

```
Worker                    Master
  |                         |
  |---- GetTask() --------->|
  |<--- Task Assignment ----|
  |                         |
  | (Execute Map/Reduce)    |
  |                         |
  |---- FinishedTask() ---->|
  |<--- Ack ----------------|
  |                         |
  |---- GetTask() --------->|
  ...
```

### File Naming Conventions

- **Intermediate files**: `output/mr-{mapTaskID}-{reducePartition}`
- **Final output**: `output/mr-out-{reducePartition}`
- **Temporary files**: `.tmp` suffix, atomically renamed on completion

### Hybrid Locking Strategy

The system uses a hybrid approach to minimize lock contention:

1. **Buffered Channel for Pending Tasks**
   - Lock-free task distribution using `select/default` pattern
   - Workers can retrieve tasks without blocking on mutex

2. **Atomic Variables for Phase Tracking**
   - `mapsInProgress atomic.Bool` for fast phase checks
   - No mutex required for common read operations

3. **Mutex for State Modifications**
   - Protects task state transitions (pending → running → finished)
   - Guards map completion counters

**Benefits**: Reduces contention during GetTask() (the most frequent operation), improving scalability under high worker concurrency.

## Project Structure

```
.
├── README.md
├── Makefile                    # Build configuration
├── go.mod                      # Go module definition
├── bin/
│   └── test-mr.sh             # Test runner script
├── src/
│   ├── apps/                  # Map/Reduce application functions
│   │   ├── wc.go             # Word count
│   │   ├── indexer.go        # Inverted index
│   │   ├── crash.go          # Crash simulation for testing
│   │   ├── nocrash.go        # Recovery testing
│   │   ├── mtiming.go        # Map timing test
│   │   └── rtiming.go        # Reduce timing test
│   ├── main/                  # Entry points
│   │   ├── master.go         # Master process
│   │   ├── worker.go         # Worker process
│   │   └── sequential.go     # Non-distributed reference implementation
│   └── mapreduce/             # Core library
│       ├── master.go          # Master coordination logic
│       ├── worker.go          # Worker execution logic
│       ├── task.go            # Task data structures
│       ├── rpc.go             # RPC definitions
│       ├── logging.go         # Logging configuration
│       └── common.go          # Shared constants
├── input/                     # Test input files (pg-*.txt)
├── output/                    # Generated output files
└── build/                     # Compiled binaries and plugins
```

## Building

### Prerequisites

- Go 1.19 or later
- Unix-like environment (macOS, Linux)

### Build All

```bash
make all
```

This compiles:
- Master and worker binaries
- Sequential reference implementation
- Application plugins (wc.so, indexer.so, etc.)

### Clean Build

```bash
make clean
make all
```

## Running

### Sequential Mode (Non-distributed)

Run MapReduce in a single process for testing:

```bash
./build/sequential ./build/wc.so input/pg-*.txt
```

### Distributed Mode

**Note**: All processes must run on the same machine (see Filesystem Architecture section).

1. **Start the master**:
```bash
./build/master input/pg-*.txt
```

2. **Start workers** (in separate terminals on the same machine):
```bash
./build/worker ./build/wc.so
./build/worker ./build/wc.so
./build/worker ./build/wc.so
```

The workers will connect to the master via Unix domain socket and process tasks in parallel.

3. **Check output**:
```bash
cat output/mr-out-* | sort
```

### With Debug Logging

```bash
LOG_LEVEL=debug ./build/master input/pg-*.txt
LOG_LEVEL=debug ./build/worker ./build/wc.so
```

Supported levels: `debug`, `info` (default), `warn`, `error`

## Testing

### Run All Tests

```bash
./bin/test-mr.sh all
```

### Run Individual Tests

```bash
./bin/test-mr.sh wc              # Word count
./bin/test-mr.sh indexer         # Inverted index
./bin/test-mr.sh map_parallelism # Map parallelism
./bin/test-mr.sh reduce_parallelism # Reduce parallelism
./bin/test-mr.sh crash           # Fault tolerance
```

### Test Suite

1. **Word Count (`wc`)**: Basic functionality test
   - Maps words to counts
   - Reduces to total counts per word
   - Validates output against sequential implementation

2. **Indexer (`indexer`)**: Inverted index test
   - Maps documents to word occurrences
   - Reduces to word → document list
   - Tests key grouping and sorting

3. **Map Parallelism (`map_parallelism`)**: Concurrent map execution
   - Verifies multiple map tasks run in parallel
   - Checks for correct partitioning

4. **Reduce Parallelism (`reduce_parallelism`)**: Concurrent reduce execution
   - Verifies multiple reduce tasks run in parallel
   - Validates phase coordination (maps before reduces)

5. **Crash Test (`crash`)**: Fault tolerance
   - Simulates worker crashes during execution
   - Verifies task rescheduling and retry logic
   - Tests timeout mechanisms (10s threshold)

## Design Decisions

### 1. Channel-Based Task Queue

**Rationale**: Using a buffered channel for pending tasks eliminates the need to hold a mutex while workers retrieve tasks, significantly reducing contention.

**Trade-off**: Cannot iterate over pending tasks, but this is acceptable since we only need to enqueue/dequeue operations.

### 2. Delayed Reduce Task Enqueueing

**Rationale**: Reduce tasks are created but not added to the pending queue until all map tasks complete. This prevents reduce tasks from cycling through the queue unnecessarily.

**Implementation**: Master tracks `nMapCompleted` and enqueues all reduce tasks when `nMapCompleted == nMapTotal`.

### 3. 10-Second Task Timeout

**Rationale**: Balances responsiveness to failures with patience for legitimately slow tasks.

**Mechanism**: `Done()` method periodically checks running tasks and re-enqueues tasks exceeding the timeout threshold.

### 4. Atomic File Writes

**Rationale**: Write to `.tmp` files and atomically rename to prevent partial file reads by reduce tasks.

**Pattern**:
```go
tmpfile, _ := os.Create("output/mr-0-1.tmp")
// ... write data ...
os.Rename("output/mr-0-1.tmp", "output/mr-0-1")
```

### 5. Hash-Based Partitioning

**Rationale**: `ihash(key) % nReduce` ensures deterministic assignment of keys to reduce partitions, enabling parallel reduce execution.

### 6. Local Filesystem (No Distributed Storage)

**Rationale**: Simplifies implementation by avoiding the complexity of distributed filesystem coordination.

**Trade-off**: All processes must run on the same machine, limiting true distributed processing. This is acceptable for:
- Educational purposes and demonstration
- Testing MapReduce algorithms locally
- Scenarios where network filesystem (NFS) is available

**Alternative**: Could be extended to support distributed filesystems (HDFS, S3, etc.) by abstracting file I/O operations behind an interface.

## Performance Characteristics

- **Scalability**: O(1) task retrieval via channels (vs O(1) with lock contention in slice-based approach)
- **Fault Tolerance**: Automatic retry on timeout with no manual intervention required
- **Parallelism**: Workers independently execute map and reduce tasks concurrently
- **Lock Contention**: Minimized through hybrid locking strategy

## Logging

The system uses structured logging (slog) with configurable levels:

```bash
LOG_LEVEL=debug  # Detailed task assignment and completion logs
LOG_LEVEL=info   # High-level progress (default)
LOG_LEVEL=warn   # Warnings (e.g., task timeouts)
LOG_LEVEL=error  # Errors only (e.g., RPC failures)
```

## Future Enhancements

- **Distributed filesystem support** (e.g., HDFS, S3, or network filesystem layer)
  - Would enable workers to run on separate machines
  - Master could coordinate across a cluster of machines
  - Requires network-based file access and location awareness
- Support for TCP networking (currently Unix domain sockets only)
- Configurable timeout thresholds
- Task priority scheduling
- Dynamic worker registration/deregistration
- Metrics and monitoring endpoints
- Disk-based intermediate storage for large datasets

## References

- Original MapReduce paper: Dean and Ghemawat, OSDI 2004
- Go concurrency patterns: https://go.dev/blog/pipelines
