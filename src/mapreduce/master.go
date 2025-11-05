package mapreduce

import (
	"log/slog"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type Master struct {
	mu         sync.Mutex
	nReduce    int
	nextTaskID int

	tasks   map[int]*Task // All tasks indexed by their ID
	pending chan int      // Channel of task IDs waiting to be assigned (lock-free)
	running map[int]int64 // Task ID -> start time for running tasks
	finished []int        // Task IDs that have completed

	// Phase tracking
	nMapTotal       int        // Total number of map tasks
	nMapCompleted   int        // Number of map tasks completed
	reduceTaskIDs   []int      // Reduce task IDs to enqueue after maps complete
	mapsInProgress  atomic.Bool // True if any map tasks are pending or running
}

func (m *Master) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	// Try to get a task from the pending channel (non-blocking)
	select {
	case taskID := <-m.pending:
		// Got a task from channel, assign it
		m.mu.Lock()
		task := m.tasks[taskID]

		// Mark as running
		now := time.Now().UnixNano()
		m.running[taskID] = now
		task.MarkRunning(now)

		m.mu.Unlock()

		// Populate reply (no lock needed for read-only task fields)
		reply.Type = task.Type
		reply.TaskID = task.ID
		reply.NReduce = m.nReduce

		if task.Type == MapTask {
			reply.Input = task.Input
			reply.Partition = 0
			slog.Debug("assigned map task", "input", task.Input, "taskID", task.ID)
		} else {
			reply.Input = ""
			reply.Partition = task.Partition
			slog.Debug("assigned reduce task", "partition", task.Partition, "taskID", task.ID)
		}

		return nil

	default:
		// No tasks available in channel
		reply.Type = NoTask
		return nil
	}
}


func (m *Master) FinishedTask(args *FinishedTaskArgs, reply *FinishedTaskReply) error {
	m.mu.Lock()

	taskID := args.TaskID

	// Check if task is in running state
	if _, exists := m.running[taskID]; !exists {
		// Task not running (might have been cancelled/timed out)
		m.mu.Unlock()
		return nil
	}

	// Move task from running to finished
	delete(m.running, taskID)
	m.finished = append(m.finished, taskID)

	// Get task and mark as not running
	task := m.tasks[taskID]
	task.MarkPending()

	// Log completion
	if task.Type == MapTask {
		slog.Debug("map task completed", "input", task.Input, "taskID", taskID)
		m.nMapCompleted++

		// If all map tasks are complete and reduce tasks haven't been enqueued yet, enqueue them
		if m.nMapCompleted == m.nMapTotal && m.mapsInProgress.Load() {
			slog.Debug("all map tasks completed, enqueueing reduce tasks", "count", len(m.reduceTaskIDs))
			m.mapsInProgress.Store(false)
			m.mu.Unlock()

			// Enqueue reduce tasks outside the lock
			for _, reduceTaskID := range m.reduceTaskIDs {
				m.pending <- reduceTaskID
			}
			return nil
		}
	} else {
		slog.Debug("reduce task completed", "partition", task.Partition, "taskID", taskID, "output", args.Output)
	}

	m.mu.Unlock()
	return nil
}

func (m *Master) server() {
	rpc.Register(m)
	rpc.HandleHTTP()
	sockname := masterSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		slog.Error("failed to listen on socket", "error", e, "socket", sockname)
		os.Exit(1)
	}
	go http.Serve(l, nil)
}

// checkTaskTimeouts checks for tasks that have been running for more than
// the timeout duration and moves them back to pending for retry.
// Must be called with m.mu held.
func (m *Master) checkTaskTimeouts(now int64, timeout time.Duration) {
	timedOutTasks := []int{}

	for taskID, startTime := range m.running {
		elapsed := time.Duration(now - startTime)
		if elapsed > timeout {
			task := m.tasks[taskID]

			// Log appropriate message based on task type
			if task.Type == MapTask {
				slog.Warn("long running map task being cancelled",
					"task", task.Input, "elapsed", elapsed, "taskID", taskID)
			} else {
				slog.Warn("long running reduce task being cancelled",
					"partition", task.Partition, "elapsed", elapsed, "taskID", taskID)
			}

			// Remove from running and mark for re-enqueue
			delete(m.running, taskID)
			task.MarkPending()
			timedOutTasks = append(timedOutTasks, taskID)
		}
	}

	// Re-enqueue timed out tasks to the channel (must be done outside m.mu lock)
	// We'll temporarily release the lock for this
	if len(timedOutTasks) > 0 {
		m.mu.Unlock()
		for _, taskID := range timedOutTasks {
			m.pending <- taskID
		}
		m.mu.Lock()
	}
}

// main/mrmaster.go calls Done() periodically to find out
// if the entire job has finished.
func (m *Master) Done() bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	const taskTimeout = 10 * time.Second
	now := time.Now().UnixNano()

	// Check for and reschedule timed-out tasks
	m.checkTaskTimeouts(now, taskTimeout)

	// Job is done when all tasks are complete
	return len(m.pending) == 0 && len(m.running) == 0
}

func MakeMaster(files []string, nReduce int) *Master {
	totalTasks := len(files) + nReduce

	m := Master{
		nReduce:       nReduce,
		tasks:         make(map[int]*Task),
		pending:       make(chan int, totalTasks),
		running:       make(map[int]int64),
		finished:      []int{},
		nMapTotal:     len(files),
		nMapCompleted: 0,
		reduceTaskIDs: []int{},
	}

	// Initially true since we have map tasks
	m.mapsInProgress.Store(true)

	taskID := 0

	// Create and enqueue map tasks
	for _, file := range files {
		task := NewMapTask(taskID, file)
		m.tasks[taskID] = task
		m.pending <- taskID
		taskID++
	}

	// Create reduce tasks but don't enqueue them yet
	// They will be enqueued when all map tasks complete
	for partition := 0; partition < nReduce; partition++ {
		task := NewReduceTask(taskID, partition)
		m.tasks[taskID] = task
		m.reduceTaskIDs = append(m.reduceTaskIDs, taskID)
		taskID++
	}

	m.nextTaskID = taskID

	m.server()
	return &m
}
