package mapreduce

import (
	"log/slog"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type Master struct {
	mu         sync.Mutex
	nReduce    int
	nextTaskID int

	tasks    map[int]*Task // All tasks indexed by their ID
	pending  []int         // Task IDs waiting to be assigned
	running  map[int]int64 // Task ID -> start time for running tasks
	finished []int         // Task IDs that have completed
}

func (m *Master) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Check if any map tasks are still in progress
	mapsInProgress := m.hasTasksOfType(MapTask)

	// Find the next available task to assign
	var taskToAssign *Task
	var taskIndex int = -1

	for i, taskID := range m.pending {
		task := m.tasks[taskID]
		// Only assign reduce tasks if all map tasks are complete
		if task.Type == ReduceTask && mapsInProgress {
			continue
		}
		taskToAssign = task
		taskIndex = i
		break
	}

	if taskToAssign == nil {
		reply.Type = NoTask
		return nil
	}

	// Remove from pending queue
	m.pending = append(m.pending[:taskIndex], m.pending[taskIndex+1:]...)

	// Mark as running
	now := time.Now().UnixNano()
	m.running[taskToAssign.ID] = now
	taskToAssign.MarkRunning(now)

	// Populate reply
	reply.Type = taskToAssign.Type
	reply.TaskID = taskToAssign.ID
	reply.NReduce = m.nReduce

	if taskToAssign.Type == MapTask {
		reply.Input = taskToAssign.Input
		reply.Partition = 0
		slog.Debug("assigned map task", "input", taskToAssign.Input, "taskID", taskToAssign.ID)
	} else {
		reply.Input = ""
		reply.Partition = taskToAssign.Partition
		slog.Debug("assigned reduce task", "partition", taskToAssign.Partition, "taskID", taskToAssign.ID)
	}

	return nil
}

// hasTasksOfType returns true if there are any pending or running tasks of the given type.
func (m *Master) hasTasksOfType(taskType TaskType) bool {
	// Check pending tasks
	for _, taskID := range m.pending {
		if m.tasks[taskID].Type == taskType {
			return true
		}
	}
	// Check running tasks
	for taskID := range m.running {
		if m.tasks[taskID].Type == taskType {
			return true
		}
	}
	return false
}

func (m *Master) FinishedTask(args *FinishedTaskArgs, reply *FinishedTaskReply) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	taskID := args.TaskID

	// Check if task is in running state
	if _, exists := m.running[taskID]; !exists {
		// Task not running (might have been cancelled/timed out)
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
	} else {
		slog.Debug("reduce task completed", "partition", task.Partition, "taskID", taskID, "output", args.Output)
	}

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

			// Move task back to pending for retry
			m.pending = append(m.pending, taskID)
			delete(m.running, taskID)
			task.MarkPending()
		}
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
	m := Master{
		nReduce:  nReduce,
		tasks:    make(map[int]*Task),
		pending:  []int{},
		running:  make(map[int]int64),
		finished: []int{},
	}

	taskID := 0

	// Create map tasks for each input file
	for _, file := range files {
		task := NewMapTask(taskID, file)
		m.tasks[taskID] = task
		m.pending = append(m.pending, taskID)
		taskID++
	}

	// Create reduce tasks for each partition
	for partition := 0; partition < nReduce; partition++ {
		task := NewReduceTask(taskID, partition)
		m.tasks[taskID] = task
		m.pending = append(m.pending, taskID)
		taskID++
	}

	m.nextTaskID = taskID

	m.server()
	return &m
}
