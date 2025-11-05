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
	mu                  sync.Mutex
	nReduce             int
	nextTaskID          int
	pendingMapTasks     []string
	runningMapTasks     map[string]int64
	finishedMapTasks    []string
	pendingReduceTasks  []int
	runningReduceTasks  map[int]int64
	finishedReduceTasks []int
}

func (m *Master) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// First, try to hand out map tasks
	if len(m.pendingMapTasks) > 0 {
		task := m.pendingMapTasks[0]
		m.pendingMapTasks = m.pendingMapTasks[1:]
		m.runningMapTasks[task] = time.Now().UnixNano()

		taskID := m.nextTaskID
		m.nextTaskID++

		reply.Type = MapTask
		reply.Input = task
		reply.TaskID = taskID
		reply.NReduce = m.nReduce

		slog.Debug("assigned map task", "input", task, "taskID", taskID)
		return nil
	}

	// If all map tasks are done (pending and running both empty), hand out reduce tasks
	if len(m.pendingMapTasks) == 0 && len(m.runningMapTasks) == 0 {
		if len(m.pendingReduceTasks) > 0 {
			reduceTaskNum := m.pendingReduceTasks[0]
			m.pendingReduceTasks = m.pendingReduceTasks[1:]
			m.runningReduceTasks[reduceTaskNum] = time.Now().UnixNano()

			reply.Type = ReduceTask
			reply.TaskID = reduceTaskNum
			reply.NReduce = m.nReduce

			slog.Debug("assigned reduce task", "taskID", reduceTaskNum)
			return nil
		}
	}

	// No tasks available
	reply.Type = NoTask
	return nil
}

func (m *Master) FinishedTask(args *FinishedTaskArgs, reply *FinishedTaskReply) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if args.Type == MapTask {
		// Remove the task from running map tasks if it exists
		delete(m.runningMapTasks, args.Input)
		m.finishedMapTasks = append(m.finishedMapTasks, args.Input)
		slog.Debug("map task completed", "input", args.Input, "taskID", args.TaskID)
	} else if args.Type == ReduceTask {
		// Remove the task from running reduce tasks if it exists
		if _, exists := m.runningReduceTasks[args.TaskID]; exists {
			delete(m.runningReduceTasks, args.TaskID)
			m.finishedReduceTasks = append(m.finishedReduceTasks, args.TaskID)
		}
		slog.Debug("reduce task completed", "taskID", args.TaskID, "output", args.Output)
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

// checkMapTaskTimeouts checks for map tasks that have been running for more than
// the timeout duration and moves them back to pending for retry.
// Must be called with m.mu held.
func (m *Master) checkMapTaskTimeouts(now int64, timeout time.Duration) {
	for task, startTime := range m.runningMapTasks {
		elapsed := time.Duration(now - startTime)
		if elapsed > timeout {
			slog.Warn("long running map task being cancelled", "task", task, "elapsed", elapsed)
			m.pendingMapTasks = append(m.pendingMapTasks, task)
			delete(m.runningMapTasks, task)
		}
	}
}

// checkReduceTaskTimeouts checks for reduce tasks that have been running for more than
// the timeout duration and moves them back to pending for retry.
// Must be called with m.mu held.
func (m *Master) checkReduceTaskTimeouts(now int64, timeout time.Duration) {
	for taskID, startTime := range m.runningReduceTasks {
		elapsed := time.Duration(now - startTime)
		if elapsed > timeout {
			slog.Warn("long running reduce task being cancelled", "taskID", taskID, "elapsed", elapsed)
			m.pendingReduceTasks = append(m.pendingReduceTasks, taskID)
			delete(m.runningReduceTasks, taskID)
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
	m.checkMapTaskTimeouts(now, taskTimeout)
	m.checkReduceTaskTimeouts(now, taskTimeout)

	// Job is done when all map and reduce tasks are complete
	allMapsDone := len(m.pendingMapTasks) == 0 && len(m.runningMapTasks) == 0
	allReducesDone := len(m.pendingReduceTasks) == 0 && len(m.runningReduceTasks) == 0

	return allMapsDone && allReducesDone
}

func MakeMaster(files []string, nReduce int) *Master {
	// Initialize pending reduce tasks (0 to nReduce-1)
	pendingReduceTasks := make([]int, nReduce)
	for i := 0; i < nReduce; i++ {
		pendingReduceTasks[i] = i
	}

	m := Master{
		nReduce:             nReduce,
		nextTaskID:          0,
		pendingMapTasks:     files,
		runningMapTasks:     make(map[string]int64),
		finishedMapTasks:    []string{},
		pendingReduceTasks:  pendingReduceTasks,
		runningReduceTasks:  make(map[int]int64),
		finishedReduceTasks: []int{},
	}

	m.server()
	return &m
}
