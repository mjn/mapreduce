package mapreduce

// Task represents a unit of work in the MapReduce system.
// Both map and reduce tasks are represented using this structure.
type Task struct {
	ID        int      // Unique task ID assigned by master
	Type      TaskType // MapTask or ReduceTask
	Input     string   // For map tasks: input filename; for reduce: empty
	Partition int      // For reduce tasks: partition number; for map: 0
	StartTime int64    // Unix timestamp when task was assigned (0 if not running)
}

// NewMapTask creates a new map task.
func NewMapTask(id int, inputFile string) *Task {
	return &Task{
		ID:        id,
		Type:      MapTask,
		Input:     inputFile,
		Partition: 0,
		StartTime: 0,
	}
}

// NewReduceTask creates a new reduce task.
func NewReduceTask(id int, partition int) *Task {
	return &Task{
		ID:        id,
		Type:      ReduceTask,
		Input:     "",
		Partition: partition,
		StartTime: 0,
	}
}

// IsRunning returns true if the task has been assigned to a worker.
func (t *Task) IsRunning() bool {
	return t.StartTime != 0
}

// MarkRunning marks the task as running with the given start time.
func (t *Task) MarkRunning(startTime int64) {
	t.StartTime = startTime
}

// MarkPending marks the task as pending (not running).
func (t *Task) MarkPending() {
	t.StartTime = 0
}
