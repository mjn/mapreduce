package mapreduce

type TaskType int

const (
	NoTask TaskType = iota
	MapTask
	ReduceTask
)

var taskName = map[TaskType]string{
	NoTask:     "none",
	MapTask:    "map",
	ReduceTask: "reduce",
}

func (tt TaskType) String() string {
	return taskName[tt]
}
