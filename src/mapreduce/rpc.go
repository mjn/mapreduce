package mapreduce

import "os"
import "strconv"

type GetTaskArgs struct{}

type GetTaskReply struct {
	Type      TaskType
	Input     string
	TaskID    int
	Partition int // For reduce tasks: which partition to process
	NReduce   int
}

type FinishedTaskArgs struct {
	Type   TaskType
	TaskID int
	Input  string
	Output string
}

type FinishedTaskReply struct{}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the master.
func masterSock() string {
	s := "/var/tmp/sock-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
