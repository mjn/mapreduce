package mapreduce

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// File naming utilities for MapReduce intermediate and output files

// intermediateFileName returns the filename for intermediate map output
func intermediateFileName(taskID, reducePartition int) string {
	return fmt.Sprintf("output/mr-%d-%d", taskID, reducePartition)
}

// tempIntermediateFileName returns the temporary filename for intermediate map output
func tempIntermediateFileName(taskID, reducePartition int) string {
	return fmt.Sprintf("output/mr-%d-%d.tmp", taskID, reducePartition)
}

// reduceOutputFileName returns the filename for final reduce output
func reduceOutputFileName(reduceTaskID int) string {
	return fmt.Sprintf("output/mr-out-%d", reduceTaskID)
}

// tempReduceOutputFileName returns the temporary filename for reduce output
func tempReduceOutputFileName(reduceTaskID int) string {
	return fmt.Sprintf("output/mr-out-%d.tmp", reduceTaskID)
}

// intermediateFilePattern returns the glob pattern for intermediate files for a reduce partition
func intermediateFilePattern(reducePartition int) string {
	return fmt.Sprintf("output/mr-*-%d", reducePartition)
}

func Worker(
	mapf func(string, string) []KeyValue,
	reducef func(string, []string) string,
) {
	for {
		task := GetTask()

		if task == nil {
			slog.Debug("no task available, waiting...")
			time.Sleep(1 * time.Second)
			continue
		}

		// Check if task is empty (Type == 0 means no task assigned)
		if task.Type == 0 {
			slog.Debug("no task available, waiting...")
			time.Sleep(1 * time.Second)
			continue
		}

		slog.Debug("got task", "type", task.Type, "input", task.Input, "taskID", task.TaskID)

		switch task.Type {
		case MapTask:
			executeMapTask(task, mapf)
		case ReduceTask:
			executeReduceTask(task, reducef)
		default:
			slog.Warn("unexpected task type")
		}
	}
}

func executeMapTask(task *GetTaskReply, mapf func(string, string) []KeyValue) {
	file, err := os.Open(task.Input)
	if err != nil {
		slog.Warn("cannot open file", "filename", task.Input, "error", err)
		return
	}
	defer file.Close()

	content, err := io.ReadAll(file)
	if err != nil {
		slog.Error("cannot read file", "filename", task.Input, "error", err)
		return
	}

	kva := mapf(task.Input, string(content))
	slog.Debug("map task finished", "key / values", len(kva))

	// Partition key-value pairs by reduce task number
	partitions := make([][]KeyValue, task.NReduce)
	for _, kv := range kva {
		partition := ihash(kv.Key) % task.NReduce
		partitions[partition] = append(partitions[partition], kv)
	}

	// Write each partition to a file
	for reduceTask := 0; reduceTask < task.NReduce; reduceTask++ {
		filename := intermediateFileName(task.TaskID, reduceTask)
		tempfile := tempIntermediateFileName(task.TaskID, reduceTask)

		// Write to temporary file
		tmpf, err := os.Create(tempfile)
		if err != nil {
			slog.Error("cannot create temp file", "filename", tempfile, "error", err)
			continue
		}

		enc := json.NewEncoder(tmpf)
		for _, kv := range partitions[reduceTask] {
			if err := enc.Encode(&kv); err != nil {
				slog.Error("cannot encode key-value", "error", err)
			}
		}
		tmpf.Close()

		// Rename temp file to final name
		if err := os.Rename(tempfile, filename); err != nil {
			slog.Error("cannot rename temp file", "from", tempfile, "to", filename, "error", err)
		}
	}

	FinishedTask(task.Type, task.TaskID, task.Input, "output")
}

func executeReduceTask(task *GetTaskReply, reducef func(string, []string) string) {
	// Read all intermediate files for this reduce partition
	pattern := intermediateFilePattern(task.Partition)
	files, err := filepath.Glob(pattern)
	if err != nil {
		slog.Error("cannot glob files", "pattern", pattern, "error", err)
		return
	}

	slog.Debug("reduce task reading files", "pattern", pattern, "count", len(files))

	// Read all key-value pairs from intermediate files
	intermediate := []KeyValue{}
	for _, filename := range files {
		file, err := os.Open(filename)
		if err != nil {
			slog.Error("cannot open intermediate file", "filename", filename, "error", err)
			continue
		}

		dec := json.NewDecoder(file)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			intermediate = append(intermediate, kv)
		}
		file.Close()
	}

	// Sort by key so we can group values
	sort.Slice(intermediate, func(i, j int) bool {
		return intermediate[i].Key < intermediate[j].Key
	})

	// Group values by key and call reduce function
	outputFilename := reduceOutputFileName(task.Partition)
	tempFilename := tempReduceOutputFileName(task.Partition)

	tmpf, err := os.Create(tempFilename)
	if err != nil {
		slog.Error("cannot create output file", "filename", tempFilename, "error", err)
		return
	}

	// Process each unique key
	i := 0
	for i < len(intermediate) {
		j := i + 1
		// Find all values for the same key
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}

		// Call reduce function
		output := reducef(intermediate[i].Key, values)
		fmt.Fprintf(tmpf, "%v %v\n", intermediate[i].Key, output)

		i = j
	}
	tmpf.Close()

	// Rename temp file to final name
	if err := os.Rename(tempFilename, outputFilename); err != nil {
		slog.Error("cannot rename output file", "from", tempFilename, "to", outputFilename, "error", err)
		return
	}

	slog.Debug("reduce task finished", "output", outputFilename)
	FinishedTask(task.Type, task.TaskID, task.Input, outputFilename)
}

func GetTask() *GetTaskReply {
	slog.Debug("called get task")
	args := GetTaskArgs{}
	reply := GetTaskReply{}

	if !call("Master.GetTask", &args, &reply) {
		return nil
	}

	return &reply
}

func FinishedTask(taskType TaskType, taskID int, input string, output string) *FinishedTaskReply {
	slog.Debug("called finish task", "type", taskType, "taskID", taskID, "output", output)
	args := FinishedTaskArgs{
		Type:   taskType,
		TaskID: taskID,
		Input:  input,
		Output: output,
	}
	reply := FinishedTaskReply{}

	if call("Master.FinishedTask", &args, &reply) {
		return nil
	}

	return &reply
}

func call(rpcname string, args interface{}, reply interface{}) bool {
	sockname := masterSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		slog.Error("failed to dial master", "error", err, "socket", sockname)
		os.Exit(1)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	slog.Error("rpc call failed", "method", rpcname, "error", err)
	return false
}
