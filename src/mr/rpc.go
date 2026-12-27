package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

// Type of task: Map or Reduce.
type Path string

type Task interface{ is_task() }

type MapTask struct {
	InFile   Path
	OutFiles map[int]Path
	Number   int
}

func (MapTask) is_task() {}

type ReduceTask struct {
	InFiles []Path
	Number  int
}

func (ReduceTask) is_task() {}

type ExitTask struct{}

func (ExitTask) is_task() {}

type WaitTask struct{}

func (WaitTask) is_task() {}

// Result of a task
type TaskResult struct {
	T Task
}

// Request for a new task, which can optionally
// contain the result of a previous task.
type TaskRequest struct {
	Result *TaskResult
}

// Message to assign a task to a worker.
type DoTask struct {
	T       Task
	NReduce int
}
