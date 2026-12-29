package mr

import (
	"encoding/gob"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"slices"
	"sync"
	"time"
)

type WokerState interface {
	is_state()
}

type Idle struct{}

func (Idle) is_state() {}

type Working struct {
	InProgressTask Task
}

func (Working) is_state() {}

type Coordinator struct {
	// Your definitions here.
	map_tasks            []MapTask
	reduce_tasks         []ReduceTask
	map_tasks_running    []MapTask
	reduce_tasks_running []ReduceTask
	state_lock           sync.RWMutex
	nReduce              int
}

const taskTimeout = 10 * time.Second

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// Used by a worker to ask for a task
func (c *Coordinator) Ask(args *TaskRequest, reply *DoTask) error {
	if result := args.Result; result != nil {
		err := c.handle_result(result)
		if err != nil {
			fmt.Printf("Failed to handle result %v\n", err)
			return err
		}
	}
	task, err := c.assign_task()
	if err != nil {
		fmt.Printf("Failed to assign task %v\n", err)
		return err
	}
	*reply = *task
	return nil
}

// Handle the result of a task
func (c *Coordinator) handle_result(result *TaskResult) error {
	c.state_lock.Lock()
	defer c.state_lock.Unlock()

	if task, ok := result.T.(MapTask); ok {
		return c.handle_map_result(&task)
	}

	if task, ok := result.T.(ReduceTask); ok {
		return c.handle_reduce_result(&task)
	}

	return fmt.Errorf("cannot handle task type %v", result.T)
}

// Handle the result of a map task
func (c *Coordinator) handle_map_result(task *MapTask) error {
	map_idx := slices.IndexFunc(c.map_tasks_running, func(map_t MapTask) bool { return map_t.Number == task.Number })
	if map_idx < 0 {
		return nil // stale or duplicate result
	}
	c.map_tasks_running = slices.Delete(c.map_tasks_running, map_idx, map_idx+1)
	for red_n, path := range task.OutFiles {
		red_idx := slices.IndexFunc(c.reduce_tasks, func(red_t ReduceTask) bool { return red_t.Number == red_n })
		if red_idx >= 0 {
			c.reduce_tasks[red_idx].InFiles = append(c.reduce_tasks[red_idx].InFiles, path)
		} else {
			red_t := ReduceTask{InFiles: []Path{path}, Number: red_n}
			c.reduce_tasks = append(c.reduce_tasks, red_t)
		}
	}
	return nil
}

// Handle the result of a reduce task
func (c *Coordinator) handle_reduce_result(task *ReduceTask) error {
	red_idx := slices.IndexFunc(c.reduce_tasks_running, func(red_t ReduceTask) bool { return red_t.Number == task.Number })
	if red_idx < 0 {
		return nil
	}
	c.reduce_tasks_running = slices.Delete(c.reduce_tasks_running, red_idx, red_idx+1)
	return nil
}

// Assign a task to a machine
func (c *Coordinator) assign_task() (*DoTask, error) {
	c.state_lock.Lock()
	defer c.state_lock.Unlock()

	switch {
	case len(c.map_tasks) != 0:
		return c.assign_map_task()
	case len(c.map_tasks_running) != 0:
		return &DoTask{T: WaitTask{}, NReduce: c.nReduce}, nil
	case len(c.reduce_tasks) != 0:
		return c.assign_reduce_task()
	case len(c.reduce_tasks_running) != 0:
		return &DoTask{T: WaitTask{}, NReduce: c.nReduce}, nil
	default:
		return &DoTask{T: ExitTask{}}, nil
	}
}

// Assign a map task to a machine
func (c *Coordinator) assign_map_task() (*DoTask, error) {
	map_t := c.map_tasks[0]
	do_t := &DoTask{T: map_t, NReduce: c.nReduce}
	c.map_tasks = slices.Delete(c.map_tasks, 0, 1)
	c.map_tasks_running = append(c.map_tasks_running, map_t)
	c.requeue_map_after_timeout(map_t.Number)
	return do_t, nil
}

// Assign a reduce task to a machine
func (c *Coordinator) assign_reduce_task() (*DoTask, error) {
	red_t := c.reduce_tasks[0]
	do_t := &DoTask{T: red_t, NReduce: c.nReduce}
	c.reduce_tasks = slices.Delete(c.reduce_tasks, 0, 1)
	c.reduce_tasks_running = append(c.reduce_tasks_running, red_t)
	c.requeue_reduce_after_timeout(red_t.Number)
	return do_t, nil
}

func (c *Coordinator) requeue_map_after_timeout(number int) {
	time.AfterFunc(taskTimeout, func() {
		c.state_lock.Lock()
		defer c.state_lock.Unlock()

		idx := slices.IndexFunc(c.map_tasks_running, func(t MapTask) bool { return t.Number == number })
		if idx < 0 {
			return // already completed
		}
		c.map_tasks = append(c.map_tasks, c.map_tasks_running[idx])
		c.map_tasks_running = slices.Delete(c.map_tasks_running, idx, idx+1)
	})
}

func (c *Coordinator) requeue_reduce_after_timeout(number int) {
	time.AfterFunc(taskTimeout, func() {
		c.state_lock.Lock()
		defer c.state_lock.Unlock()

		idx := slices.IndexFunc(c.reduce_tasks_running, func(t ReduceTask) bool { return t.Number == number })
		if idx < 0 {
			return // already completed
		}
		c.reduce_tasks = append(c.reduce_tasks, c.reduce_tasks_running[idx])
		c.reduce_tasks_running = slices.Delete(c.reduce_tasks_running, idx, idx+1)
	})
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false
	c.state_lock.Lock()
	defer c.state_lock.Unlock()

	// Your code here.
	if len(c.map_tasks) == 0 && len(c.map_tasks_running) == 0 && len(c.reduce_tasks) == 0 && len(c.reduce_tasks_running) == 0 {
		ret = true
	}

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	gob.Register(MapTask{})
	gob.Register(ReduceTask{})
	gob.Register(WaitTask{})
	gob.Register(ExitTask{})

	c := Coordinator{
		map_tasks:    []MapTask{},
		reduce_tasks: []ReduceTask{},
		state_lock:   sync.RWMutex{},
		nReduce:      nReduce,
	}

	// Your code here.
	for i, file := range files {
		map_t := MapTask{
			InFile:   Path(file),
			OutFiles: nil,
			Number:   i,
		}
		c.map_tasks = append(c.map_tasks, map_t)
	}

	c.server(sockname)
	return &c
}
