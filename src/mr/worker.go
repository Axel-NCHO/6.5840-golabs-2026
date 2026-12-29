package mr

import (
	"encoding/gob"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"strconv"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// for sorting by key.
type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {
	gob.Register(MapTask{})
	gob.Register(ReduceTask{})
	gob.Register(WaitTask{})
	gob.Register(ExitTask{})

	coordSockName = sockname

	// Your worker implementation here.

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

	var result Task
	for {
		task, err := CallAsk(result)
		if err != nil {
			log.Printf("cannot get a new task\n%s\n", err)
			time.Sleep(time.Second)
			continue
		}
		result = nil
		if map_t, ok := task.T.(MapTask); ok {
			handle_map_task(&map_t, mapf, task.NReduce)
			result = map_t
		} else if red_t, ok := task.T.(ReduceTask); ok {
			handle_reduce_task(&red_t, reducef)
			result = red_t
		} else if _, ok := task.T.(WaitTask); ok {
			time.Sleep(time.Second)
		} else {
			break
		}
	}
}

func CallAsk(result Task) (*DoTask, error) {
	args := TaskRequest{}
	if result != nil {
		args.Result = &TaskResult{T: result}
	}
	task := DoTask{}
	ok := call("Coordinator.Ask", &args, &task)
	if ok {
		return &task, nil
	} else {
		return nil, fmt.Errorf("call failed")
	}
}

func handle_map_task(task *MapTask, mapf func(string, string) []KeyValue, nreduce int) error {
	if nreduce <= 0 {
		return fmt.Errorf("invalid number of reduce tasks")
	}
	filename := string(task.InFile)
	content, err := os.ReadFile(filename)
	if err != nil {
		return err
	}
	files := make(map[int]*os.File)
	encoders := make(map[int]*json.Encoder)

	// Cleans up on any early return. After a successful
	// close and rename, both calls fail harmlessly.
	defer func() {
		for _, f := range files {
			f.Close()
			os.Remove(f.Name())
		}
	}()

	for _, kva := range mapf(filename, string(content)) {
		r := ihash(kva.Key) % nreduce
		if files[r] == nil {
			// path := Path(fmt.Sprintf("mr-%d-%d", task.Number, r))
			f, err := os.CreateTemp(".", "tmp-map-*")
			if err != nil {
				return err
			}
			files[r] = f
			encoders[r] = json.NewEncoder(f)
			// task.OutFiles[r] = path
		}
		if err := encoders[r].Encode(kva); err != nil {
			return err
		}
	}

	task.OutFiles = make(map[int]Path)
	for r, f := range files {
		if err := f.Close(); err != nil {
			return err
		}
		path := fmt.Sprintf("mr-%d-%d", task.Number, r)
		if err := os.Rename(f.Name(), path); err != nil {
			return err
		}
		task.OutFiles[r] = Path(path)
	}
	return nil
}

func handle_reduce_task(task *ReduceTask, reducef func(string, []string) string) error {
	oname := "mr-out-" + strconv.Itoa(task.Number)
	kvas, err := parseFiles(task.InFiles)
	if err != nil {
		log.Fatalf("cannot parse reduce input files %v", task.InFiles)
	}
	sort.Sort(ByKey(kvas))
	ofile, _ := os.Create(oname)

	//
	// call Reduce on each distinct key in intermediate[],
	// and print the result to mr-out-0.
	//
	i := 0
	for i < len(kvas) {
		j := i + 1
		for j < len(kvas) && kvas[j].Key == kvas[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kvas[k].Value)
		}
		output := reducef(kvas[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(ofile, "%v %v\n", kvas[i].Key, output)

		i = j
	}
	ofile.Close()
	return nil
}

func parseFiles(paths []Path) ([]KeyValue, error) {
	var kvas []KeyValue
	for _, filename := range paths {
		f, err := os.Open(string(filename))
		if err != nil {
			return nil, err
		}
		dec := json.NewDecoder(f)
		for {
			var kva KeyValue
			err := dec.Decode(&kva)
			if err == io.EOF {
				break
			}
			if err != nil {
				f.Close()
				return nil, err
			}
			kvas = append(kvas, kva)
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
	}
	return kvas, nil
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args any, reply any) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	} else {
		log.Printf("%d: call failed err %v", os.Getpid(), err)
	}
	return false
}
