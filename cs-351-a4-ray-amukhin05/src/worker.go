package dfutures

import (
	"dfutures/labrpc"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// one row of the ownership table (Table 2 in the paper)
type OwnedObject struct {
	task     TaskSpec
	executor int
	acked    bool
	inFlight bool
}

// result of one task in the executor's local store
type StoreObject struct {
	value int
	err   error
}

type DFWorker struct {
	mu    sync.Mutex          // protects everything below
	peers []*labrpc.ClientEnd // rpc endpoints of all workers
	me    int                 // this worker's index into peers[]
	dead  int32               // Set by Kill()

	ownership  map[ObjectID]*OwnedObject // tasks this worker owns
	localstore map[ObjectID]StoreObject  // results of tasks this worker executed
	seen       map[TaskID]bool

	failureCh     chan int // tester sends failed worker ids here
	failedWorkers []int
}

// MakeWorker is called when this worker is first created.
func MakeWorker(me int, peers []*labrpc.ClientEnd) *DFWorker {
	df := &DFWorker{
		me:            me,
		peers:         peers,
		ownership:     make(map[ObjectID]*OwnedObject),
		localstore:    make(map[ObjectID]StoreObject),
		failureCh:     make(chan int, len(peers)),
		failedWorkers: []int{},
		seen:          make(map[TaskID]bool),
	}
	go df.ticker()
	return df
}

// tester calls this at the end of each test
func (dfw *DFWorker) Kill() {
	atomic.StoreInt32(&dfw.dead, 1)
}

func (dfw *DFWorker) killed() bool {
	return atomic.LoadInt32(&dfw.dead) == 1
}

// Recommended Helper Function: RunTask
// Run the Task specified on this worker
// Resolve all arguments needed and invoke the function
// Keep the arguments in the same order as task.Args
// Return the integer result of the called function, or an error if an
// argument couldn't be resolved or the function failed
func (dfw *DFWorker) RunTask(task TaskSpec) (int, error) {
	args := make([]int, len(task.Args))
	for i, arg := range task.Args {
		if arg.IsRef {
			value, err := Get(dfw, arg.Ref)
			if err != nil {
				return 0, err
			}
			args[i] = value
		} else {
			args[i] = arg.Value
		}
	}
	f, ok := registry[task.FuncName]
	if !ok {
		return 0, fmt.Errorf("function failed")
	}
	return f(&TaskCtx{worker: dfw, taskID: task.TaskID}, args)
}

func (dfw *DFWorker) pickWorker() int {
	available := make([]int, 0, len(dfw.peers))
	for i := range dfw.peers {
		if !slices.Contains(dfw.failedWorkers, i) {
			available = append(available, i)
		}
	}
	return available[rand.IntN(len(available))]
}

// Useful Helper Function: StartTask
// StartTask is called from Submit. pick a random worker that hasn't failed
// (could be self) and dispatch the task in the background.
// This worker is the owner of the task
func (dfw *DFWorker) StartTask(task TaskSpec) Future {
	dfw.mu.Lock()
	server := dfw.pickWorker()
	dfw.ownership[task.ReturnID] = &OwnedObject{task: task, executor: server, inFlight: true}
	dfw.mu.Unlock()
	go dfw.dispatch(task, server)
	return Future{ID: task.ReturnID, Owner: WorkerID(dfw.me)}
}

// false means no reply, the task may still have arrived
func (dfw *DFWorker) sendDispatch(server int, args *DispatchArgs, reply *DispatchReply) bool {
	ok := dfw.peers[server].Call("DFWorker.DispatchRPC", args, reply)
	return ok
}

func (dfw *DFWorker) dispatch(task TaskSpec, server int) {
	args := DispatchArgs{Task: task}
	var reply DispatchReply
	ok := dfw.sendDispatch(server, &args, &reply)
	dfw.mu.Lock()
	defer dfw.mu.Unlock()
	obj := dfw.ownership[task.ReturnID]
	if obj == nil || obj.executor != server {
		return
	}
	obj.inFlight = false
	if ok && reply.Ack {
		obj.acked = true
	}
}

// rpc struct fields have to be capitalized or labgob won't send them
type DispatchArgs struct {
	Task TaskSpec
}

type DispatchReply struct {
	Ack bool
}

// Dispatch is the RPC endpoint to execute a task on a worker.
// reply right away and run the task in a goroutine.
// you might get the same task twice, only run it once
func (dfw *DFWorker) DispatchRPC(args *DispatchArgs, reply *DispatchReply) {
	task := args.Task
	dfw.mu.Lock()
	if dfw.seen[task.TaskID] {
		dfw.mu.Unlock()
		reply.Ack = true
		return
	}
	dfw.seen[task.TaskID] = true
	dfw.mu.Unlock()
	reply.Ack = true
	go func() {
		value, err := dfw.RunTask(task)
		dfw.mu.Lock()
		dfw.localstore[task.ReturnID] = StoreObject{value: value, err: err}
		dfw.mu.Unlock()
	}()
}

type DerefArgs struct {
	ID ObjectID
}

type DerefReply struct {
	Ready  bool
	Value  int
	Failed bool
	Err    string
}

// RPC Deref returns the object requested from the localstore table
// If the argument does not exist in the local store table, report an error
// (don't block waiting for it)
func (dfw *DFWorker) DerefRPC(args *DerefArgs, reply *DerefReply) {
	dfw.mu.Lock()
	obj, ok := dfw.localstore[args.ID]
	dfw.mu.Unlock()
	if ok {
		reply.Ready = true
		reply.Value = obj.value
		if obj.err != nil {
			reply.Failed = true
			reply.Err = obj.err.Error()
		}
	}
}

type OwnerGetArgs struct {
	ID ObjectID // the future's ObjectID
}

type OwnerGetReply struct {
	Success     bool
	Value       int
	Unknown     bool
	Unavailable bool
	Failed      bool
	Err         string
}

// RPC OwnerGet is submitted to the owner to get the location of owned future result
func (dfw *DFWorker) OwnerGetRPC(args *OwnerGetArgs, reply *OwnerGetReply) {
	dfw.mu.Lock()
	obj, ok := dfw.ownership[args.ID]
	if !ok {
		dfw.mu.Unlock()
		reply.Unknown = true
		return
	}
	server := obj.executor
	dfw.mu.Unlock()

	derefArgs := DerefArgs{ID: args.ID}
	var result DerefReply
	ok = dfw.peers[server].Call("DFWorker.DerefRPC", &derefArgs, &result)
	dfw.mu.Lock()
	same := obj.executor == server
	dfw.mu.Unlock()
	if same && ok {
		reply.Success = result.Ready
		reply.Value = result.Value
		reply.Failed = result.Failed
		reply.Err = result.Err
	}
	if same && !ok {
		reply.Unavailable = true
	}
}

// background work: resend unacked dispatches, read failureCh
func (dfw *DFWorker) ticker() {
	for !dfw.killed() {
		for len(dfw.failureCh) > 0 {
			server := <-dfw.failureCh
			dfw.handleFailure(server)
		}
		dfw.retryDispatches()
		time.Sleep(100 * time.Millisecond)
	}
}

func (dfw *DFWorker) retryDispatches() {
	dfw.mu.Lock()
	defer dfw.mu.Unlock()
	for _, obj := range dfw.ownership {
		if !obj.acked && !obj.inFlight {
			obj.inFlight = true
			go dfw.dispatch(obj.task, obj.executor)
		}
	}
}

func (dfw *DFWorker) handleFailure(server int) {
	dfw.mu.Lock()
	defer dfw.mu.Unlock()
	if slices.Contains(dfw.failedWorkers, server) {
		return
	}
	dfw.failedWorkers = append(dfw.failedWorkers, server)
	for _, obj := range dfw.ownership {
		if obj.executor == server {
			obj.executor = dfw.pickWorker()
			obj.acked = false
			obj.inFlight = false
		}
	}
}

func (dfw *DFWorker) workerFailed(server int) bool {
	dfw.mu.Lock()
	defer dfw.mu.Unlock()
	return slices.Contains(dfw.failedWorkers, server)
}
