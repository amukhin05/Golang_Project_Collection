package dfutures

import (
	"crypto/rand"
	"errors"
	"fmt"
	"time"
)

type ObjectID string
type WorkerID int
type TaskID string

// (ObjectID, Owner) like in the paper. any worker can Get it, not just the owner
type Future struct {
	ID    ObjectID // id of the task's result
	Owner WorkerID // worker that submitted the task, knows where the result is
}

// an argument is either a plain int or a future that gets resolved first
type Arg struct {
	IsRef bool
	Value int
	Ref   Future
}

// everything needed to run a task. the owner keeps a copy and sends it in DispatchRPC
type TaskSpec struct {
	TaskID   TaskID
	FuncName string // name in the registry
	Args     []Arg
	ReturnID ObjectID // result is stored under this id
	Owner    WorkerID
}

// passed to every application function
type TaskCtx struct {
	worker *DFWorker // worker running the task, use it to Submit/Get subtasks
	taskID TaskID
}

// Submit creates a new task owned by dfw DFWorker
// funcName is a string name of a function in the registry map
// args is a slice of Arguments to the function
// should return right away without waiting for the task
func Submit(dfw *DFWorker, funcName string, args []Arg) Future {
	task := TaskSpec{
		TaskID:   TaskID(rand.Text()),
		FuncName: funcName,
		Args:     append([]Arg(nil), args...),
		ReturnID: ObjectID(rand.Text()),
		Owner:    WorkerID(dfw.me),
	}
	return dfw.StartTask(task)
}

// Get resolves the future and returns the final integer
// Get blocks until the future's work is complete
// dfw doesn't have to be the owner
func Get(dfw *DFWorker, fut Future) (int, error) {
	owner := int(fut.Owner)
	if owner < 0 || owner >= len(dfw.peers) {
		return 0, fmt.Errorf("invalid owner")
	}
	args := OwnerGetArgs{ID: fut.ID}
	for !dfw.killed() {
		if dfw.workerFailed(owner) {
			return 0, fmt.Errorf("owner failed")
		}
		var reply OwnerGetReply
		ok := dfw.peers[owner].Call("DFWorker.OwnerGetRPC", &args, &reply)
		if ok && !reply.Unavailable {
			if reply.Unknown {
				return 0, fmt.Errorf("unknown object")
			}
			if reply.Success {
				if reply.Failed {
					return 0, errors.New(reply.Err)
				}
				return reply.Value, nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return 0, fmt.Errorf("worker killed")
}
