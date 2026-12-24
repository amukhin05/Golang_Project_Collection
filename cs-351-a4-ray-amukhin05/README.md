# Ownership: Distributed Futures - "Ray"

In this assignment you will build a small distributed futures library, modeled on the system described in the paper *Ownership: A Distributed Futures System for Fine-Grained Tasks*.

Before starting, read sections 3 and 4 of the paper. Table 2 (the ownership table) and Figure 9 (how a task is executed) are the most relevant parts for this assignment.

### Terms

We have `n` workers, numbered `0` to `n-1` (`dfw.me`, which is also the index into `dfw.peers`). Any worker can submit tasks, run tasks and answer RPCs.

- Task - one call of an application function (a `TaskSpec`)
- Owner - the worker that called `Submit` for the task. It keeps the task in its ownership table and knows who is running it
- Executor - the worker the owner sent the task to. Runs it and keeps the result in its local store
- Future - `(ObjectID, Owner)`. Any worker can `Get` a future, not just the owner

## The API

There are two basic methods in our distributed futures library:
- `Submit(worker *DFWorker, funcName string, argList []Arg) Future`
- `Get(worker *DFWorker, fut Future) (int, error)`

Notice that our Get function only works with integer types. For simplicity, all arguments and return values will be integer typed data.

Then, to invoke function code, a worker will `Submit` a function via a string name and arguments list. `Submit` returns a future immediately, without waiting for the task to run.

We can then call `Get` to resolve the final value of a future. `Get` blocks until the value is ready.

An argument is either a plain integer (`Arg{false, 1, Future{}}`) or a future (`Arg{true, 0, f1}`). For example, take a look at the `test_test.go` file.


```golang
f1 := Submit(cfg.workers[0], "Add", []Arg{Arg{false,1,Future{}}, Arg{false,2,Future{}}})              // returns Future[int]
f2 := Submit(cfg.workers[0], "Add", []Arg{Arg{true,0,f1}, Arg{false,10,Future{}}})            // futures as args

v, err := Get(cfg.workers[0], f2)                          // blocks, returns 13
```

Tasks can also submit their own tasks. Each task function gets a `*TaskCtx`, and `ctx.worker` is the worker it is running on. See `SumRange` in `test_test.go`.

### Aside: Ray's API vs Go Implementation
Ray is built by hooking into python, pickling python function as tasks, and dispatching these tasks by sending the pickled python code across the network.

Go is not an interpreted language and there is no easy support for serializing go code to send over the network.

In our implementation, all workers will `Register` the application's functions in a local registry map. Then, we can send a string funcName over to a remote worker (who has also Registered the same application functions) who will invoke the function code locally.

## Implementation

- `worker.go` - Contains the code of a worker, including data structures and RPC endpoints.
- `own.go` - Implements the simple API of the DFutures package including Get,Submit.
- `registry.go` - Contains the function registry. The `registry` map is a global map that will not be modified once your cluster of workers starts. You do not need to change this file.
- `config.go` - Test setup (creates the workers and the simulated network). Do not modify, we use the original for grading.
- `test_test.go` - The tests, and the application functions they use (`Add`, `SumRange`, ...). Do not modify, we use the original for grading.
- `labrpc/`, `labgob/` - The simulated network and the encoder it uses. Do not modify.

## Completing own.go

To complete `Submit` you will need to create a TaskId and ObjectId for the task and task result, then pass the task to `StartTask`.

To generate a unique id use a random 128 bit string:
``` golang
id := rand.Text() 
```

`Get` should send `OwnerGetRPC` to the owner of the future (`fut.Owner`). If the value is not ready yet, or the RPC fails, sleep a little and try again. If the owner has never heard of the object, return an error instead of retrying forever. `Get` should also return an error if the owner has failed or the task itself failed.

## Worker RPCs

A task is started on a worker via the helper function: `StartTask`. This function:
- StartTask is called when we submit a new task to this worker.
- StartTask schedules & dispatches the task onto a random worker (could be self). Don't pick a worker that has failed.
- This worker is the owner of the task, being executed by another worker
- The task is recorded in the ownership table (`OwnedObject`), and the dispatch should happen in the background so that `Submit` returns right away.

A worker contains the following RPCs:

- `func (dfw *DFWorker) DispatchRPC(args *DispatchArgs, reply *DispatchReply)`
    - The owner of a task will call `DispatchRPC` to dispatch the task for execution on another worker.
    - The worker will then resolve all arguments and execute the task function body code (`RunTask`). Do this in a new goroutine and reply right away.
    - The result is stored in the worker's localstore.
- `func (dfw *DFWorker) DerefRPC(args *DerefArgs, reply *DerefReply)`
    - DerefRPC gets the requested object from the worker's localstore
    - If the object is not there yet, say so in the reply. Don't block waiting for it.
- `func (dfw *DFWorker) OwnerGetRPC(args *OwnerGetArgs, reply *OwnerGetReply)`
    - OwnerGetRPC gets location of the requested object, so that it can be DerefRPC on the correct worker.

A `Get` looks like this:

```
caller                     owner                         executor
  |                          |                              |
  | ---- OwnerGetRPC(id) --> |                              |
  |                          | ---- DerefRPC(id) ---------> |
  |                          | <--- value, or "not yet" --- |
  | <--- value, "not yet",   |                              |
  |      or "unknown" ------ |                              |
```
<todo: maybe i can create a fig for this instead>

The caller, the owner and the executor can be any workers, and two or all three of them can be the same worker.

`RunTask` must pass the arguments to the function in the same order they were given to `Submit`, even if the futures finish in a different order.

## Unreliable network

Some tests drop and delay RPCs. If the `DispatchRPC` (or its reply) is lost, the owner has to send it again. Use the `ticker` for this: every so often, resend any task that has not been acknowledged.

Because of resending, a worker can receive the same task more than once. A task should only run once, so keep track of the TaskIDs you have already seen.

Also `Call` returning `false` doesn't mean the request never arrived, it could just be the reply that got lost.

## Worker failures

The tests simulate a worker crashing by disconnecting it and then sending its id on the `failureCh` channel of all the other workers. Make sure something is always reading from `failureCh` (for example the `ticker`), otherwise the test will get stuck. When a worker hears about a failure it should:
- stop scheduling new tasks on the failed worker
- re-run, on some other worker, every task it owns that was sent to the failed worker. This includes tasks that already finished, since their results were stored on the failed worker and are gone. The owner still has the `TaskSpec`, so it can just dispatch it again.


A few more details:
- The failed worker itself is not sent anything on `failureCh`.
- If your owner keeps a copy of a value it has already fetched, that task does not need to run again.
- Tasks submitted *by* a task are owned by the worker that ran the parent task. If that worker fails, the parent task is re-run somewhere else and submits new subtasks, so you do not need to do anything special for them.

### Errors

Only the owner knows where an object is, so if the owner fails nobody can resolve that future any more (the paper calls this *fate-sharing*).
- `Get` of a future whose owner has failed returns an error right away.
- If `RunTask` can't resolve one of its arguments, the task fails and the function is not called. Store the error in the local store in place of the value.
- A task function can also return an error itself (`TaskFunc` returns `(int, error)`), e.g. `SumRange` when a subtask fails. Store it the same way.
- `Get` of a failed task returns the stored error.

## Testing

```
go test
go test -race
```

Your code needs to pass with `-race` as well. Run the tests a few times, some bugs only show up occasionally. 

## Hints

- Don't hold `dfw.mu` while making an RPC (or calling `Get`). A worker can send an RPC to itself, and it will deadlock.
- Use a new reply struct for each RPC call. labgob does not send zero values, so an old value can stick around if you reuse it.
- After a failure a task can be reassigned while an old dispatch is still in flight. Check that an ack is from the worker the task is currently assigned to.
- Don't resend a task while an earlier `DispatchRPC` to the same worker is still waiting for a reply.
- The tester calls `Kill()` on every worker at the end of a test. Check `dfw.killed()` in the `ticker` and in `Get`'s retry loop so old workers stop.
