package dfutures

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// application functions used by the tests, registered before any worker starts
func init() {
	Register("Add", Add)
	Register("Sub", Sub)
	Register("SumRange", SumRange)
	Register("Sleep", Sleep)
	Register("Delay", Delay)
	Register("Digits", Digits)
	Register("Record", Record)
}

func Add(ctx *TaskCtx, args []int) (int, error) {
	return args[0] + args[1], nil
}

// order of args matters here
func Sub(ctx *TaskCtx, args []int) (int, error) {
	return args[0] - args[1], nil
}

// SumRange sums lo..hi-1. big ranges get split in half and each half is
// submitted as a subtask (tasks submitting tasks)
func SumRange(ctx *TaskCtx, args []int) (int, error) {
	lo, hi := args[0], args[1]
	if hi-lo <= 10 {
		s := 0
		for i := lo; i < hi; i++ {
			s += i
		}
		return s, nil
	}
	mid := (lo + hi) / 2
	left := Submit(ctx.worker, "SumRange", []Arg{valArg(lo), valArg(mid)})
	right := Submit(ctx.worker, "SumRange", []Arg{valArg(mid), valArg(hi)})
	a, err := Get(ctx.worker, left)
	if err != nil {
		return 0, err
	}
	b, err := Get(ctx.worker, right)
	if err != nil {
		return 0, err
	}
	return a + b, nil
}

// sleep args[0] ms, return args[0]
func Sleep(ctx *TaskCtx, args []int) (int, error) {
	time.Sleep(time.Duration(args[0]) * time.Millisecond)
	return args[0], nil
}

// sleep args[1] ms, return args[0]
func Delay(ctx *TaskCtx, args []int) (int, error) {
	time.Sleep(time.Duration(args[1]) * time.Millisecond)
	return args[0], nil
}

// Digits(1, 2, 3) = 123, so if args get reordered the result is wrong
func Digits(ctx *TaskCtx, args []int) (int, error) {
	n := 0
	for _, d := range args {
		n = n*10 + d
	}
	return n, nil
}

// Record logs which worker ran it so we can count runs. returns args[0]
func Record(ctx *TaskCtx, args []int) (int, error) {
	runsMu.Lock()
	defer runsMu.Unlock()
	runs[args[0]] = append(runs[args[0]], ctx.worker.me)
	return args[0], nil
}

var (
	runsMu       sync.Mutex
	runs         = map[int][]int{} // runs[id] lists the worker of each run of Record(id)
	nextRecordID atomic.Int64
)

// each test gets its own block of record ids so old runs don't get counted
func newRecordIDs() int {
	return int(nextRecordID.Add(1000))
}

// workers that ran Record(id), one per run
func runsOf(id int) []int {
	runsMu.Lock()
	defer runsMu.Unlock()
	return append([]int(nil), runs[id]...)
}

// max time for a single Get
const (
	getTimeout     = 10 * time.Second
	longGetTimeout = 30 * time.Second // for SumRange, long chains and the unreliable network
)

func valArg(v int) Arg {
	return Arg{IsRef: false, Value: v}
}

func refArg(f Future) Arg {
	return Arg{IsRef: true, Ref: f}
}

type getResult struct {
	v   int
	err error
}

// Get with a timeout. if it times out the Get is just left running
func tryGet(w *DFWorker, f Future, timeout time.Duration) (r getResult, returned bool) {
	ch := make(chan getResult, 1)
	go func() {
		v, err := Get(w, f)
		ch <- getResult{v, err}
	}()
	select {
	case r := <-ch:
		return r, true
	case <-time.After(timeout):
		return getResult{}, false
	}
}

// Get and check the value. returns an error instead of calling t.Fatal so it
// works from other goroutines too
func getAndCheck(w *DFWorker, f Future, want int, timeout time.Duration) error {
	r, returned := tryGet(w, f, timeout)
	switch {
	case !returned:
		return fmt.Errorf("Get did not return within %v", timeout)
	case r.err != nil:
		return fmt.Errorf("Get returned error: %v", r.err)
	case r.v != want:
		return fmt.Errorf("Get returned %d, want %d", r.v, want)
	}
	return nil
}

// Get should return an error (and not hang)
func checkGetError(t *testing.T, w *DFWorker, f Future, what string) {
	t.Helper()
	r, returned := tryGet(w, f, getTimeout)
	if !returned {
		t.Fatalf("Get of %s should return an error, not block", what)
	}
	if r.err == nil {
		t.Fatalf("Get of %s should return an error, but returned %d", what, r.v)
	}
}

// same as getAndCheck but fails the test
func checkGet(t *testing.T, w *DFWorker, f Future, want int, timeout time.Duration) {
	t.Helper()
	if err := getAndCheck(w, f, want, timeout); err != nil {
		t.Fatal(err)
	}
}

// "crash" worker i: disconnect it and send i on everyone else's failureCh.
// worker i itself isn't told
func failWorker(t *testing.T, cfg *config, i int) {
	t.Helper()
	cfg.disconnect(i)
	for j, w := range cfg.workers {
		if !cfg.connected[j] {
			continue
		}
		select {
		case w.failureCh <- i:
		case <-time.After(2 * time.Second):
			t.Fatalf("worker %d is not reading from failureCh", j)
		}
	}
	time.Sleep(100 * time.Millisecond) // let workers handle it
}

// basics

// f2 takes f1 as an arg
func TestSimpleAdd(t *testing.T) {
	cfg := makeConfig(t, 3, false)
	w := cfg.workers[0]

	f1 := Submit(w, "Add", []Arg{valArg(1), valArg(2)})   // 1 + 2
	f2 := Submit(w, "Add", []Arg{refArg(f1), valArg(10)}) // f1 + 10

	checkGet(t, w, f2, 13, getTimeout)
}

// args have to come in Submit order no matter which future finishes first
func TestArgumentOrder(t *testing.T) {
	cfg := makeConfig(t, 3, false)
	w := cfg.workers[0]

	slow := Submit(w, "Sleep", []Arg{valArg(300)})            // 300, finishes late
	seven := Submit(w, "Sub", []Arg{valArg(10), valArg(3)})   // 7
	a := Submit(w, "Sub", []Arg{refArg(seven), valArg(2)})    // 7 - 2
	b := Submit(w, "Sub", []Arg{valArg(100), refArg(seven)})  // 100 - 7
	c := Submit(w, "Sub", []Arg{refArg(slow), refArg(seven)}) // 300 - 7
	d := Submit(w, "Sub", []Arg{refArg(seven), refArg(slow)}) // 7 - 300

	checkGet(t, w, a, 5, getTimeout)
	checkGet(t, w, b, 93, getTimeout)
	checkGet(t, w, c, 293, getTimeout)
	checkGet(t, w, d, -293, getTimeout)
}

// 6 args, futures from 3 different owners, finishing in reverse order
func TestManyArguments(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	two := Submit(cfg.workers[0], "Delay", []Arg{valArg(2), valArg(600)}) // finishes last
	four := Submit(cfg.workers[1], "Delay", []Arg{valArg(4), valArg(300)})
	six := Submit(cfg.workers[2], "Delay", []Arg{valArg(6), valArg(0)}) // finishes first

	f := Submit(cfg.workers[0], "Digits", []Arg{
		valArg(1), refArg(two), valArg(3), refArg(four), valArg(5), refArg(six),
	})

	checkGet(t, cfg.workers[1], f, 123456, getTimeout)
}

// any worker can Get a future, and pass someone else's future as an arg
func TestGetFromOtherWorkers(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	f := Submit(cfg.workers[0], "Add", []Arg{valArg(20), valArg(22)}) // owned by worker 0
	for _, w := range cfg.workers {
		checkGet(t, w, f, 42, getTimeout)
	}

	// worker 2 submits a task that uses a future owned by worker 0,
	// and worker 1 gets the result
	g := Submit(cfg.workers[2], "Sub", []Arg{refArg(f), valArg(2)})
	checkGet(t, cfg.workers[1], g, 40, getTimeout)
}

func TestRepeatedGet(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	f := Submit(cfg.workers[1], "Add", []Arg{valArg(5), valArg(6)})
	for i := 0; i < 5; i++ {
		checkGet(t, cfg.workers[1], f, 11, getTimeout)
	}
}

// owner never heard of it -> error, not retry forever
func TestUnknownFuture(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	checkGetError(t, cfg.workers[0], Future{ID: "no-such-object", Owner: 1},
		"an unknown future")
}

// Get should ask the owner named in the future. if that worker doesn't own
// the object it's an error, even if some other worker does own it
func TestGetWrongOwner(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	f := Submit(cfg.workers[0], "Add", []Arg{valArg(1), valArg(2)}) // owned by worker 0
	checkGet(t, cfg.workers[2], f, 3, getTimeout)

	// the object exists, but worker 1 does not own it
	checkGetError(t, cfg.workers[2], Future{ID: f.ID, Owner: 1},
		"a future naming the wrong owner")

	// the worker asking is the owner named in the future
	checkGetError(t, cfg.workers[2], Future{ID: "no-such-object", Owner: 2},
		"an unknown future owned by the caller")
}

// worker 0 submits 40 tasks, every worker should end up running some
// (and getting RPCs), not just worker 0
func TestTasksRunOnOtherWorkers(t *testing.T) {
	const n = 4
	cfg := makeConfig(t, n, false)

	base := newRecordIDs()
	futures := make([]Future, 40)
	for i := range futures {
		futures[i] = Submit(cfg.workers[0], "Record", []Arg{valArg(base + i)})
	}
	for i, f := range futures {
		checkGet(t, cfg.workers[0], f, base+i, getTimeout)
	}

	ran := make([]int, n) // how many tasks each worker ran
	for i := range futures {
		for _, w := range runsOf(base + i) {
			ran[w]++
		}
	}
	for w := 0; w < n; w++ {
		if ran[w] == 0 {
			t.Fatalf("worker %d ran none of the 40 tasks (tasks per worker: %v); "+
				"StartTask should pick a random worker", w, ran)
		}
		if cfg.net.GetCount(w) == 0 {
			t.Fatalf("worker %d received no RPCs; tasks must be sent with DispatchRPC", w)
		}
	}
}

// make sure Get really goes to the owner over RPC and doesn't cheat with
// shared/global state. with the owner disconnected nobody else should get it
func TestGetGoesThroughOwner(t *testing.T) {
	cfg := makeConfig(t, 4, false)
	owner := cfg.workers[0]

	// find a finished task that worker 0 owns and that ran on another worker
	base := newRecordIDs()
	executor := -1
	var f Future
	for i := 0; i < 20 && executor < 0; i++ {
		f = Submit(owner, "Record", []Arg{valArg(base + i)})
		checkGet(t, owner, f, base+i, getTimeout)
		if r := runsOf(base + i); len(r) == 1 && r[0] != 0 {
			executor = r[0]
		}
	}
	if executor < 0 {
		t.Fatal("worker 0 ran all 20 of its tasks itself; StartTask should pick a random worker")
	}

	// a worker that is neither the owner nor the executor
	caller := 1
	for caller == executor {
		caller++
	}

	cfg.disconnect(0) // not reported as failed, so Get keeps retrying
	r, returned := tryGet(cfg.workers[caller], f, time.Second)
	if returned && r.err == nil {
		t.Fatalf("worker %d got the value of a future while its owner was disconnected; "+
			"Get must ask the owner with OwnerGetRPC", caller)
	}
}

// concurrency

// Submit shouldn't wait for the task, and tasks should run in parallel
func TestSubmitDoesNotBlock(t *testing.T) {
	cfg := makeConfig(t, 3, false)
	w := cfg.workers[0]

	start := time.Now()
	futures := make([]Future, 6)
	for i := range futures {
		futures[i] = Submit(w, "Sleep", []Arg{valArg(1000)})
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("6 Submits took %v; Submit should not wait for the task to run", d)
	}

	for _, f := range futures {
		checkGet(t, w, f, 1000, getTimeout)
	}
	// 6 tasks of 1s each would take 6s one at a time
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("6 tasks of 1s took %v; they should run in parallel", d)
	}
}

// 200 tasks from 5 workers at once, each Get from a non-owner
func TestManyTasks(t *testing.T) {
	cfg := makeConfig(t, 5, false)

	futures := make([]Future, 200)
	var wg sync.WaitGroup
	for i := range futures {
		wg.Add(1)
		go func() {
			defer wg.Done()
			futures[i] = Submit(cfg.workers[i%5], "Add", []Arg{valArg(i), valArg(i)})
		}()
	}
	wg.Wait()

	for i, f := range futures {
		checkGet(t, cfg.workers[(i+1)%5], f, 2*i, getTimeout)
	}
}

// lots of goroutines Getting the same futures. run with -race, missing locks
// around the tables usually show up here
func TestConcurrentGets(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	futures := make([]Future, 10)
	for i := range futures {
		futures[i] = Submit(cfg.workers[i%3], "Add", []Arg{valArg(i), valArg(100)})
	}

	const getters = 15
	errs := make(chan error, getters) // the first error of each goroutine
	var wg sync.WaitGroup
	for g := 0; g < getters; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := cfg.workers[g%3]
			for i, f := range futures {
				if err := getAndCheck(w, f, i+100, getTimeout); err != nil {
					errs <- fmt.Errorf("future %d: %v", i, err)
					return
				}
			}
		}()
	}
	wg.Wait()

	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
}

// chain of 51 tasks, each one depends on the last
func TestChain(t *testing.T) {
	cfg := makeConfig(t, 3, false)
	w := cfg.workers[0]

	f := Submit(w, "Add", []Arg{valArg(0), valArg(0)})
	for i := 0; i < 50; i++ {
		f = Submit(w, "Add", []Arg{refArg(f), valArg(1)})
	}

	checkGet(t, w, f, 50, longGetTimeout)
}

func TestSumRange(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	f := Submit(cfg.workers[0], "SumRange", []Arg{valArg(0), valArg(1000)})

	checkGet(t, cfg.workers[0], f, 499500, longGetTimeout)
}

// unreliable network

func TestSumRangeUnreliable(t *testing.T) {
	cfg := makeConfig(t, 3, true)

	f := Submit(cfg.workers[0], "SumRange", []Arg{valArg(0), valArg(1000)})

	checkGet(t, cfg.workers[0], f, 499500, longGetTimeout)
}

// every task runs exactly once. fails if the owner resends before the ack
// comes back and the executor doesn't drop duplicates
func TestRunOnce(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	base := newRecordIDs()
	futures := make([]Future, 50)
	for i := range futures {
		futures[i] = Submit(cfg.workers[i%3], "Record", []Arg{valArg(base + i)})
	}
	for i, f := range futures {
		checkGet(t, cfg.workers[0], f, base+i, getTimeout)
	}
	time.Sleep(time.Second) // wait for any late resends

	for i := range futures {
		if n := len(runsOf(base + i)); n != 1 {
			t.Fatalf("task %d ran %d times, should run once", i, n)
		}
	}
}

// same thing but lost replies force resends
func TestRunOnceUnreliable(t *testing.T) {
	cfg := makeConfig(t, 3, true)

	base := newRecordIDs()
	futures := make([]Future, 50)
	for i := range futures {
		futures[i] = Submit(cfg.workers[i%3], "Record", []Arg{valArg(base + i)})
	}
	for i, f := range futures {
		checkGet(t, cfg.workers[0], f, base+i, longGetTimeout)
	}
	time.Sleep(time.Second) // wait for any late resends

	for i := range futures {
		if n := len(runsOf(base + i)); n != 1 {
			t.Fatalf("task %d ran %d times, should run once", i, n)
		}
	}
}

// worker failures

// TestSimpleAdd after a failure
func TestAddDisconnect(t *testing.T) {
	cfg := makeConfig(t, 3, false)
	w := cfg.workers[0]

	failWorker(t, cfg, 1)

	f1 := Submit(w, "Add", []Arg{valArg(1), valArg(2)})
	f2 := Submit(w, "Add", []Arg{refArg(f1), valArg(10)})

	checkGet(t, w, f2, 13, getTimeout)
}

// nothing new should get scheduled on a failed worker
func TestNoTasksOnFailedWorker(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	failWorker(t, cfg, 1)

	base := newRecordIDs()
	futures := make([]Future, 30)
	for i := range futures {
		futures[i] = Submit(cfg.workers[0], "Record", []Arg{valArg(base + i)})
	}
	for i, f := range futures {
		checkGet(t, cfg.workers[0], f, base+i, getTimeout)
	}

	for i := range futures {
		for _, w := range runsOf(base + i) {
			if w == 1 {
				t.Fatalf("task %d ran on worker 1 after it failed", i)
			}
		}
	}
}

// tasks finish, then worker 1 dies and takes its results with it.
// owner has to re-run them somewhere else
func TestLostResults(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	base := newRecordIDs()
	futures := make([]Future, 30)
	for i := range futures {
		futures[i] = Submit(cfg.workers[0], "Record", []Arg{valArg(base + i)})
	}
	time.Sleep(500 * time.Millisecond) // let tasks finish first

	failWorker(t, cfg, 1)

	for i, f := range futures {
		checkGet(t, cfg.workers[0], f, base+i, getTimeout)
	}
}

// an arg's owner fails before the arg is done. the arg can never be resolved
// (fate-sharing), so the task that needs it fails, and Get of that task
// returns an error instead of hanging or returning a made-up value
func TestArgOwnerFails(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	slow := Submit(cfg.workers[1], "Sleep", []Arg{valArg(3000)}) // owned by worker 1
	f := Submit(cfg.workers[0], "Add", []Arg{refArg(slow), valArg(1)})
	time.Sleep(100 * time.Millisecond)

	failWorker(t, cfg, 1) // before slow can finish

	checkGetError(t, cfg.workers[0], f, "a task whose arg's owner failed")
	checkGetError(t, cfg.workers[2], f, "a task whose arg's owner failed")
}

// worker dies in the middle of SumRange
func TestSumRangeDisconnect(t *testing.T) {
	cfg := makeConfig(t, 3, false)

	f := Submit(cfg.workers[0], "SumRange", []Arg{valArg(0), valArg(1000)})
	time.Sleep(200 * time.Millisecond)
	failWorker(t, cfg, 1)

	checkGet(t, cfg.workers[0], f, 499500, longGetTimeout)
}

// 2 of 5 workers die during SumRange, unreliable network
func TestSumRangeTwoDisconnectsUnreliable(t *testing.T) {
	cfg := makeConfig(t, 5, true)

	f := Submit(cfg.workers[0], "SumRange", []Arg{valArg(0), valArg(2000)})
	time.Sleep(200 * time.Millisecond)
	failWorker(t, cfg, 3)
	time.Sleep(200 * time.Millisecond)
	failWorker(t, cfg, 4)

	checkGet(t, cfg.workers[0], f, 1999000, longGetTimeout)
}
