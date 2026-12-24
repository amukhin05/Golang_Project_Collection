package dfutures

// function registry - you don't need to change this file.
// filled in by the tests before any worker starts

// ctx.worker lets a function Submit/Get its own subtasks (see SumRange)
type TaskFunc func(ctx *TaskCtx, args []int) (int, error)

var registry = map[string]TaskFunc{}

func Register(name string, fn TaskFunc) {
	registry[name] = fn
}
