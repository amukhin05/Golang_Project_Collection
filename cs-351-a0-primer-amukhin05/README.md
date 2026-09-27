# Task 1: Go Primer

## Introduction

This task is designed for familiarization with Go, and consists of a series of simple exercises outlined below. These exercises should be trivial to complete with just documentation work. 

## Exercises

The set of functions compmleted is located in `primer/primer.go`.

The [main.go](main.go) file is provided in order to test primer code, which can be done via running:
```bash
go run main.go
```

### 1. Reading from a file

Implemented the function `MaxFromFile` that reads the contents of a given file and returns the max of all line-separated integers in the file.

The following code can be used to test your implementation:
```go
Max, err := MaxFromFile("./data/numbers.txt")
if err != nil {
    fmt.Println("Error:", err)
} else {
    fmt.Printf("Welcome to CS%d!\n", max)
}
```
The output should be `Welcome to CS351!`.

### 2. Concurrent function calls

Implemented the function `RunConcurrently` that takes a function and a number of times to run it concurrently. 
**Note: RunConcurrently does not need to wait for all the started functions to complete. It can return immediately after invoking the function N times.**
If `RunConcurrently` is working correctly, then the following code, which calls `sleep(1)` 5 times, executes in less than a second:
```go
RunConcurrently(5, func() { time.Sleep(time.Second) })
```

### 3. Thread-safe increment

Consider the following code snippet:
```go
x := 0
for i := 0; i < 100_000; i++ {
    go func() {
        y := x
        y = y + 1
        x = y
    }()
}
time.Sleep(time.Second) // Wait for all goroutines to finish.
fmt.Println("x should be 100,000:", x) // What will this print?
```
Understood the output of the code snippet and what it means to be "thread-safe," and then implemented the function `SafeIncrement` that increments a given counter in a thread-safe manner using a mutex. The value of the counter in the equivalent code using `SafeIncrement` should be 100,000.

### 4. Implementing a ticker

Implemented the function `Ticker` that takes a duration and returns a channel, which periodically sends a signal at the specified interval. The snippet cannot use the `time` package's `Ticker` or `time.Tick`. 

The code can be tested using the following implementation:
```go
ticker := Ticker(1 * time.Second)
for {
    <-ticker
    fmt.Println("Tick") // Should print "Tick" every second.
}
```

