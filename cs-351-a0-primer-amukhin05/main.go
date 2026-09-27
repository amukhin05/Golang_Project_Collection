// Every executable Go Program should contain a package called main.
// This tells the Go compiler to compile the package into an executable
// program rather than a shared library.
package main

import (
	"cs351/primer"
	"fmt"
	"sync"
	"time"
)

// The entry point of a Go program should be the main function of main package.
// When the executable is run, main() is automatically called.
func main() {

	// Call our MaxFromFile function from the primer package.
	max, err := primer.MaxFromFile("./data/numbers.txt")
	if err != nil {
		fmt.Println("Error:", err)
	} else {
		fmt.Printf("Welcome to CS%d!\n", max)
	}

	// RunConcurrently test
	primer.RunConcurrently(5, func() {
		fmt.Println("running") // added to confirm the success of my code
		time.Sleep(time.Second)
	})

	// SafeIncrement test
	x := 0
	mu := sync.Mutex{}
	for i := 0; i < 100_000; i++ {
		go func() {
			primer.SafeIncrement(&x, &mu)
		}()
	}
	time.Sleep(time.Second) // Wait for all goroutines to finish.
	fmt.Println("x should be 100,000:", x)

	// Ticker test
	ticker := primer.Ticker(1 * time.Second)
	for {
		<-ticker
		fmt.Println("Tick") // Should print "Tick" every second.
	}
}
