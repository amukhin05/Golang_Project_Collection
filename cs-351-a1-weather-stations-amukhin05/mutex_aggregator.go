package main

import (
	"net/rpc"
	"sync"
	"time"
)

// Mutex-based aggregator that reports the global mode temperature periodically.
//
// Report the mode (most common) temperature across all k weather stations every
// averagePeriod seconds, and also include how many stations reported that value,
// by sending [mode, count] to the out channel. The aggregator should terminate
// upon receiving a signal on the quit channel.
//
// Note! To receive credit, mutexAggregator must implement a mutex-based solution.
func mutexAggregator(
	k int,
	averagePeriod float64,
	out chan [2]float64,
	quit chan struct{},
	client *rpc.Client,
) {
	period := time.Duration(averagePeriod * float64(time.Second))
	for {
		counts := make(map[float64]int)
		var mutex sync.Mutex
		done := false
		for i := range k {
			go func(id int) {
				temp, err := GetWeatherData(client, id)
				if err != nil {
					return
				}
				mutex.Lock()
				if !done {
					counts[temp]++
				}
				mutex.Unlock()
			}(i)
		}
		timer := time.NewTimer(period)
		select {
		case <-timer.C:
		case <-quit:
			timer.Stop()
			return
		}
		mutex.Lock()
		done = true
		mode, count := findMode(counts)
		mutex.Unlock()
		select {
		case out <- [2]float64{mode, float64(count)}:
		case <-quit:
			return
		}
	}
}
