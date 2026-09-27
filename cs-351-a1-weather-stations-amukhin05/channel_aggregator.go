package main

import (
	"math"
	"net/rpc"
	"time"
)

// Channel-based aggregator that reports the global mode temperature periodically.
//
// Report the mode (most common) temperature across all k weather stations every
// averagePeriod seconds, and also include how many stations reported that value,
// by sending [mode, count] to the out channel. The aggregator should terminate
// upon receiving a signal on the quit channel.
//
// Note! To receive credit, channelAggregator must not use mutexes.
func channelAggregator(
	k int,
	averagePeriod float64,
	out chan [2]float64,
	quit chan struct{},
	client *rpc.Client,
) {
	period := time.Duration(averagePeriod * float64(time.Second))
	for {
		results := make(chan float64, k)
		counts := make(map[float64]int)
		for i := range k {
			go func(id int) {
				temp, err := GetWeatherData(client, id)
				if err != nil {
					return
				}
				results <- temp
			}(i)
		}
		timer := time.NewTimer(period)

	collect:
		for {
			select {
			case temp := <-results:
				counts[temp]++
			case <-timer.C:
				break collect
			case <-quit:
				timer.Stop()
				return
			}
		}
		mode, count := findMode(counts)
		select {
		case out <- [2]float64{mode, float64(count)}:
		case <-quit:
			return
		}
	}
}

// Helper method I made for the mode. I think this is better overall design,
// but it is not strictly necessary.
func findMode(counts map[float64]int) (float64, int) {
	mode := math.NaN()
	maxCount := 0
	for temp, count := range counts {
		if count > maxCount {
			mode = temp
			maxCount = count
		} else if count == maxCount && (math.IsNaN(mode) || temp < mode) {
			mode = temp
		}
	}
	return mode, maxCount
}
