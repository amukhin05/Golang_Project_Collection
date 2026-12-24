// Package future provides a Future type that can be used to
// represent a value that will be available in the future.
package future

import (
	"net/rpc"
	"reflect"
	"strconv"
	"time"
)

// WeatherDataResult be used in GetWeatherData.
type WeatherDataResult struct {
	Value interface{}
	Err   error
}

// TemperatureRequest represents an RPC request with a station ID
type TemperatureRequest struct {
	StationID string
}

// TemperatureResponse represents an RPC response with the temperature value
type TemperatureResponse struct {
	Temperature float64
}

type Future struct {
	result chan interface{}
}

func NewFuture() *Future {
	return &Future{
		result: make(chan interface{}, 1),
	}
}

func (f *Future) CompleteFuture(res interface{}) {
	f.result <- res
	f.CloseFuture()
}

func (f *Future) GetResult() interface{} {
	return <-f.result
}

func (f *Future) CloseFuture() {
	close(f.result)
}

// Wait waits for the first n futures to return or for the timeout to expire,
// whichever happens first.
func Wait(futures []*Future, n int, timeout time.Duration, filter func(interface{}) bool) ([]interface{}, int) {
	results := make([]interface{}, 0)
	filtered := 0
	if n <= 0 || len(futures) == 0 {
		return results, filtered
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	cases := make([]reflect.SelectCase, 0, len(futures)+1)
	for _, f := range futures {
		cases = append(cases, reflect.SelectCase{
			Dir:  reflect.SelectRecv,
			Chan: reflect.ValueOf(f.result),
		})
	}
	cases = append(cases, reflect.SelectCase{
		Dir:  reflect.SelectRecv,
		Chan: reflect.ValueOf(timer.C),
	})
	for len(results) < n && len(cases) > 1 {
		chosen, value, ok := reflect.Select(cases)
		if chosen == len(cases)-1 {
			break
		}
		cases = append(cases[:chosen], cases[chosen+1:]...)
		var result interface{}
		if ok {
			result = value.Interface()
		}
		if filter == nil || filter(result) {
			results = append(results, result)
		} else {
			filtered++
		}
	}
	return results, filtered
}

// User Defined Function Logic

// GetWeatherData implementation which immediately returns a Future.
func GetWeatherData(client *rpc.Client, id int) *Future {
	future := NewFuture()
	go func() {
		request := TemperatureRequest{StationID: strconv.Itoa(id)}
		var response TemperatureResponse
		err := client.Call("WeatherService.GetTemperature", request, &response)
		result := WeatherDataResult{Value: response.Temperature, Err: err}
		future.CompleteFuture(result)
	}()
	return future
}

// coldWaveWarning is the filter function for the received weatherData.
// Should be used to keep only temperatures < 2 degrees Celsius.
func coldWaveWarning(res interface{}) bool {
	if res == nil {
		return false
	}
	res_unform, noerr := res.(WeatherDataResult)
	if !noerr {
		return false
	}
	if res_unform.Err != nil {
		return false
	}
	res_form, noerr := res_unform.Value.(float64)
	if !noerr {
		return false
	}
	return res_form < 2
}
