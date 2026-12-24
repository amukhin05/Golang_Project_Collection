package dfutures

// test setup, adapted from the 6.824 raft tester.
// we grade with the original copy of this file, so if you change it for
// debugging make sure you still pass with the original.

import (
	crand "crypto/rand"
	"dfutures/labrpc"
	"encoding/base64"
	"fmt"
	"runtime"
	"sync"
	"testing"
)

func randstring(n int) string {
	b := make([]byte, 2*n)
	crand.Read(b)
	s := base64.URLEncoding.EncodeToString(b)
	return s[0:n]
}

type config struct {
	mu        sync.Mutex
	t         *testing.T
	net       *labrpc.Network
	n         int         // number of workers
	workers   []*DFWorker // protected by mu
	connected []bool      // whether each worker is on the network
	endnames  [][]string  // endnames[i][j] is the name of worker i's connection to worker j
}

var ncpuOnce sync.Once

// unreliable = RPCs get delayed a bit and ~10% of requests/replies are dropped.
// at the end of the test all workers get killed and the net is shut down so
// nothing leaks into the next test
func makeConfig(t *testing.T, n int, unreliable bool) *config {
	ncpuOnce.Do(func() {
		if runtime.NumCPU() < 2 {
			fmt.Printf("warning: only one CPU, which may conceal locking bugs\n")
		}
	})
	runtime.GOMAXPROCS(4)

	cfg := &config{}
	cfg.t = t
	cfg.net = labrpc.MakeNetwork()
	cfg.n = n
	cfg.workers = make([]*DFWorker, n)
	cfg.connected = make([]bool, n)
	cfg.endnames = make([][]string, n)

	cfg.setUnreliable(unreliable)

	for i := 0; i < n; i++ {
		cfg.startWorker(i)
	}
	for i := 0; i < n; i++ {
		cfg.connect(i)
	}

	t.Cleanup(cfg.cleanup)

	return cfg
}

func (cfg *config) cleanup() {
	cfg.mu.Lock()
	for _, w := range cfg.workers {
		if w != nil {
			w.Kill()
		}
	}
	cfg.mu.Unlock()
	cfg.net.Cleanup()
}

// create worker i and add it to the net (doesn't connect it)
func (cfg *config) startWorker(i int) {
	// a fresh set of outgoing ClientEnd names
	cfg.endnames[i] = make([]string, cfg.n)
	for j := 0; j < cfg.n; j++ {
		cfg.endnames[i][j] = randstring(20)
	}

	// a fresh set of ClientEnds
	ends := make([]*labrpc.ClientEnd, cfg.n)
	for j := 0; j < cfg.n; j++ {
		ends[j] = cfg.net.MakeEnd(cfg.endnames[i][j])
		cfg.net.Connect(cfg.endnames[i][j], j)
	}

	dfw := MakeWorker(i, ends)

	cfg.mu.Lock()
	cfg.workers[i] = dfw
	cfg.mu.Unlock()

	svc := labrpc.MakeService(dfw)
	srv := labrpc.MakeServer()
	srv.AddService(svc)
	cfg.net.AddServer(i, srv)
}

// attach worker i to the net.
func (cfg *config) connect(i int) {
	cfg.connected[i] = true

	// outgoing ClientEnds
	for j := 0; j < cfg.n; j++ {
		if cfg.connected[j] {
			endname := cfg.endnames[i][j]
			cfg.net.Enable(endname, true)
		}
	}

	// incoming ClientEnds
	for j := 0; j < cfg.n; j++ {
		if cfg.connected[j] {
			endname := cfg.endnames[j][i]
			cfg.net.Enable(endname, true)
		}
	}
}

// detach worker i from the net.
func (cfg *config) disconnect(i int) {
	cfg.connected[i] = false

	// outgoing ClientEnds
	for j := 0; j < cfg.n; j++ {
		if cfg.endnames[i] != nil {
			endname := cfg.endnames[i][j]
			cfg.net.Enable(endname, false)
		}
	}

	// incoming ClientEnds
	for j := 0; j < cfg.n; j++ {
		if cfg.endnames[j] != nil {
			endname := cfg.endnames[j][i]
			cfg.net.Enable(endname, false)
		}
	}
}

func (cfg *config) setUnreliable(unreliable bool) {
	cfg.net.Reliable(!unreliable)
}
