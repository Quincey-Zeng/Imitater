package benchmark

import (
	"math/rand"
	"sync"
	"time"

	"github.com/gitferry/bamboo/config"
	"github.com/gitferry/bamboo/log"
)

var count uint64

// DB is general interface implemented by client to call client library
type DB interface {
	Init() error
	Write(key int, value []byte) error
	Stop() error
}

// DefaultBConfig returns a default benchmark config
func DefaultBConfig() config.Bconfig {
	return config.Bconfig{
		T:           60,
		N:           0,
		Throttle:    0,
		Concurrency: 1,
	}
}

// Benchmark is benchmarking tool that generates workload and collects operation history and latency
type Benchmark struct {
	db DB // read/write operation interface
	config.Bconfig
	*History

	rate      *Limiter
	latency   []time.Duration // latency per operation
	startTime time.Time
	counter   int
}

// NewBenchmark returns new Benchmark object given implementation of DB interface
func NewBenchmark(db DB) *Benchmark {
	b := new(Benchmark)
	b.db = db
	b.Bconfig = config.Configuration.Benchmark
	b.History = NewHistory()
	if b.Throttle > 0 {
		b.rate = NewLimiter(b.Throttle)
	}
	return b
}

// Run sends the configured workload and reports the latency of successful writes.
func (b *Benchmark) Run() {
	if err := b.db.Init(); err != nil {
		log.Errorf("cannot initialize benchmark database: %v", err)
		return
	}
	b.latency = nil
	concurrency := max(1, b.Concurrency)
	keys := make(chan int, concurrency)
	latencies := make(chan time.Duration, 1000)
	collected := make(chan struct{})
	go func() {
		defer close(collected)
		for latency := range latencies {
			b.latency = append(b.latency, latency)
		}
	}()

	var workers sync.WaitGroup
	workers.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func() {
			defer workers.Done()
			b.worker(keys, latencies)
		}()
	}

	b.startTime = time.Now()
	sent := 0
	if b.T > 0 {
		timer := time.NewTimer(time.Duration(b.T) * time.Second)
		defer timer.Stop()
	send:
		for {
			key := b.next()
			select {
			case <-timer.C:
				break send
			case keys <- key:
				sent++
			}
		}
	} else {
		for ; sent < b.N; sent++ {
			keys <- b.next()
		}
	}
	close(keys)
	workers.Wait()
	close(latencies)
	<-collected
	elapsed := time.Since(b.startTime)
	if err := b.db.Stop(); err != nil {
		log.Errorf("cannot stop benchmark database: %v", err)
	}
	stat := Statistic(b.latency)
	log.Infof("Concurrency = %d", concurrency)
	log.Infof("Benchmark Time = %v", elapsed)
	log.Infof("Throughput = %f", float64(stat.Size)/elapsed.Seconds())
	log.Infof("genCount: %d, sendCount: %d, confirmCount: %d", sent, sent, stat.Size)
	log.Info(stat)
}

func (b *Benchmark) worker(keys <-chan int, result chan<- time.Duration) {
	for key := range keys {
		value := make([]byte, config.GetConfig().PayloadSize)
		rand.Read(value)
		start := time.Now()
		if err := b.db.Write(key, value); err == nil {
			result <- time.Since(start)
		}
	}
}

// generates key based on distribution
func (b *Benchmark) next() int {
	var key int
	switch b.Distribution {
	case "uniform":
		key = int(count)
		count += uint64(config.GetConfig().N() - config.GetConfig().ByzNo)
	default:
		log.Fatalf("unknown distribution %s", b.Distribution)
	}

	if b.Throttle > 0 {
		b.rate.Wait()
	}

	return key
}
