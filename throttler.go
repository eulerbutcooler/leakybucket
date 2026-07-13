package main

import (
	"errors"
	"sync"
	"time"
)

var ErrBucketFull = errors.New("bucket full")

// Structs
type Throttler struct {
	outputCh chan *Msg
	bucket   *Bucket
	rate     time.Duration
	exit     chan struct{}
	wg       sync.WaitGroup
	once     sync.Once
}

type Bucket struct {
	buffer chan *Msg
}

type Msg struct {
	Name  string `json:"name"`
	Quote string `json:"quote"`
}

// Constructors
func NewBucket(size int) *Bucket {
	return &Bucket{
		buffer: make(chan *Msg, size),
	}
}

func NewThrottler(rate time.Duration, bucket *Bucket) *Throttler {
	return &Throttler{
		outputCh: make(chan *Msg),
		bucket:   bucket,
		rate:     rate,
	}
}

// Start Throttler
func (t *Throttler) Start() {
	t.exit = make(chan struct{})
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		t.leak()
	}()
}

// Stop Throttler
func (t *Throttler) Stop() {
	t.once.Do(func() { close(t.exit) })
	t.wg.Wait()
}

// Output
func (t *Throttler) Output() <-chan *Msg {
	return t.outputCh
}

// Pour
func (t *Throttler) Submit(m *Msg) error {
	select {
	case t.bucket.buffer <- m:
		return nil
	default:
		return ErrBucketFull
	}
}

// Leak
func (t *Throttler) leak() {
	tick := time.NewTicker(t.rate)
	defer tick.Stop()
	for {
		select {
		case <-t.exit:
			return
		case <-tick.C:
			select {
			case m := <-t.bucket.buffer:
				t.outputCh <- m
			default:
			}
		}
	}
}
