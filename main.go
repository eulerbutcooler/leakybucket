package main

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"
)

var throttler *Throttler

func meow(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var m Msg
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	if err := throttler.Submit(&m); err != nil {
		if errors.Is(err, ErrBucketFull) {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "rate limit", http.StatusTooManyRequests)
			return
		}
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func main() {
	bucket := NewBucket(25)
	throttler = NewThrottler(100*time.Millisecond, bucket)
	throttler.Start()
	defer throttler.Stop()
	go func() {
		for m := range throttler.Output() {
			log.Printf("processed: name:%s quote:%s\n", m.Name, m.Quote)
		}
	}()
	mux := http.NewServeMux()
	mux.HandleFunc("/meow", meow)
	http.ListenAndServe(":4444", mux)
}
