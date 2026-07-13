package main

import (
	"errors"
	"testing"
	"time"
)

func newTestThrottler(t *testing.T, capacity int, rate time.Duration) *Throttler {
	t.Helper()
	bucket := NewBucket(capacity)
	tt := NewThrottler(rate, bucket)
	tt.Start()
	t.Cleanup(tt.Stop)
	return tt
}

func TestSteadyDrip(t *testing.T) {
	tt := newTestThrottler(t, 10, 10*time.Millisecond)

	msgs := []*Msg{
		{Name: "a", Quote: "first"},
		{Name: "b", Quote: "second"},
		{Name: "c", Quote: "third"},
	}

	for _, m := range msgs {
		if err := tt.Submit(m); err != nil {
			t.Fatalf("Submit failed unexpectedly: %v", err)
		}
	}

	var got []*Msg
	for i := range msgs {
		select {
		case m := <-tt.Output():
			got = append(got, m)
		case <-time.After(1 * time.Second):
			t.Fatalf("timed out waiting for message %d", i)
		}
	}
	if len(got) != len(msgs) {
		t.Fatalf("expected %d messages, got %d", len(msgs), len(got))
	}

	for i, m := range got {
		if m.Name != msgs[i].Name || m.Quote != msgs[i].Quote {
			t.Errorf("message %d: expected %+v, got %+v", i, msgs[i], m)
		}
	}
}

func TestOverflow(t *testing.T) {
	bucket := NewBucket(5)
	tt := NewThrottler(10*time.Millisecond, bucket)
	msgs := []*Msg{
		{Name: "a", Quote: "first"},
		{Name: "b", Quote: "second"},
		{Name: "c", Quote: "third"},
		{Name: "d", Quote: "fourth"},
		{Name: "e", Quote: "fifth"},
		{Name: "f", Quote: "sixth"},
		{Name: "g", Quote: "seventh"},
		{Name: "h", Quote: "eighth"},
		{Name: "i", Quote: "ninth"},
	}

	var accepted, rejected int

	for _, m := range msgs {
		err := tt.Submit(m)
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, ErrBucketFull):
			rejected++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if accepted != 5 {
		t.Errorf("expected 5 accepted, got %d", accepted)
	}
	if rejected != 4 {
		t.Errorf("expected 4 rejected, got %d", rejected)
	}
}

func TestDrain(t *testing.T) {
	tt := newTestThrottler(t, 5, 10*time.Millisecond)
	msgs := []*Msg{
		{Name: "a", Quote: "first"},
		{Name: "b", Quote: "second"},
		{Name: "c", Quote: "third"},
		{Name: "d", Quote: "fourth"},
		{Name: "e", Quote: "fifth"},
	}
	for _, m := range msgs {
		if err := tt.Submit(m); err != nil {
			t.Fatalf("fill failed unexpectedly: %v", err)
		}
	}
	var got []*Msg
	for i := range msgs {
		select {
		case m := <-tt.Output():
			got = append(got, m)
		case <-time.After(1 * time.Second):
			t.Fatalf("timed out waiting for message %d", i)
		}
	}

	if len(got) != len(msgs) {
		t.Fatalf("expected %d messages, got %d", len(msgs), len(got))
	}
	for i, m := range got {
		if m.Name != msgs[i].Name || m.Quote != msgs[i].Quote {
			t.Errorf("message %d: expected %+v, got %+v", i, msgs[i], m)
		}
	}
}
