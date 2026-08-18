package interceptor

import (
	"context"
	"encoding/hex"
	"errors"
	"testing"
	"time"
)

type fakeRedisExecutor struct {
	value any
	err   error
}

func (f fakeRedisExecutor) EvalCtx(
	context.Context,
	string,
	[]string,
	...any,
) (any, error) {
	return f.value, f.err
}

func TestNewOwnerToken(t *testing.T) {
	first, err := NewOwnerToken()
	if err != nil {
		t.Fatalf("NewOwnerToken() error = %v", err)
	}
	second, err := NewOwnerToken()
	if err != nil {
		t.Fatalf("NewOwnerToken() second error = %v", err)
	}
	if first == second {
		t.Fatal("NewOwnerToken() returned duplicate tokens")
	}
	decoded, err := hex.DecodeString(first)
	if err != nil {
		t.Fatalf("token is not hex: %v", err)
	}
	if len(decoded) != 32 {
		t.Fatalf("token bytes = %d, want 32", len(decoded))
	}
}

func TestDurationSeconds(t *testing.T) {
	tests := []struct {
		name     string
		duration time.Duration
		want     int
		wantErr  bool
	}{
		{name: "whole second", duration: time.Second, want: 1},
		{name: "round up", duration: time.Second + time.Nanosecond, want: 2},
		{name: "zero", duration: 0, wantErr: true},
		{name: "negative", duration: -time.Second, wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := durationSeconds(test.duration)
			if (err != nil) != test.wantErr {
				t.Fatalf("durationSeconds() error = %v, wantErr %t", err, test.wantErr)
			}
			if got != test.want {
				t.Fatalf("durationSeconds() = %d, want %d", got, test.want)
			}
		})
	}
}

func TestRedisIdempotencyStoreAcquireStates(t *testing.T) {
	tests := []struct {
		name        string
		value       any
		wantState   IdempotencyState
		wantPayload string
		wantErr     bool
	}{
		{name: "acquired", value: []any{"acquired"}, wantState: IdempotencyStateAcquired},
		{name: "processing", value: []any{"processing"}, wantState: IdempotencyStateProcessing},
		{name: "conflict", value: []any{"conflict"}, wantState: IdempotencyStateConflict},
		{name: "completed", value: []any{"completed", "payload"}, wantState: IdempotencyStateCompleted, wantPayload: "payload"},
		{name: "unknown", value: []any{"invalid"}, wantErr: true},
		{name: "malformed", value: "acquired", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &RedisIdempotencyStore{
				redis:         fakeRedisExecutor{value: test.value},
				leaseSeconds:  1,
				resultSeconds: 1,
			}
			got, err := store.Acquire(t.Context(), "key", "hash", "token")
			if (err != nil) != test.wantErr {
				t.Fatalf("Acquire() error = %v, wantErr %t", err, test.wantErr)
			}
			if got.State != test.wantState {
				t.Fatalf("Acquire() state = %d, want %d", got.State, test.wantState)
			}
			if string(got.Payload) != test.wantPayload {
				t.Fatalf("Acquire() payload = %q, want %q", got.Payload, test.wantPayload)
			}
		})
	}
}

func TestRedisIdempotencyStoreOwnership(t *testing.T) {
	tests := []struct {
		name    string
		value   any
		wantErr error
	}{
		{name: "owned", value: int64(1)},
		{name: "lost", value: int64(0), wantErr: ErrOwnershipLost},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &RedisIdempotencyStore{
				redis:         fakeRedisExecutor{value: test.value},
				leaseSeconds:  1,
				resultSeconds: 1,
			}
			err := store.Complete(t.Context(), "key", "hash", "token", []byte("payload"))
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("Complete() error = %v, want %v", err, test.wantErr)
			}
		})
	}
}
