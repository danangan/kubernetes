/*
Copyright 2016 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package retry

import (
	"context"
	stderrors "errors"
	"fmt"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
)

func TestRetryOnConflict(t *testing.T) {
	opts := wait.Backoff{Factor: 1.0, Steps: 3}
	conflictErr := errors.NewConflict(schema.GroupResource{Resource: "test"}, "other", nil)

	// never returns
	err := RetryOnConflict(opts, func() error {
		return conflictErr
	})
	if err != conflictErr {
		t.Errorf("unexpected error: %v", err)
	}

	// returns immediately
	i := 0
	err = RetryOnConflict(opts, func() error {
		i++
		return nil
	})
	if err != nil || i != 1 {
		t.Errorf("unexpected error: %v", err)
	}

	// returns immediately on error
	testErr := fmt.Errorf("some other error")
	err = RetryOnConflict(opts, func() error {
		return testErr
	})
	if err != testErr {
		t.Errorf("unexpected error: %v", err)
	}

	// keeps retrying
	i = 0
	err = RetryOnConflict(opts, func() error {
		if i < 2 {
			i++
			return errors.NewConflict(schema.GroupResource{Resource: "test"}, "other", nil)
		}
		return nil
	})
	if err != nil || i != 2 {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestRetryOnConflictPreservesContextErrorWithoutLastError(t *testing.T) {
	err := RetryOnConflict(DefaultBackoff, func() error {
		return context.Canceled
	})
	if !stderrors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestRetryOnConflictWithContext(t *testing.T) {
	opts := wait.Backoff{Factor: 1.0, Steps: 3, Duration: time.Millisecond}
	conflictErr := errors.NewConflict(schema.GroupResource{Resource: "test"}, "other", nil)

	// never returns
	err := RetryOnConflictWithContext(context.Background(), opts, func() error {
		return conflictErr
	})
	if err != conflictErr {
		t.Errorf("unexpected error: %v", err)
	}

	// returns immediately
	i := 0
	err = RetryOnConflictWithContext(context.Background(), opts, func() error {
		i++
		return nil
	})
	if err != nil || i != 1 {
		t.Errorf("unexpected error: %v", err)
	}

	// returns immediately on error
	testErr := fmt.Errorf("some other error")
	err = RetryOnConflictWithContext(context.Background(), opts, func() error {
		return testErr
	})
	if err != testErr {
		t.Errorf("unexpected error: %v", err)
	}

	// keeps retrying
	i = 0
	err = RetryOnConflictWithContext(context.Background(), opts, func() error {
		if i < 2 {
			i++
			return errors.NewConflict(schema.GroupResource{Resource: "test"}, "other", nil)
		}
		return nil
	})
	if err != nil || i != 2 {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestRetryOnConflictWithContextCancelled(t *testing.T) {
	opts := wait.Backoff{Factor: 1.0, Steps: 100, Duration: time.Hour}
	conflictErr := errors.NewConflict(schema.GroupResource{Resource: "test"}, "other", nil)

	ctx, cancel := context.WithCancel(context.Background())
	// cancel the context after the first retriable error occurs
	i := 0
	err := RetryOnConflictWithContext(ctx, opts, func() error {
		i++
		cancel()
		return conflictErr
	})
	if i != 1 {
		t.Errorf("expected fn to be called once, got %d", i)
	}
	// The wait should be interrupted and the last conflict error should be
	// returned instead of the context error
	if err != conflictErr {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestOnErrorWithContext(t *testing.T) {
	opts := wait.Backoff{Factor: 1.0, Steps: 3, Duration: time.Millisecond}
	testErr := fmt.Errorf("some error")

	// returns immediately on non-retriable error
	err := OnErrorWithContext(context.Background(), opts, func(err error) bool {
		return false
	}, func() error {
		return testErr
	})
	if err != testErr {
		t.Errorf("unexpected error: %v", err)
	}

	// honors the retriable predicate and keeps retrying
	i := 0
	err = OnErrorWithContext(context.Background(), opts, func(err error) bool {
		return errors.IsConflict(err)
	}, func() error {
		i++
		if i < 2 {
			return errors.NewConflict(schema.GroupResource{Resource: "test"}, "other", nil)
		}
		return nil
	})
	if err != nil || i != 2 {
		t.Errorf("unexpected error: %v", err)
	}

	// context cancellation interrupts the wait and returns the last retriable error
	ctx, cancel := context.WithCancel(context.Background())
	i = 0
	err = OnErrorWithContext(ctx, wait.Backoff{Factor: 1.0, Steps: 100, Duration: time.Hour}, func(err error) bool {
		return errors.IsConflict(err)
	}, func() error {
		i++
		cancel()
		return errors.NewConflict(schema.GroupResource{Resource: "test"}, "other", nil)
	})
	if i != 1 {
		t.Errorf("expected fn to be called once, got %d", i)
	}
	if !errors.IsConflict(err) {
		t.Errorf("expected a conflict error, got: %v", err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	cancel2()
	err = OnErrorWithContext(ctx2, DefaultBackoff, func(err error) bool {
		return false
	}, func() error {
		return fmt.Errorf("some error")
	})
	if !stderrors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got: %v", err)
	}
}

func TestOnErrorWithContextPreservesContextErrorWithoutLastError(t *testing.T) {
	err := OnErrorWithContext(context.Background(), DefaultBackoff, func(err error) bool {
		return false
	}, func() error {
		return context.Canceled
	})
	if !stderrors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestOnErrorWithContextImmediatelyCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := OnError(DefaultBackoff, func(err error) bool {
		return false
	}, func() error {
		return context.Canceled
	})
	// the legacy OnError path must not be affected by a cancelled parent context
	if !stderrors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	err = OnErrorWithContext(ctx, DefaultBackoff, func(err error) bool {
		return false
	}, func() error {
		return context.Canceled
	})
	if !stderrors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestOnErrorDelegatesToWithContext(t *testing.T) {
	opts := wait.Backoff{Factor: 1.0, Steps: 1}
	err := OnError(opts, func(err error) bool {
		return false
	}, func() error {
		return nil
	})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}
