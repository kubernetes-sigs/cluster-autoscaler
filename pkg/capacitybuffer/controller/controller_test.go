/*
Copyright The Kubernetes Authors.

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

package controller

import (
	"context"
	"errors"
	"testing"

	"k8s.io/client-go/util/workqueue"
)

type namespaceReconcilerFunc func(ctx context.Context, namespace string) error

func (f namespaceReconcilerFunc) Reconcile(ctx context.Context, namespace string) error {
	return f(ctx, namespace)
}

func TestBufferController_ProcessNextItem(t *testing.T) {
	tests := []struct {
		name              string
		preCancel         bool
		cancelInReconcile bool
		reconcileErr      error
		wantCalls         int
		wantRequeues      int
	}{
		{
			name:         "pre_canceled_context_skips_reconcile",
			preCancel:    true,
			wantCalls:    0,
			wantRequeues: 0,
		},
		{
			name:              "mid_flight_cancellation_does_not_requeue",
			cancelInReconcile: true,
			reconcileErr:      context.Canceled,
			wantCalls:         1,
			wantRequeues:      0,
		},
		{
			name:         "non_canceled_error_requeues",
			reconcileErr: errors.New("transient error"),
			wantCalls:    1,
			wantRequeues: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.preCancel {
				cancel()
			}

			calls := 0
			q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
			t.Cleanup(q.ShutDown)
			bc := &bufferController{
				reconciler: namespaceReconcilerFunc(func(context.Context, string) error {
					calls++
					if tc.cancelInReconcile {
						cancel()
					}
					return tc.reconcileErr
				}),
				queue: q,
			}
			q.Add("ns-1")

			if !bc.processNextItem(ctx) {
				t.Fatalf("processNextItem() = false, want true while queue still had item")
			}
			if calls != tc.wantCalls {
				t.Errorf("Reconcile calls = %d, want %d", calls, tc.wantCalls)
			}
			if requeues := q.NumRequeues("ns-1"); requeues != tc.wantRequeues {
				t.Errorf("NumRequeues(ns-1) = %d, want %d", requeues, tc.wantRequeues)
			}
		})
	}
}
