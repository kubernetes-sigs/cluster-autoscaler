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

package klogx

import (
	"flag"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	klog "k8s.io/klog/v2"
)

// The quota size should follow the verbosity of the file that asks for the
// quota: -v, or a -vmodule entry for that file, not for defaults.go.
func TestLoggingQuotaFollowsCallerVerbosity(t *testing.T) {
	testCases := []struct {
		name      string
		v         string
		vmodule   string
		wantPods  int
		wantNodes int
	}{
		{
			name:      "-v=0 keeps the default limit",
			v:         "0",
			vmodule:   "",
			wantPods:  MaxPodsLogged,
			wantNodes: MaxNodesLogged,
		},
		{
			name:      "-v=4 keeps the default limit",
			v:         "4",
			vmodule:   "",
			wantPods:  MaxPodsLogged,
			wantNodes: MaxNodesLogged,
		},
		{
			name:      "-v=5 raises the limit",
			v:         "5",
			vmodule:   "",
			wantPods:  MaxPodsLoggedV5,
			wantNodes: MaxNodesLoggedV5,
		},
		{
			name:      "-vmodule for the caller's file raises the limit",
			v:         "0",
			vmodule:   "defaults_test=5",
			wantPods:  MaxPodsLoggedV5,
			wantNodes: MaxNodesLoggedV5,
		},
		{
			name:      "-vmodule for defaults.go keeps the default limit",
			v:         "0",
			vmodule:   "defaults=5",
			wantPods:  MaxPodsLogged,
			wantNodes: MaxNodesLogged,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			defer klog.CaptureState().Restore()
			// A local flag set reaches klog's flags without registering them
			// for the whole test binary.
			var fs flag.FlagSet
			klog.InitFlags(&fs)
			require.NoError(t, fs.Set("v", tc.v))
			require.NoError(t, fs.Set("vmodule", tc.vmodule))

			assert.Equal(t, tc.wantPods, PodsLoggingQuota().Left(), "PodsLoggingQuota().Left() with -v=%s -vmodule=%q", tc.v, tc.vmodule)
			assert.Equal(t, tc.wantNodes, NodesLoggingQuota().Left(), "NodesLoggingQuota().Left() with -v=%s -vmodule=%q", tc.v, tc.vmodule)
		})
	}
}
