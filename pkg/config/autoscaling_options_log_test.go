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

package config

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	logsapi "k8s.io/component-base/logs/api/v1"
	logsjson "k8s.io/component-base/logs/json"
	scheduler_config "k8s.io/kubernetes/pkg/scheduler/apis/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/gce/localssdsize"
)

func testLogOptions(schedulerConfig *scheduler_config.KubeSchedulerConfiguration) AutoscalingOptions {
	return AutoscalingOptions{
		NodeGroupDefaults: NodeGroupAutoscalingOptions{ScaleDownUnneededTime: 10 * time.Minute},
		MaxNodesTotal:     100,
		ExpanderNames:     "least-waste",
		SchedulerConfig:   schedulerConfig,
		GCEOptions: GCEOptions{
			ConcurrentRefreshes:      2,
			LocalSSDDiskSizeProvider: localssdsize.NewSimpleLocalSSDProvider(),
		},
	}
}

func TestLoggableAutoscalingOptionsString(t *testing.T) {
	for name, tc := range map[string]struct {
		schedulerConfig *scheduler_config.KubeSchedulerConfiguration
		wantPattern     string
	}{
		"default scheduler config": {
			wantPattern: `[{ ]SchedulerConfig:default[ }]`,
		},
		"custom scheduler config": {
			schedulerConfig: &scheduler_config.KubeSchedulerConfiguration{
				Profiles: []scheduler_config.KubeSchedulerProfile{{SchedulerName: "custom-scheduler-name"}},
			},
			wantPattern: `[{ ]SchedulerConfig:custom \(--scheduler-config-file\)[ }]`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := LoggableAutoscalingOptions(testLogOptions(tc.schedulerConfig)).String()
			assert.Regexp(t, tc.wantPattern, s)
			assert.Regexp(t, `[{ ]NodeGroupDefaults:\{[^}]*[{ ]ScaleDownUnneededTime:10m0s[ }]`, s)
			assert.Regexp(t, `[{ ]MaxNodesTotal:100[ }]`, s)
			assert.Regexp(t, `[{ ]ExpanderNames:least-waste[ }]`, s)
			assert.Regexp(t, `[{ ]GCEOptions:\{[^}]*ConcurrentRefreshes:2[ }]`, s)
			assert.NotContains(t, s, "LocalSSDDiskSizeProvider")
			assert.NotContains(t, s, "custom-scheduler-name")
		})
	}
}

func TestLoggableAutoscalingOptionsMarshalLog(t *testing.T) {
	for name, tc := range map[string]struct {
		schedulerConfig *scheduler_config.KubeSchedulerConfiguration
		want            string
	}{
		"default scheduler config": {
			want: schedulerConfigDefault,
		},
		"custom scheduler config": {
			schedulerConfig: &scheduler_config.KubeSchedulerConfiguration{
				Profiles: []scheduler_config.KubeSchedulerProfile{{SchedulerName: "custom-scheduler-name"}},
			},
			want: schedulerConfigCustom,
		},
	} {
		t.Run(name, func(t *testing.T) {
			// Structured loggers serialize the result of MarshalLog, so check its JSON form.
			marshalled, err := json.Marshal(LoggableAutoscalingOptions(testLogOptions(tc.schedulerConfig)).MarshalLog())
			require.NoError(t, err)
			assert.NotContains(t, string(marshalled), "custom-scheduler-name")

			var got map[string]any
			require.NoError(t, json.Unmarshal(marshalled, &got))
			assert.Equal(t, tc.want, got["SchedulerConfig"])
			assert.Equal(t, 100.0, got["MaxNodesTotal"])
			assert.Equal(t, "least-waste", got["ExpanderNames"])

			ngDefaults, ok := got["NodeGroupDefaults"].(map[string]any)
			require.True(t, ok, "NodeGroupDefaults should be a JSON object")
			assert.Equal(t, "10m0s", ngDefaults["ScaleDownUnneededTime"])

			gceOptions, ok := got["GCEOptions"].(map[string]any)
			require.True(t, ok, "GCEOptions should be a JSON object")
			assert.Equal(t, 2.0, gceOptions["ConcurrentRefreshes"])
			assert.NotContains(t, gceOptions, "LocalSSDDiskSizeProvider")
		})
	}
}

func TestLoggableAutoscalingOptionsJSONLogger(t *testing.T) {
	var buf bytes.Buffer
	logger, _ := logsjson.Factory{}.Create(
		*logsapi.NewLoggingConfiguration(),
		logsapi.LoggingOptions{InfoStream: &buf, ErrorStream: &buf},
	)
	logger.Info("Creating new static autoscaler", "opts", LoggableAutoscalingOptions(testLogOptions(nil)))

	var record map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &record))

	opts, ok := record["opts"].(map[string]any)
	require.True(t, ok, "opts should be logged as a JSON object, got %T (%v)", record["opts"], record["opts"])
	assert.Equal(t, schedulerConfigDefault, opts["SchedulerConfig"])
	assert.Equal(t, 100.0, opts["MaxNodesTotal"])
	assert.Equal(t, "least-waste", opts["ExpanderNames"])

	ngDefaults, ok := opts["NodeGroupDefaults"].(map[string]any)
	require.True(t, ok, "NodeGroupDefaults should be a JSON object")
	assert.Equal(t, "10m0s", ngDefaults["ScaleDownUnneededTime"])
}

func TestStructLogFieldsAllTypes(t *testing.T) {
	type nested struct {
		Name     string
		Duration time.Duration
	}
	type cyclic struct {
		Label string
		Next  *cyclic
	}
	type allTypes struct {
		unexported     string
		Int            int
		Float          float64
		Bool           bool
		Str            string
		Duration       time.Duration
		Timestamp      time.Time
		RenamedSched   *scheduler_config.KubeSchedulerConfiguration
		IntPtr         *int
		NilPtr         *int
		DurPtr         *time.Duration
		StructPtr      *nested
		Cyclic         *cyclic
		SliceOfStructs []nested
		SliceOfDurs    []time.Duration
		NilSlice       []string
		Array          [2]int
		MapOfDurs      map[string]time.Duration
		MapOfFuncs     map[string]func()
		NilMap         map[string]bool
		Iface          any
		Fn             func()
		Ch             chan int
		UnsafePtr      unsafe.Pointer
		Complex        complex128
	}

	intVal := 42
	durVal := 5 * time.Second
	cyc := &cyclic{Label: "loop"}
	cyc.Next = cyc
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	input := allTypes{
		unexported:   "hidden",
		Int:          7,
		Float:        1.5,
		Bool:         true,
		Str:          "hello",
		Duration:     2 * time.Minute,
		Timestamp:    ts,
		RenamedSched: &scheduler_config.KubeSchedulerConfiguration{Parallelism: 16},
		IntPtr:       &intVal,
		DurPtr:       &durVal,
		StructPtr:    &nested{Name: "ptr", Duration: 3 * time.Second},
		Cyclic:       cyc,
		SliceOfStructs: []nested{
			{Name: "s1", Duration: 4 * time.Second},
		},
		SliceOfDurs: []time.Duration{time.Second, 2 * time.Second},
		Array:       [2]int{10, 20},
		MapOfDurs:   map[string]time.Duration{"a": 10 * time.Second, "b": 20 * time.Second},
		MapOfFuncs:  map[string]func(){"f": func() {}},
		Iface:       "ignored-interface",
		Fn:          func() {},
		Ch:          make(chan int),
		UnsafePtr:   unsafe.Pointer(&intVal),
		Complex:     complex(1, 2),
	}

	fields := structLogFields(reflect.ValueOf(input), make(map[visitKey]bool))

	var b strings.Builder
	writeLogValue(&b, fields)
	text := b.String()

	assert.Regexp(t, `[{ ]Int:7[ }]`, text)
	assert.Regexp(t, `[{ ]Float:1\.5[ }]`, text)
	assert.Regexp(t, `[{ ]Bool:true[ }]`, text)
	assert.Regexp(t, `[{ ]Str:hello[ }]`, text)
	assert.Regexp(t, `[{ ]Duration:2m0s[ }]`, text)
	assert.Regexp(t, `[{ ]RenamedSched:custom \(--scheduler-config-file\)[ }]`, text)
	assert.Regexp(t, `[{ ]IntPtr:42[ }]`, text)
	assert.Regexp(t, `[{ ]NilPtr:<nil>[ }]`, text)
	assert.Regexp(t, `[{ ]DurPtr:5s[ }]`, text)
	assert.Regexp(t, `[{ ]StructPtr:\{Name:ptr Duration:3s\}[ }]`, text)
	assert.Regexp(t, `[{ ]Cyclic:\{Label:loop\}[ }]`, text)
	assert.Regexp(t, `[{ ]SliceOfStructs:\[\{Name:s1 Duration:4s\}\][ }]`, text)
	assert.Regexp(t, `[{ ]SliceOfDurs:\[1s 2s\][ }]`, text)
	assert.Regexp(t, `[{ ]NilSlice:\[\][ }]`, text)
	assert.Regexp(t, `[{ ]Array:\[10 20\][ }]`, text)
	assert.Regexp(t, `[{ ]MapOfDurs:map\[a:10s b:20s\][ }]`, text)
	assert.Regexp(t, `[{ ]MapOfFuncs:map\[\][ }]`, text)
	assert.Regexp(t, `[{ ]NilMap:map\[\][ }]`, text)
	assert.NotContains(t, text, "unexported")
	assert.NotContains(t, text, "Iface")
	assert.NotContains(t, text, "Fn:")
	assert.NotContains(t, text, "Ch:")
	assert.NotContains(t, text, "UnsafePtr")
	assert.NotContains(t, text, "Complex")
	assert.NotContains(t, text, "0x")

	marshalled, err := json.Marshal(toJSONValue(fields))
	require.NoError(t, err)

	var got map[string]any
	require.NoError(t, json.Unmarshal(marshalled, &got))
	assert.Equal(t, 7.0, got["Int"])
	assert.Equal(t, 1.5, got["Float"])
	assert.Equal(t, true, got["Bool"])
	assert.Equal(t, "hello", got["Str"])
	assert.Equal(t, "2m0s", got["Duration"])
	assert.Equal(t, ts.Format(time.RFC3339), got["Timestamp"])
	assert.Equal(t, schedulerConfigCustom, got["RenamedSched"])
	assert.Equal(t, 42.0, got["IntPtr"])
	assert.Nil(t, got["NilPtr"])
	assert.Equal(t, "5s", got["DurPtr"])
	assert.Equal(t, map[string]any{"Name": "ptr", "Duration": "3s"}, got["StructPtr"])
	assert.Equal(t, map[string]any{"Label": "loop"}, got["Cyclic"])
	assert.Equal(t, []any{map[string]any{"Name": "s1", "Duration": "4s"}}, got["SliceOfStructs"])
	assert.Equal(t, []any{"1s", "2s"}, got["SliceOfDurs"])
	assert.Nil(t, got["NilSlice"])
	assert.Equal(t, []any{10.0, 20.0}, got["Array"])
	assert.Equal(t, map[string]any{"a": "10s", "b": "20s"}, got["MapOfDurs"])
	assert.Equal(t, map[string]any{}, got["MapOfFuncs"])
	assert.Nil(t, got["NilMap"])
	for _, omitted := range []string{"unexported", "Iface", "Fn", "Ch", "UnsafePtr", "Complex"} {
		assert.NotContains(t, got, omitted)
	}
}

func TestStructLogFieldsEdgeCases(t *testing.T) {
	t.Run("non-finite floats", func(t *testing.T) {
		opts := AutoscalingOptions{
			NodeGroupDefaults: NodeGroupAutoscalingOptions{
				ScaleDownUtilizationThreshold:    math.NaN(),
				ScaleDownGpuUtilizationThreshold: math.Inf(1),
			},
			MaxTotalUnreadyPercentage: math.Inf(-1),
			KubeClientOpts:            KubeClientOptions{KubeClientQPS: float32(math.NaN())},
		}
		loggable := LoggableAutoscalingOptions(opts)

		marshalled, err := json.Marshal(loggable.MarshalLog())
		require.NoError(t, err)

		var got map[string]any
		require.NoError(t, json.Unmarshal(marshalled, &got))
		ngDefaults, ok := got["NodeGroupDefaults"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "NaN", ngDefaults["ScaleDownUtilizationThreshold"])
		assert.Equal(t, "+Inf", ngDefaults["ScaleDownGpuUtilizationThreshold"])
		assert.Equal(t, "-Inf", got["MaxTotalUnreadyPercentage"])
		kubeClientOpts, ok := got["KubeClientOpts"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "NaN", kubeClientOpts["KubeClientQPS"])

		text := loggable.String()
		assert.Regexp(t, `[{ ]ScaleDownUtilizationThreshold:NaN[ }]`, text)
		assert.Regexp(t, `[{ ]ScaleDownGpuUtilizationThreshold:\+Inf[ }]`, text)
		assert.Regexp(t, `[{ ]MaxTotalUnreadyPercentage:-Inf[ }]`, text)
		assert.Regexp(t, `[{ ]KubeClientQPS:NaN[ }]`, text)
	})

	t.Run("pointer to offset-0 struct field", func(t *testing.T) {
		type offsetZero struct {
			First    int
			FirstPtr *int
		}
		oz := &offsetZero{First: 42}
		oz.FirstPtr = &oz.First
		require.Equal(t, reflect.ValueOf(oz).Pointer(), reflect.ValueOf(oz.FirstPtr).Pointer())

		fields := structLogFields(reflect.ValueOf(struct{ S *offsetZero }{S: oz}), make(map[visitKey]bool))

		var b strings.Builder
		writeLogValue(&b, fields)
		assert.Equal(t, "{S:{First:42 FirstPtr:42}}", b.String())

		marshalled, err := json.Marshal(toJSONValue(fields))
		require.NoError(t, err)
		var got map[string]any
		require.NoError(t, json.Unmarshal(marshalled, &got))
		assert.Equal(t, map[string]any{"First": 42.0, "FirstPtr": 42.0}, got["S"])
	})

	t.Run("self-referential slice and map", func(t *testing.T) {
		type selfSlice []selfSlice
		type selfMap map[string]selfMap

		s := make(selfSlice, 1)
		s[0] = s
		m := selfMap{}
		m["self"] = m

		fields := structLogFields(reflect.ValueOf(struct {
			Slice selfSlice
			Map   selfMap
		}{Slice: s, Map: m}), make(map[visitKey]bool))

		var b strings.Builder
		writeLogValue(&b, fields)
		assert.Equal(t, "{Slice:[] Map:map[]}", b.String())

		marshalled, err := json.Marshal(toJSONValue(fields))
		require.NoError(t, err)
		var got map[string]any
		require.NoError(t, json.Unmarshal(marshalled, &got))
		assert.Equal(t, []any{}, got["Slice"])
		assert.Equal(t, map[string]any{}, got["Map"])
	})
}
