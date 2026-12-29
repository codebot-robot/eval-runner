// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package scoped

import (
	"bytes"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"k8s.io/klog/v2/textlogger"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
)

func TestLog(t *testing.T) {
	t.Run("default fallback", func(t *testing.T) {
		defaultLogger := Log(t.Context())
		if defaultLogger.GetSink() == nil {
			t.Fatal("Log(ctx) returned a logger with nil sink")
		}
		defaultLogger.V(1).Info("default logger check")
	})

	t.Run("round-trip attachment", func(t *testing.T) {
		custom := logr.Discard()
		ctx := WithLog(t.Context(), custom)
		if got := Log(ctx); got != custom {
			t.Errorf("Log(ctx) = %v, want %v", got, custom)
		}
	})

	t.Run("controller-runtime IntoContext compatibility", func(t *testing.T) {
		var buffer bytes.Buffer
		attached := textlogger.NewLogger(textlogger.NewConfig(textlogger.Output(&buffer))).
			WithValues("reconcileID", "req-42")
		ctx := ctrllog.IntoContext(t.Context(), attached)

		Log(ctx).Info("reconciling run")

		output := buffer.String()
		if !strings.Contains(output, "reconciling run") || !strings.Contains(output, `reconcileID="req-42"`) {
			t.Errorf("unexpected log output: %q", output)
		}
	})
}
