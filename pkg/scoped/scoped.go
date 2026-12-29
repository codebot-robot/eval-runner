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

// Package scoped carries context-backed structured loggers across the application.
package scoped

import (
	"context"

	"github.com/go-logr/logr"
	"k8s.io/klog/v2"
)

// Log retrieves the structured logger from ctx, falling back to the default klog logger when unset.
func Log(ctx context.Context) logr.Logger {
	return klog.FromContext(ctx)
}

// WithLog returns a derived context carrying logger.
func WithLog(ctx context.Context, logger logr.Logger) context.Context {
	return klog.NewContext(ctx, logger)
}
