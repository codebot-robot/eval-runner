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

package ui

import (
	"context"
	"fmt"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type runRoutingReader struct {
	defaultReader client.Reader
	runReader     client.Reader
}

// NewRunRoutingReader returns a client.Reader that routes Run and RunList reads
// to runReader and all other object reads (such as Comparisons) to defaultReader.
// If runReader is nil, defaultReader is returned directly.
func NewRunRoutingReader(defaultReader, runReader client.Reader) client.Reader {
	if runReader == nil {
		return defaultReader
	}
	return &runRoutingReader{
		defaultReader: defaultReader,
		runReader:     runReader,
	}
}

func (reader *runRoutingReader) Get(ctx context.Context, key client.ObjectKey, object client.Object, getOptions ...client.GetOption) error {
	switch object.(type) {
	case *v1alpha1.Run:
		return reader.runReader.Get(ctx, key, object, getOptions...)
	default:
		if reader.defaultReader == nil {
			return fmt.Errorf("kubernetes reader unavailable for %T", object)
		}
		return reader.defaultReader.Get(ctx, key, object, getOptions...)
	}
}

func (reader *runRoutingReader) List(ctx context.Context, list client.ObjectList, listOptions ...client.ListOption) error {
	switch list.(type) {
	case *v1alpha1.RunList:
		return reader.runReader.List(ctx, list, listOptions...)
	default:
		if reader.defaultReader == nil {
			return fmt.Errorf("kubernetes reader unavailable for %T", list)
		}
		return reader.defaultReader.List(ctx, list, listOptions...)
	}
}
