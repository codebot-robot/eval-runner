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

package main

import (
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"
)

func TestRunCodeGenerator(t *testing.T) {
	tsFile := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("google/protobuf/timestamp.proto"),
		Package: proto.String("google.protobuf"),
		Syntax:  proto.String("proto3"),
		Options: &descriptorpb.FileOptions{
			GoPackage: proto.String("google.golang.org/protobuf/types/known/timestamppb"),
		},
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("Timestamp"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("seconds"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()},
					{Name: proto.String("nanos"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()},
				},
			},
		},
	}

	sampleFile := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("proto/v1alpha1/sample.proto"),
		Package:    proto.String("sample.v1alpha1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"google/protobuf/timestamp.proto"},
		Options: &descriptorpb.FileOptions{
			GoPackage: proto.String("example.com/sample/proto/v1alpha1"),
		},
		EnumType: []*descriptorpb.EnumDescriptorProto{
			{
				Name: proto.String("WidgetRole"),
				Value: []*descriptorpb.EnumValueDescriptorProto{
					{Name: proto.String("WIDGET_ROLE_UNSPECIFIED"), Number: proto.Int32(0)},
					{Name: proto.String("WIDGET_ROLE_USER"), Number: proto.Int32(1)},
					{Name: proto.String("WIDGET_ROLE_SYSTEM"), Number: proto.Int32(2)},
				},
			},
			{
				Name: proto.String("UnreachableEnum"),
				Value: []*descriptorpb.EnumValueDescriptorProto{
					{Name: proto.String("UNREACHABLE_ENUM_UNSPECIFIED"), Number: proto.Int32(0)},
				},
			},
		},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("ObjectMeta")},
			{Name: proto.String("ListMeta")},
			{Name: proto.String("ExternalTokens")},
			{
				Name: proto.String("WidgetSpec"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:     proto.String("eval_id"),
						JsonName: proto.String("evalID"),
						Number:   proto.Int32(1),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
					},
					{
						Name:     proto.String("role"),
						JsonName: proto.String("role"),
						Number:   proto.Int32(2),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_ENUM.Enum(),
						TypeName: proto.String(".sample.v1alpha1.WidgetRole"),
					},
					{
						Name:     proto.String("started_at"),
						JsonName: proto.String("startedAt"),
						Number:   proto.Int32(3),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
						TypeName: proto.String(".google.protobuf.Timestamp"),
					},
					{
						Name:     proto.String("tokens"),
						JsonName: proto.String("tokens"),
						Number:   proto.Int32(4),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
						TypeName: proto.String(".sample.v1alpha1.ExternalTokens"),
					},
				},
			},
			{
				Name: proto.String("Widget"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("metadata"), JsonName: proto.String("metadata"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".sample.v1alpha1.ObjectMeta")},
					{Name: proto.String("spec"), JsonName: proto.String("spec"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".sample.v1alpha1.WidgetSpec")},
				},
			},
			{
				Name: proto.String("WidgetList"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("metadata"), JsonName: proto.String("metadata"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".sample.v1alpha1.ListMeta")},
					{Name: proto.String("items"), JsonName: proto.String("items"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".sample.v1alpha1.Widget")},
				},
			},
			{Name: proto.String("UnreachableEnvelope")},
		},
		SourceCodeInfo: &descriptorpb.SourceCodeInfo{
			Location: []*descriptorpb.SourceCodeInfo_Location{
				{Path: []int32{5, 0, 2, 1}, Span: []int32{1, 0, 1}, LeadingComments: proto.String(" +k8s:crd:value=user")},
				{Path: []int32{4, 3, 2, 0}, Span: []int32{2, 0, 1}, LeadingComments: proto.String(" +optional")},
				{Path: []int32{4, 3, 2, 2}, Span: []int32{3, 0, 1}, LeadingComments: proto.String(` +optional
 +k8s:crd:type=metav1.MicroTime`)},
				{Path: []int32{4, 3, 2, 3}, Span: []int32{4, 0, 1}, LeadingComments: proto.String(" +optional")},
				{Path: []int32{4, 4}, Span: []int32{5, 0, 1}, LeadingComments: proto.String(` Widget is a test CRD.
 +kubebuilder:object:root=true
 +kubebuilder:subresource:status`)},
				{Path: []int32{4, 5}, Span: []int32{6, 0, 1}, LeadingComments: proto.String(" +kubebuilder:object:root=true")},
			},
		},
	}

	opt := "package=v1alpha1,external_type=sample.v1alpha1.ExternalTokens=EvalTokens"
	request := &pluginpb.CodeGeneratorRequest{
		FileToGenerate: []string{"proto/v1alpha1/sample.proto"},
		Parameter:      &opt,
		ProtoFile:      []*descriptorpb.FileDescriptorProto{tsFile, sampleFile},
	}

	response, err := runCodeGenerator(request)
	if err != nil {
		t.Fatalf("runCodeGenerator: %v", err)
	}
	if response.GetError() != "" {
		t.Fatalf("unexpected generator error: %s", response.GetError())
	}
	if len(response.File) != 1 {
		t.Fatalf("generated %d files, want 1", len(response.File))
	}

	generated := response.File[0]
	if got := generated.GetName(); got != "sample_crd.pb.go" {
		t.Errorf("generated filename = %q, want %q", got, "sample_crd.pb.go")
	}

	content := generated.GetContent()
	if _, err := parser.ParseFile(token.NewFileSet(), generated.GetName(), content, parser.ParseComments); err != nil {
		t.Fatalf("generated Go source failed to parse: %v", err)
	}

	for _, want := range []string{
		"package v1alpha1",
		`WidgetRoleUser WidgetRole = "user"`,
		`WidgetRoleSystem WidgetRole = "System"`,
		"`" + `json:"evalID,omitempty"` + "`",
		"`" + `json:"role"` + "`",
		"`" + `json:"startedAt,omitempty"` + "`",
		"`" + `json:"tokens,omitempty"` + "`",
		"EvalID",
		"*metav1.MicroTime",
		"*EvalTokens",
		"metav1.TypeMeta",
		"metav1.ObjectMeta",
		"metav1.ListMeta",
		"func (in *Widget) DeepCopyObject() runtime.Object",
		"func (in *WidgetList) DeepCopyObject() runtime.Object",
		"SchemeBuilder.Register(&Widget{}, &WidgetList{})",
	} {
		if !strings.Contains(content, want) {
			t.Errorf("generated file missing %q", want)
		}
	}

	for _, unwanted := range []string{
		"UnreachableEnum",
		"UnreachableEnvelope",
		"WIDGET_ROLE_UNSPECIFIED",
		"+k8s:crd:",
	} {
		if strings.Contains(content, unwanted) {
			t.Errorf("generated file unexpectedly contains %q", unwanted)
		}
	}
}
