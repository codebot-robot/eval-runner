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
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func protoField(name string, number int32, fieldType descriptorpb.FieldDescriptorProto_Type, jsonName string) *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{
		Name: proto.String(name), Number: proto.Int32(number),
		Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: fieldType.Enum(),
		JsonName: proto.String(jsonName),
	}
}

func optionalScalarField(message *descriptorpb.DescriptorProto, name string, number int32, fieldType descriptorpb.FieldDescriptorProto_Type, jsonName string) *descriptorpb.FieldDescriptorProto {
	oneofIndex := int32(len(message.OneofDecl))
	message.OneofDecl = append(message.OneofDecl, &descriptorpb.OneofDescriptorProto{Name: proto.String("_" + name)})
	field := protoField(name, number, fieldType, jsonName)
	field.Proto3Optional, field.OneofIndex = proto.Bool(true), proto.Int32(oneofIndex)
	return field
}

func messageField(name string, number int32, typeName string) *descriptorpb.FieldDescriptorProto {
	field := protoField(name, number, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, name)
	field.TypeName = proto.String(typeName)
	return field
}

func commentLocation(path []int32, lines ...string) *descriptorpb.SourceCodeInfo_Location {
	var buffer bytes.Buffer
	for _, line := range lines {
		fmt.Fprintln(&buffer, line)
	}
	return &descriptorpb.SourceCodeInfo_Location{Path: path, Span: []int32{0, 0, 0}, LeadingComments: proto.String(buffer.String())}
}

func testProtoFile(name string, dependencies []string, messages []*descriptorpb.DescriptorProto, locations ...*descriptorpb.SourceCodeInfo_Location) *descriptorpb.FileDescriptorProto {
	return &descriptorpb.FileDescriptorProto{
		Name: proto.String(name), Package: proto.String("evalrunner.v1alpha1"), Syntax: proto.String("proto3"),
		Dependency:     dependencies,
		Options:        &descriptorpb.FileOptions{GoPackage: proto.String("github.com/gke-labs/eval-runner/proto/v1alpha1")},
		MessageType:    messages,
		SourceCodeInfo: &descriptorpb.SourceCodeInfo{Location: locations},
	}
}

func writeDescriptorSet(t *testing.T, files ...*descriptorpb.FileDescriptorProto) string {
	t.Helper()
	descriptorSet := &descriptorpb.FileDescriptorSet{
		File: append([]*descriptorpb.FileDescriptorProto{
			protodesc.ToFileDescriptorProto(timestamppb.File_google_protobuf_timestamp_proto),
		}, files...),
	}
	data, err := proto.Marshal(descriptorSet)
	if err != nil {
		t.Fatalf("marshaling FileDescriptorSet: %v", err)
	}
	path := filepath.Join(t.TempDir(), "test.pb")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("writing FileDescriptorSet: %v", err)
	}
	return path
}

func assertContainsNormalized(t *testing.T, source string, snippets ...string) {
	t.Helper()
	normalized := strings.Join(strings.Fields(source), " ")
	for _, snippet := range snippets {
		if !strings.Contains(normalized, snippet) {
			t.Errorf("generated output missing %q", snippet)
		}
	}
}

func commonAndSampleDescriptors() (*descriptorpb.FileDescriptorProto, *descriptorpb.FileDescriptorProto) {
	commonFile := testProtoFile("proto/v1alpha1/common.proto", []string{"google/protobuf/timestamp.proto"}, []*descriptorpb.DescriptorProto{
		{Name: proto.String("ObjectMeta"), Field: []*descriptorpb.FieldDescriptorProto{
			protoField("name", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, "name"),
			messageField("creation_timestamp", 2, ".google.protobuf.Timestamp"),
		}},
		{Name: proto.String("EvalTokens"), Field: []*descriptorpb.FieldDescriptorProto{
			protoField("input", 1, descriptorpb.FieldDescriptorProto_TYPE_INT64, "input"),
		}},
	})
	spec := &descriptorpb.DescriptorProto{Name: proto.String("SampleSpec")}
	counts := protoField("counts", 6, descriptorpb.FieldDescriptorProto_TYPE_INT32, "counts")
	counts.Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
	spec.Field = []*descriptorpb.FieldDescriptorProto{
		optionalScalarField(spec, "limit", 1, descriptorpb.FieldDescriptorProto_TYPE_INT32, "limit"),
		optionalScalarField(spec, "seed", 2, descriptorpb.FieldDescriptorProto_TYPE_INT64, "seed"),
		optionalScalarField(spec, "cost_usd", 3, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, "costUSD"),
		protoField("weight", 4, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, "weight"),
		protoField("samples", 5, descriptorpb.FieldDescriptorProto_TYPE_INT32, "samples"),
		counts,
		optionalScalarField(spec, "custom_tag", 7, descriptorpb.FieldDescriptorProto_TYPE_INT32, "customTag"),
	}
	sampleFile := testProtoFile("proto/v1alpha1/sample.proto", []string{"proto/v1alpha1/common.proto"}, []*descriptorpb.DescriptorProto{
		spec,
		{Name: proto.String("Sample"), Field: []*descriptorpb.FieldDescriptorProto{
			messageField("metadata", 1, ".evalrunner.v1alpha1.ObjectMeta"),
			messageField("spec", 2, ".evalrunner.v1alpha1.SampleSpec"),
		}},
	},
		commentLocation([]int32{4, 0, 2, 0}, " +optional", " +k8s:crd:type=int"),
		commentLocation([]int32{4, 0, 2, 4}, " +optional", " +k8s:crd:type=int", " +k8s:crd:omitempty=false"),
		commentLocation([]int32{4, 0, 2, 5}, " +optional", " +k8s:crd:type=int"),
		commentLocation([]int32{4, 0, 2, 6}, " +optional", " +k8s:crd:name=CustomHTTPCode", " +k8s:crd:type=int"),
		commentLocation([]int32{4, 1}, " +kubebuilder:object:root=true"),
	)
	return commonFile, sampleFile
}

func TestSnakeToPascalAcronyms(t *testing.T) {
	testCases := map[string]string{
		"id": "ID", "eval_ids": "EvalIDs", "url": "URL", "pod_uid": "PodUID",
		"cost_usd": "CostUSD", "success_rate_ci": "SuccessRateCI", "success_rate_sd": "SuccessRateSD",
		"gcp_project": "GCPProject", "gke_cluster": "GKECluster", "github_check_run": "GitHubCheckRun",
	}
	for input, want := range testCases {
		if got := snakeToPascal(input); got != want {
			t.Errorf("snakeToPascal(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestGenerateCRDDirectives(t *testing.T) {
	commonFile, sampleFile := commonAndSampleDescriptors()
	descriptorPath := writeDescriptorSet(t, commonFile, sampleFile)
	outputDirectory := t.TempDir()
	if err := runFromDescriptorSet(descriptorPath, "proto/v1alpha1/sample.proto", outputDirectory, "package=v1alpha1"); err != nil {
		t.Fatalf("runFromDescriptorSet(crd): %v", err)
	}
	content, err := os.ReadFile(filepath.Join(outputDirectory, "sample_crd.pb.go"))
	if err != nil {
		t.Fatalf("reading generated CRD file: %v", err)
	}
	generated := string(content)
	assertContainsNormalized(t, generated,
		`Limit *int `+"`"+`json:"limit,omitempty"`+"`",
		`Seed *int64 `+"`"+`json:"seed,omitempty"`+"`",
		`CostUSD *float64 `+"`"+`json:"costUSD,omitempty"`+"`",
		`Weight float64 `+"`"+`json:"weight"`+"`",
		`Samples int `+"`"+`json:"samples"`+"`",
		`Counts []int `+"`"+`json:"counts,omitempty"`+"`",
		`CustomHTTPCode *int `+"`"+`json:"customTag,omitempty"`+"`",
		`&in.CustomHTTPCode, &out.CustomHTTPCode`, `*out = new(int)`, `*out = make([]int, len(*in))`,
	)
	if strings.Contains(generated, "+k8s:crd:") {
		t.Errorf("sample_crd.pb.go leaked internal +k8s:crd: marker")
	}
}

func TestGenerateProtoJSONCommonAndImportingFile(t *testing.T) {
	commonFile, sampleFile := commonAndSampleDescriptors()
	descriptorPath := writeDescriptorSet(t, commonFile, sampleFile)
	outputDirectory := t.TempDir()
	const options = "mode=proto-json,api_version=evalrunner.gke-labs.dev/v1alpha1"
	for _, filePath := range []string{"proto/v1alpha1/common.proto", "proto/v1alpha1/sample.proto"} {
		if err := runFromDescriptorSet(descriptorPath, filePath, outputDirectory, options); err != nil {
			t.Fatalf("runFromDescriptorSet(%s): %v", filePath, err)
		}
	}
	commonContent, err := os.ReadFile(filepath.Join(outputDirectory, "common_json.pb.go"))
	if err != nil {
		t.Fatalf("reading common_json.pb.go: %v", err)
	}
	assertContainsNormalized(t, string(commonContent),
		"type k8sTimestamp struct", "func (m *ObjectMeta) MarshalJSON()", "func (m *EvalTokens) MarshalJSON()",
	)
	sampleContent, err := os.ReadFile(filepath.Join(outputDirectory, "sample_json.pb.go"))
	if err != nil {
		t.Fatalf("reading sample_json.pb.go: %v", err)
	}
	sampleCode := string(sampleContent)
	for _, forbidden := range []string{"type k8sTimestamp struct", `"fmt"`, `"time"`} {
		if strings.Contains(sampleCode, forbidden) {
			t.Errorf("sample_json.pb.go unexpectedly contained %q", forbidden)
		}
	}
	assertContainsNormalized(t, sampleCode,
		`Limit *int32 `+"`"+`json:"limit,omitempty"`+"`",
		`Seed *int64 `+"`"+`json:"seed,omitempty"`+"`",
		`CostUsd *float64 `+"`"+`json:"costUSD,omitempty"`+"`",
		`Weight float64 `+"`"+`json:"weight"`+"`",
		`Samples int32 `+"`"+`json:"samples"`+"`",
	)
}

func TestInvalidDirectivesReturnError(t *testing.T) {
	commonFile, _ := commonAndSampleDescriptors()
	testCases := []struct{ name, comment, mode, wantErr string }{
		{"invalid omitempty crd", " +k8s:crd:omitempty=maybe", "package=v1alpha1", "invalid +k8s:crd:omitempty"},
		{"invalid omitempty proto-json", " +k8s:crd:omitempty=yes", "mode=proto-json,api_version=evalrunner.gke-labs.dev/v1alpha1", "invalid +k8s:crd:omitempty"},
		{"empty name", " +k8s:crd:name=", "package=v1alpha1", "empty +k8s:crd:name"},
		{"empty type", " +k8s:crd:type=", "package=v1alpha1", "empty +k8s:crd:type"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			invalidFile := testProtoFile("proto/v1alpha1/invalid.proto", []string{"proto/v1alpha1/common.proto"}, []*descriptorpb.DescriptorProto{{
				Name: proto.String("Invalid"),
				Field: []*descriptorpb.FieldDescriptorProto{
					messageField("metadata", 1, ".evalrunner.v1alpha1.ObjectMeta"),
					protoField("value", 2, descriptorpb.FieldDescriptorProto_TYPE_INT32, "value"),
				},
			}}, commentLocation([]int32{4, 0}, " +kubebuilder:object:root=true"), commentLocation([]int32{4, 0, 2, 1}, testCase.comment))
			err := runFromDescriptorSet(writeDescriptorSet(t, commonFile, invalidFile), "proto/v1alpha1/invalid.proto", t.TempDir(), testCase.mode)
			if err == nil || !strings.Contains(err.Error(), testCase.wantErr) {
				t.Fatalf("runFromDescriptorSet() error = %v, want substring %q", err, testCase.wantErr)
			}
		})
	}
}
