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
	"go/format"
	"path/filepath"
	"strings"

	"google.golang.org/protobuf/compiler/protogen"
)

func generateProtoJSONFile(plugin *protogen.Plugin, file *protogen.File, config *pluginConfig) error {
	reachableMessages, reachableEnums, hasRoots := collectProtoJSONReachable(file)
	if len(reachableMessages) == 0 && len(reachableEnums) == 0 {
		return nil
	}
	if hasRoots && config.apiVersion == "" {
		return fmt.Errorf("proto-json mode requires api_version option")
	}

	packageName := config.packageName
	if packageName == "" {
		packageName = string(file.GoPackageName)
	}

	baseName := strings.TrimSuffix(filepath.Base(file.Desc.Path()), ".proto")
	outputName := baseName + "_json.pb.go"

	var orderedEnums []*protogen.Enum
	for _, enum := range file.Enums {
		if reachableEnums[enum] {
			orderedEnums = append(orderedEnums, enum)
		}
	}
	var orderedMessages []*protogen.Message
	for _, message := range file.Messages {
		if reachableMessages[message] {
			orderedMessages = append(orderedMessages, message)
		}
	}
	if len(orderedEnums) == 0 && len(orderedMessages) == 0 {
		return nil
	}

	emitHelpers := !importsSameGoPackage(plugin, file)
	needFmt := emitHelpers || len(orderedEnums) > 0

	var buffer bytes.Buffer
	writeProtoJSONHeader(&buffer, file.Desc.Path(), packageName, emitHelpers, needFmt)

	for _, enum := range orderedEnums {
		writeProtoEnumJSON(&buffer, enum)
	}
	for _, message := range orderedMessages {
		if err := writeProtoMessageJSON(&buffer, message, config); err != nil {
			return err
		}
	}

	formatted, err := format.Source(buffer.Bytes())
	if err != nil {
		return fmt.Errorf("formatting generated proto JSON file %s: %w", outputName, err)
	}

	generatedFile := plugin.NewGeneratedFile(outputName, "")
	if _, err := generatedFile.Write(formatted); err != nil {
		return fmt.Errorf("writing generated proto JSON file %s: %w", outputName, err)
	}
	return nil
}

func importsSameGoPackage(plugin *protogen.Plugin, file *protogen.File) bool {
	imports := file.Desc.Imports()
	for i := 0; i < imports.Len(); i++ {
		importedFile := plugin.FilesByPath[imports.Get(i).Path()]
		if importedFile != nil && importedFile.GoImportPath == file.GoImportPath && importedFile.GoPackageName == file.GoPackageName {
			return true
		}
	}
	return false
}

func collectProtoJSONReachable(file *protogen.File) (map[*protogen.Message]bool, map[*protogen.Enum]bool, bool) {
	reachableMessages := make(map[*protogen.Message]bool)
	reachableEnums := make(map[*protogen.Enum]bool)
	hasRoots := false

	var visitMessage func(message *protogen.Message)
	visitMessage = func(message *protogen.Message) {
		if message == nil || reachableMessages[message] {
			return
		}
		if string(message.Desc.FullName()) == "google.protobuf.Timestamp" {
			return
		}
		reachableMessages[message] = true
		for _, field := range message.Fields {
			if field.Desc.IsMap() {
				if field.Message != nil && len(field.Message.Fields) == 2 {
					valueField := field.Message.Fields[1]
					if valueField.Message != nil {
						visitMessage(valueField.Message)
					}
					if valueField.Enum != nil {
						reachableEnums[valueField.Enum] = true
					}
				}
				continue
			}
			if field.Enum != nil {
				reachableEnums[field.Enum] = true
			}
			if field.Message != nil {
				visitMessage(field.Message)
			}
		}
	}

	for _, message := range file.Messages {
		if classifyRootMessage(message) != messageKindRegular {
			hasRoots = true
			visitMessage(message)
		}
	}

	// Shared library files without CRD roots (such as common.proto) emit codecs for all
	// top-level messages and enums they define.
	if !hasRoots {
		for _, enum := range file.Enums {
			reachableEnums[enum] = true
		}
		for _, message := range file.Messages {
			visitMessage(message)
		}
	}

	return reachableMessages, reachableEnums, hasRoots
}

func writeProtoJSONHeader(buffer *bytes.Buffer, sourcePath, packageName string, emitHelpers, needFmt bool) {
	buffer.WriteString(`// Copyright 2026 Google LLC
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

`)
	fmt.Fprintln(buffer, "// Code generated by protoc-gen-k8s-crd. DO NOT EDIT.")
	linef(buffer, "// source: %s", sourcePath)
	fmt.Fprintln(buffer)
	linef(buffer, "package %s", packageName)
	fmt.Fprintln(buffer)
	fmt.Fprintln(buffer, "import (")
	fmt.Fprintln(buffer, `"bytes"`)
	fmt.Fprintln(buffer, `"encoding/json"`)
	if needFmt {
		fmt.Fprintln(buffer, `"fmt"`)
	}
	if emitHelpers {
		fmt.Fprintln(buffer, `"time"`)
		fmt.Fprintln(buffer)
		fmt.Fprintln(buffer, `"google.golang.org/protobuf/types/known/timestamppb"`)
	}
	fmt.Fprintln(buffer, ")")
	fmt.Fprintln(buffer)
	if !emitHelpers {
		return
	}
	fmt.Fprintln(buffer, `const rfc3339MicroFormat = "2006-01-02T15:04:05.000000Z07:00"`)
	fmt.Fprintln(buffer)
	buffer.WriteString(`type k8sTimestamp struct {
	value *timestamppb.Timestamp
}

func wrapK8sTimestamp(value *timestamppb.Timestamp) *k8sTimestamp {
	if value == nil {
		return nil
	}
	return &k8sTimestamp{value: value}
}

func unwrapK8sTimestamp(wrapped *k8sTimestamp) *timestamppb.Timestamp {
	if wrapped == nil {
		return nil
	}
	return wrapped.value
}

func (t k8sTimestamp) MarshalJSON() ([]byte, error) {
	if t.value == nil {
		return []byte("null"), nil
	}
	return json.Marshal(t.value.AsTime().UTC().Format(time.RFC3339))
}

func (t *k8sTimestamp) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		t.value = nil
		return nil
	}
	var raw string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return err
	}
	if raw == "" {
		t.value = nil
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return fmt.Errorf("parsing timestamp %q: %w", raw, err)
	}
	t.value = timestamppb.New(parsed.UTC())
	return nil
}

type k8sMicroTimestamp struct {
	value *timestamppb.Timestamp
}

func wrapK8sMicroTimestamp(value *timestamppb.Timestamp) *k8sMicroTimestamp {
	if value == nil {
		return nil
	}
	return &k8sMicroTimestamp{value: value}
}

func unwrapK8sMicroTimestamp(wrapped *k8sMicroTimestamp) *timestamppb.Timestamp {
	if wrapped == nil {
		return nil
	}
	return wrapped.value
}

func (t k8sMicroTimestamp) MarshalJSON() ([]byte, error) {
	if t.value == nil {
		return []byte("null"), nil
	}
	return json.Marshal(t.value.AsTime().UTC().Format(rfc3339MicroFormat))
}

func (t *k8sMicroTimestamp) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		t.value = nil
		return nil
	}
	var raw string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return err
	}
	if raw == "" {
		t.value = nil
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return fmt.Errorf("parsing microsecond timestamp %q: %w", raw, err)
	}
	t.value = timestamppb.New(parsed.UTC())
	return nil
}

`)
}

func writeProtoEnumJSON(buffer *bytes.Buffer, enum *protogen.Enum) {
	enumName := enum.GoIdent.GoName
	prefix := upperSnake(enumName) + "_"

	type enumEntry struct {
		goIdent   string
		wireValue string
	}
	var entries []enumEntry
	for _, value := range enum.Values {
		rawName := string(value.Desc.Name())
		suffix := strings.TrimPrefix(rawName, prefix)
		if suffix == "UNSPECIFIED" || (value.Desc.Number() == 0 && strings.HasSuffix(rawName, "_UNSPECIFIED")) {
			continue
		}
		wireValue := snakeToPascal(suffix)
		if customValue, ok := commentDirective(value.Comments.Leading, "value"); ok {
			wireValue = customValue
		}
		entries = append(entries, enumEntry{
			goIdent:   value.GoIdent.GoName,
			wireValue: wireValue,
		})
	}

	linef(buffer, "// MarshalJSON encodes %s as its Kubernetes string wire value.", enumName)
	linef(buffer, "func (e %s) MarshalJSON() ([]byte, error) {", enumName)
	fmt.Fprintln(buffer, "switch e {")
	fmt.Fprintln(buffer, "case 0:")
	fmt.Fprintln(buffer, `return []byte("\"\"")`+", nil")
	for _, entry := range entries {
		linef(buffer, "case %s:", entry.goIdent)
		linef(buffer, "return json.Marshal(%q)", entry.wireValue)
	}
	fmt.Fprintln(buffer, "default:")
	linef(buffer, `return nil, fmt.Errorf("unknown %s value %%d", e)`, enumName)
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer)

	linef(buffer, "// UnmarshalJSON decodes %s from its Kubernetes string wire value.", enumName)
	linef(buffer, "func (e *%s) UnmarshalJSON(data []byte) error {", enumName)
	fmt.Fprintln(buffer, "trimmed := bytes.TrimSpace(data)")
	fmt.Fprintln(buffer, `if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {`)
	fmt.Fprintln(buffer, "*e = 0")
	fmt.Fprintln(buffer, "return nil")
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer, "var raw string")
	fmt.Fprintln(buffer, "if err := json.Unmarshal(trimmed, &raw); err != nil {")
	fmt.Fprintln(buffer, "return err")
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer, "switch raw {")
	fmt.Fprintln(buffer, `case "":`)
	fmt.Fprintln(buffer, "*e = 0")
	fmt.Fprintln(buffer, "return nil")
	for _, entry := range entries {
		linef(buffer, "case %q:", entry.wireValue)
		linef(buffer, "*e = %s", entry.goIdent)
		fmt.Fprintln(buffer, "return nil")
	}
	fmt.Fprintln(buffer, "default:")
	linef(buffer, `return fmt.Errorf("unknown %s value %%q", raw)`, enumName)
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer)
}

func writeProtoMessageJSON(buffer *bytes.Buffer, message *protogen.Message, config *pluginConfig) error {
	kind := classifyRootMessage(message)
	typeName := message.GoIdent.GoName
	wireTypeName := lowerFirst(typeName) + "K8sJSON"

	linef(buffer, "type %s struct {", wireTypeName)
	if kind == messageKindObjectRoot || kind == messageKindListRoot {
		fmt.Fprintln(buffer, `APIVersion string `+"`"+`json:"apiVersion,omitempty"`+"`")
		fmt.Fprintln(buffer, `Kind string `+"`"+`json:"kind,omitempty"`+"`")
	}
	for _, field := range message.Fields {
		if err := validateField(field); err != nil {
			return err
		}
		wireFieldType, err := protoJSONFieldType(field)
		if err != nil {
			return err
		}
		omitempty, err := protoJSONFieldOmitempty(message, field, kind)
		if err != nil {
			return err
		}
		tag := field.Desc.JSONName()
		if omitempty {
			tag += ",omitempty"
		}
		linef(buffer, "%s %s `json:%q`", field.GoName, wireFieldType, tag)
	}
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer)

	linef(buffer, "// MarshalJSON encodes %s in Kubernetes CRD JSON wire format.", typeName)
	linef(buffer, "func (m *%s) MarshalJSON() ([]byte, error) {", typeName)
	fmt.Fprintln(buffer, "if m == nil {")
	fmt.Fprintln(buffer, `return []byte("null"), nil`)
	fmt.Fprintln(buffer, "}")
	linef(buffer, "wire := %s{", wireTypeName)
	if kind == messageKindObjectRoot || kind == messageKindListRoot {
		linef(buffer, "APIVersion: %q,", config.apiVersion)
		linef(buffer, "Kind: %q,", typeName)
	}
	for _, field := range message.Fields {
		expr := protoJSONMarshalExpr(field, kind)
		linef(buffer, "%s: %s,", field.GoName, expr)
	}
	fmt.Fprintln(buffer, "}")
	if kind == messageKindListRoot {
		for _, field := range message.Fields {
			if field.Desc.Name() == "items" && field.Desc.IsList() && field.Message != nil {
				linef(buffer, "if wire.%s == nil {", field.GoName)
				linef(buffer, "wire.%s = make([]*%s, 0)", field.GoName, field.Message.GoIdent.GoName)
				fmt.Fprintln(buffer, "}")
			}
		}
	}
	fmt.Fprintln(buffer, "return json.Marshal(&wire)")
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer)

	linef(buffer, "// UnmarshalJSON decodes %s from Kubernetes CRD JSON wire format.", typeName)
	linef(buffer, "func (m *%s) UnmarshalJSON(data []byte) error {", typeName)
	fmt.Fprintln(buffer, "trimmed := bytes.TrimSpace(data)")
	fmt.Fprintln(buffer, `if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {`)
	fmt.Fprintln(buffer, "m.Reset()")
	fmt.Fprintln(buffer, "return nil")
	fmt.Fprintln(buffer, "}")
	linef(buffer, "var wire %s", wireTypeName)
	fmt.Fprintln(buffer, "if err := json.Unmarshal(trimmed, &wire); err != nil {")
	fmt.Fprintln(buffer, "return err")
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer, "m.Reset()")
	for _, field := range message.Fields {
		expr := protoJSONUnmarshalExpr(field)
		linef(buffer, "m.%s = %s", field.GoName, expr)
	}
	fmt.Fprintln(buffer, "return nil")
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer)
	return nil
}

func protoJSONFieldType(field *protogen.Field) (string, error) {
	if field.Desc.IsMap() {
		keyType, err := scalarGoType(field.Message.Fields[0].Desc.Kind())
		if err != nil {
			return "", fmt.Errorf("field %s map key: %w", field.Desc.FullName(), err)
		}
		valueType, err := protoJSONSingularType(field.Message.Fields[1])
		if err != nil {
			return "", fmt.Errorf("field %s map value: %w", field.Desc.FullName(), err)
		}
		return fmt.Sprintf("map[%s]%s", keyType, valueType), nil
	}
	if field.Desc.IsList() {
		elementType, err := protoJSONSingularType(field)
		if err != nil {
			return "", err
		}
		return "[]" + elementType, nil
	}
	baseType, err := protoJSONSingularType(field)
	if err != nil {
		return "", err
	}
	if field.Message == nil && field.Desc.HasOptionalKeyword() {
		return "*" + baseType, nil
	}
	return baseType, nil
}

func protoJSONSingularType(field *protogen.Field) (string, error) {
	if field.Message != nil {
		if string(field.Message.Desc.FullName()) == "google.protobuf.Timestamp" {
			if isMicroTimeField(field) {
				return "*k8sMicroTimestamp", nil
			}
			return "*k8sTimestamp", nil
		}
		return "*" + field.Message.GoIdent.GoName, nil
	}
	if field.Enum != nil {
		return field.Enum.GoIdent.GoName, nil
	}
	goType, err := scalarGoType(field.Desc.Kind())
	if err != nil {
		return "", fmt.Errorf("field %s: %w", field.Desc.FullName(), err)
	}
	return goType, nil
}

func protoJSONMarshalExpr(field *protogen.Field, parentKind messageKind) string {
	if field.Message != nil && !field.Desc.IsList() && !field.Desc.IsMap() && string(field.Message.Desc.FullName()) == "google.protobuf.Timestamp" {
		if isMicroTimeField(field) {
			return fmt.Sprintf("wrapK8sMicroTimestamp(m.%s)", field.GoName)
		}
		return fmt.Sprintf("wrapK8sTimestamp(m.%s)", field.GoName)
	}
	_ = parentKind
	return "m." + field.GoName
}

func protoJSONUnmarshalExpr(field *protogen.Field) string {
	if field.Message != nil && !field.Desc.IsList() && !field.Desc.IsMap() && string(field.Message.Desc.FullName()) == "google.protobuf.Timestamp" {
		if isMicroTimeField(field) {
			return fmt.Sprintf("unwrapK8sMicroTimestamp(wire.%s)", field.GoName)
		}
		return fmt.Sprintf("unwrapK8sTimestamp(wire.%s)", field.GoName)
	}
	return "wire." + field.GoName
}

func isMicroTimeField(field *protogen.Field) bool {
	customType, ok := commentDirective(field.Comments.Leading, "type")
	return ok && customType == "metav1.MicroTime"
}

func protoJSONFieldOmitempty(message *protogen.Message, field *protogen.Field, parentKind messageKind) (bool, error) {
	if override, ok, err := parseOmitemptyDirective(field); err != nil {
		return false, err
	} else if ok {
		return override, nil
	}
	if parentKind == messageKindObjectRoot {
		return true, nil
	}
	if parentKind == messageKindListRoot {
		return field.Desc.Name() != "items", nil
	}
	switch message.Desc.Name() {
	case "ObjectMeta", "ListMeta", "EvalTokens":
		return true, nil
	case "OwnerReference":
		return field.Desc.HasOptionalKeyword(), nil
	case "Condition":
		return field.Desc.Name() == "observed_generation", nil
	default:
		return hasCommentMarker(field.Comments.Leading, markerOptional) || field.Desc.HasOptionalKeyword(), nil
	}
}

func lowerFirst(identifier string) string {
	if identifier == "" {
		return ""
	}
	return strings.ToLower(identifier[:1]) + identifier[1:]
}
