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
	"bufio"
	"bytes"
	"flag"
	"fmt"
	"go/format"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"
)

const (
	markerRoot      = "+kubebuilder:object:root=true"
	markerOptional  = "+optional"
	prefixCRDMarker = "+k8s:crd:"
)

type pluginConfig struct {
	packageName   string
	externalTypes map[string]string
}

func main() {
	var descriptorSetPath string
	var targetFile string
	var outputDir string
	var pluginOpt string

	flag.StringVar(&descriptorSetPath, "descriptor-set", "", "Optional path to a FileDescriptorSet binary file (bypasses stdin/stdout protoc plugin protocol)")
	flag.StringVar(&targetFile, "file", "", "Proto file path within the descriptor set to generate")
	flag.StringVar(&outputDir, "out", ".", "Output directory when using --descriptor-set")
	flag.StringVar(&pluginOpt, "opt", "", "Comma-separated plugin options when using --descriptor-set")
	flag.Parse()

	if descriptorSetPath != "" {
		if err := runFromDescriptorSet(descriptorSetPath, targetFile, outputDir, pluginOpt); err != nil {
			fmt.Fprintf(os.Stderr, "protoc-gen-k8s-crd: %v\n", err)
			os.Exit(1)
		}
		return
	}

	options, config := newProtogenOptions()
	options.Run(func(plugin *protogen.Plugin) error {
		return generatePlugin(plugin, config)
	})
}

func newProtogenOptions() (protogen.Options, *pluginConfig) {
	config := &pluginConfig{
		externalTypes: make(map[string]string),
	}
	options := protogen.Options{
		ParamFunc: func(name, value string) error {
			switch name {
			case "package":
				config.packageName = value
				return nil
			case "external_type":
				parts := strings.SplitN(value, "=", 2)
				if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
					return fmt.Errorf("invalid external_type %q: expected <proto.FullName>=<GoType>", value)
				}
				config.externalTypes[parts[0]] = parts[1]
				return nil
			case "paths":
				return nil
			default:
				return fmt.Errorf("unknown parameter %q", name)
			}
		},
	}
	return options, config
}

func generatePlugin(plugin *protogen.Plugin, config *pluginConfig) error {
	plugin.SupportedFeatures = uint64(pluginpb.CodeGeneratorResponse_FEATURE_PROTO3_OPTIONAL)
	for _, file := range plugin.Files {
		if !file.Generate {
			continue
		}
		if err := generateFile(plugin, file, config); err != nil {
			return err
		}
	}
	return nil
}

func runCodeGenerator(request *pluginpb.CodeGeneratorRequest) (*pluginpb.CodeGeneratorResponse, error) {
	options, config := newProtogenOptions()
	plugin, err := options.New(request)
	if err != nil {
		return nil, fmt.Errorf("initializing protogen plugin: %w", err)
	}
	if err := generatePlugin(plugin, config); err != nil {
		return nil, err
	}
	return plugin.Response(), nil
}

func runFromDescriptorSet(descriptorSetPath, targetFile, outputDir, pluginOpt string) error {
	raw, err := os.ReadFile(descriptorSetPath)
	if err != nil {
		return fmt.Errorf("reading descriptor set %s: %w", descriptorSetPath, err)
	}
	var descriptorSet descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(raw, &descriptorSet); err != nil {
		return fmt.Errorf("unmarshaling descriptor set %s: %w", descriptorSetPath, err)
	}

	var filesToGenerate []string
	if targetFile != "" {
		filesToGenerate = []string{targetFile}
	} else {
		for _, file := range descriptorSet.File {
			filesToGenerate = append(filesToGenerate, file.GetName())
		}
	}

	request := &pluginpb.CodeGeneratorRequest{
		FileToGenerate: filesToGenerate,
		ProtoFile:      descriptorSet.File,
	}
	if pluginOpt != "" {
		request.Parameter = &pluginOpt
	}

	response, err := runCodeGenerator(request)
	if err != nil {
		return err
	}
	if response.GetError() != "" {
		return fmt.Errorf("code generation failed: %s", response.GetError())
	}

	for _, file := range response.File {
		outputPath := filepath.Join(outputDir, file.GetName())
		if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
			return fmt.Errorf("creating output directory for %s: %w", outputPath, err)
		}
		if err := os.WriteFile(outputPath, []byte(file.GetContent()), 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", outputPath, err)
		}
	}
	return nil
}

type messageKind int

const (
	messageKindRegular messageKind = iota
	messageKindObjectRoot
	messageKindListRoot
)

func linef(buf *bytes.Buffer, formatStr string, args ...any) {
	fmt.Fprintf(buf, formatStr, args...)
	fmt.Fprintln(buf)
}

func classifyRootMessage(message *protogen.Message) messageKind {
	if !hasCommentMarker(message.Comments.Leading, markerRoot) {
		return messageKindRegular
	}
	for _, field := range message.Fields {
		if field.Desc.Name() == "metadata" && field.Message != nil {
			switch field.Message.Desc.Name() {
			case "ObjectMeta":
				return messageKindObjectRoot
			case "ListMeta":
				return messageKindListRoot
			}
		}
	}
	return messageKindRegular
}

func isBuiltinSkippedMessage(message *protogen.Message, config *pluginConfig) bool {
	fullName := string(message.Desc.FullName())
	if _, ok := config.externalTypes[fullName]; ok {
		return true
	}
	if fullName == "google.protobuf.Timestamp" {
		return true
	}
	switch message.Desc.Name() {
	case "ObjectMeta", "OwnerReference", "ListMeta", "Condition":
		return true
	}
	return false
}

func collectReachable(file *protogen.File, config *pluginConfig) (map[*protogen.Message]bool, map[*protogen.Enum]bool, []*protogen.Message) {
	reachableMessages := make(map[*protogen.Message]bool)
	reachableEnums := make(map[*protogen.Enum]bool)
	var roots []*protogen.Message

	var visitMessage func(message *protogen.Message)
	visitMessage = func(message *protogen.Message) {
		if message == nil || reachableMessages[message] {
			return
		}
		if isBuiltinSkippedMessage(message, config) {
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
			roots = append(roots, message)
			visitMessage(message)
		}
	}

	return reachableMessages, reachableEnums, roots
}

func generateFile(plugin *protogen.Plugin, file *protogen.File, config *pluginConfig) error {
	reachableMessages, reachableEnums, roots := collectReachable(file, config)
	if len(roots) == 0 {
		return nil
	}

	packageName := config.packageName
	if packageName == "" {
		packageName = string(file.GoPackageName)
	}

	baseName := strings.TrimSuffix(filepath.Base(file.Desc.Path()), ".proto")
	outputName := baseName + "_crd.pb.go"

	var buf bytes.Buffer
	writeHeader(&buf, file.Desc.Path(), packageName)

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

	for _, enum := range orderedEnums {
		writeEnum(&buf, enum)
	}
	for _, message := range orderedMessages {
		writeMessage(&buf, message, config)
	}
	for _, message := range orderedMessages {
		writeDeepCopy(&buf, message, config)
	}

	fmt.Fprintln(&buf, "func init() {")
	var regArgs []string
	for _, root := range roots {
		regArgs = append(regArgs, "&"+root.GoIdent.GoName+"{}")
	}
	linef(&buf, "SchemeBuilder.Register(%s)", strings.Join(regArgs, ", "))
	fmt.Fprintln(&buf, "}")

	formatted, err := format.Source(buf.Bytes())
	if err != nil {
		return fmt.Errorf("formatting generated CRD file %s: %w", outputName, err)
	}

	generatedFile := plugin.NewGeneratedFile(outputName, "")
	if _, err := generatedFile.Write(formatted); err != nil {
		return fmt.Errorf("writing generated CRD file %s: %w", outputName, err)
	}
	return nil
}

func writeHeader(buf *bytes.Buffer, sourcePath, packageName string) {
	buf.WriteString(`// Copyright 2026 Google LLC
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
	fmt.Fprintln(buf, "// Code generated by protoc-gen-k8s-crd. DO NOT EDIT.")
	linef(buf, "// source: %s", sourcePath)
	fmt.Fprintln(buf)
	linef(buf, "package %s", packageName)
	fmt.Fprintln(buf)
	fmt.Fprintln(buf, "import (")
	fmt.Fprintln(buf, `metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"`)
	fmt.Fprintln(buf, `"k8s.io/apimachinery/pkg/runtime"`)
	fmt.Fprintln(buf, ")")
	fmt.Fprintln(buf)
}

func writeEnum(buf *bytes.Buffer, enum *protogen.Enum) {
	enumName := enum.GoIdent.GoName
	writeFilteredComments(buf, enum.Comments.Leading)
	linef(buf, "type %s string", enumName)
	fmt.Fprintln(buf)

	prefix := upperSnake(enumName) + "_"
	fmt.Fprintln(buf, "const (")
	for _, value := range enum.Values {
		rawName := string(value.Desc.Name())
		suffix := strings.TrimPrefix(rawName, prefix)
		if suffix == "UNSPECIFIED" || (value.Desc.Number() == 0 && strings.HasSuffix(rawName, "_UNSPECIFIED")) {
			continue
		}
		pascalSuffix := upperSnakeToPascal(suffix)
		constName := enumName + pascalSuffix
		wireValue := pascalSuffix
		if customValue, ok := commentDirective(value.Comments.Leading, "value"); ok {
			wireValue = customValue
		}
		writeFilteredComments(buf, value.Comments.Leading)
		linef(buf, "%s %s = %q", constName, enumName, wireValue)
		fmt.Fprintln(buf)
	}
	fmt.Fprintln(buf, ")")
	fmt.Fprintln(buf)
}

func writeMessage(buf *bytes.Buffer, message *protogen.Message, config *pluginConfig) {
	kind := classifyRootMessage(message)
	typeName := message.GoIdent.GoName

	writeFilteredComments(buf, message.Comments.Leading)
	// DeepCopy methods are generated directly by this plugin; disable controller-gen object generation for this type.
	fmt.Fprintln(buf, "// +kubebuilder:object:generate=false")
	linef(buf, "type %s struct {", typeName)

	if kind == messageKindObjectRoot {
		fmt.Fprintln(buf, `metav1.TypeMeta `+"`"+`json:",inline"`+"`")
		fmt.Fprintln(buf, `metav1.ObjectMeta `+"`"+`json:"metadata,omitempty"`+"`")
		fmt.Fprintln(buf)
	} else if kind == messageKindListRoot {
		fmt.Fprintln(buf, `metav1.TypeMeta `+"`"+`json:",inline"`+"`")
		fmt.Fprintln(buf, `metav1.ListMeta `+"`"+`json:"metadata,omitempty"`+"`")
	}

	for _, field := range message.Fields {
		if kind != messageKindRegular && field.Desc.Name() == "metadata" {
			continue
		}
		writeField(buf, field, kind, config)
	}
	fmt.Fprintln(buf, "}")
	fmt.Fprintln(buf)
}

func writeField(buf *bytes.Buffer, field *protogen.Field, parentKind messageKind, config *pluginConfig) {
	writeFilteredComments(buf, field.Comments.Leading)
	goName := goFieldName(string(field.Desc.Name()))
	goType := fieldGoType(field, parentKind, config)
	jsonName := field.Desc.JSONName()
	omitempty := hasCommentMarker(field.Comments.Leading, markerOptional)
	if parentKind == messageKindObjectRoot && (field.Desc.Name() == "spec" || field.Desc.Name() == "status") {
		omitempty = true
	}
	if parentKind == messageKindListRoot && field.Desc.Name() == "items" {
		omitempty = false
	}
	tag := jsonName
	if omitempty {
		tag += ",omitempty"
	}
	linef(buf, "%s %s `json:%q`", goName, goType, tag)
}

func fieldGoType(field *protogen.Field, parentKind messageKind, config *pluginConfig) string {
	if field.Desc.IsMap() {
		keyType := scalarGoType(field.Message.Fields[0].Desc.Kind())
		valueField := field.Message.Fields[1]
		valueType := singularGoType(valueField, config)
		return fmt.Sprintf("map[%s]%s", keyType, valueType)
	}

	if field.Desc.IsList() {
		return "[]" + singularGoType(field, config)
	}

	if field.Message != nil {
		fullName := string(field.Message.Desc.FullName())
		if fullName == "google.protobuf.Timestamp" {
			if customType, ok := commentDirective(field.Comments.Leading, "type"); ok {
				return "*" + customType
			}
			return "*metav1.Time"
		}
		baseType := messageGoType(field.Message, config)
		if parentKind == messageKindObjectRoot && (field.Desc.Name() == "spec" || field.Desc.Name() == "status") {
			return baseType
		}
		if hasCommentMarker(field.Comments.Leading, markerOptional) {
			return "*" + baseType
		}
		return baseType
	}

	baseType := singularGoType(field, config)
	if field.Desc.HasOptionalKeyword() {
		return "*" + baseType
	}
	return baseType
}

func singularGoType(field *protogen.Field, config *pluginConfig) string {
	if field.Message != nil {
		fullName := string(field.Message.Desc.FullName())
		if fullName == "google.protobuf.Timestamp" {
			if customType, ok := commentDirective(field.Comments.Leading, "type"); ok {
				return customType
			}
			return "metav1.Time"
		}
		return messageGoType(field.Message, config)
	}
	if field.Enum != nil {
		return field.Enum.GoIdent.GoName
	}
	return scalarGoType(field.Desc.Kind())
}

func messageGoType(message *protogen.Message, config *pluginConfig) string {
	fullName := string(message.Desc.FullName())
	if externalType, ok := config.externalTypes[fullName]; ok {
		return externalType
	}
	if message.Desc.Name() == "Condition" {
		return "metav1.Condition"
	}
	return message.GoIdent.GoName
}

func scalarGoType(kind protoreflect.Kind) string {
	switch kind {
	case protoreflect.BoolKind:
		return "bool"
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return "int32"
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return "int64"
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return "uint32"
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return "uint64"
	case protoreflect.FloatKind:
		return "float32"
	case protoreflect.DoubleKind:
		return "float64"
	case protoreflect.StringKind:
		return "string"
	case protoreflect.BytesKind:
		return "[]byte"
	default:
		return "any"
	}
}

func writeDeepCopy(buf *bytes.Buffer, message *protogen.Message, config *pluginConfig) {
	kind := classifyRootMessage(message)
	typeName := message.GoIdent.GoName

	fmt.Fprintln(buf, "// DeepCopyInto copies the receiver, writing into out. in must be non-nil.")
	linef(buf, "func (in *%s) DeepCopyInto(out *%s) {", typeName, typeName)
	fmt.Fprintln(buf, "*out = *in")

	if kind == messageKindObjectRoot {
		fmt.Fprintln(buf, "out.TypeMeta = in.TypeMeta")
		fmt.Fprintln(buf, "in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)")
	} else if kind == messageKindListRoot {
		fmt.Fprintln(buf, "out.TypeMeta = in.TypeMeta")
		fmt.Fprintln(buf, "in.ListMeta.DeepCopyInto(&out.ListMeta)")
	}

	for _, field := range message.Fields {
		if kind != messageKindRegular && field.Desc.Name() == "metadata" {
			continue
		}
		writeFieldDeepCopy(buf, field, kind, config)
	}
	fmt.Fprintln(buf, "}")
	fmt.Fprintln(buf)

	linef(buf, "// DeepCopy copies the receiver, creating a new %s.", typeName)
	linef(buf, "func (in *%s) DeepCopy() *%s {", typeName, typeName)
	fmt.Fprintln(buf, "if in == nil {")
	fmt.Fprintln(buf, "return nil")
	fmt.Fprintln(buf, "}")
	linef(buf, "out := new(%s)", typeName)
	fmt.Fprintln(buf, "in.DeepCopyInto(out)")
	fmt.Fprintln(buf, "return out")
	fmt.Fprintln(buf, "}")
	fmt.Fprintln(buf)

	if kind == messageKindObjectRoot || kind == messageKindListRoot {
		fmt.Fprintln(buf, "// DeepCopyObject copies the receiver, creating a new runtime.Object.")
		linef(buf, "func (in *%s) DeepCopyObject() runtime.Object {", typeName)
		fmt.Fprintln(buf, "if c := in.DeepCopy(); c != nil {")
		fmt.Fprintln(buf, "return c")
		fmt.Fprintln(buf, "}")
		fmt.Fprintln(buf, "return nil")
		fmt.Fprintln(buf, "}")
		fmt.Fprintln(buf)
	}
}

func writeFieldDeepCopy(buf *bytes.Buffer, field *protogen.Field, parentKind messageKind, config *pluginConfig) {
	goName := goFieldName(string(field.Desc.Name()))

	if field.Desc.IsMap() {
		goType := fieldGoType(field, parentKind, config)
		valueField := field.Message.Fields[1]
		linef(buf, "if in.%s != nil {", goName)
		linef(buf, "in, out := &in.%s, &out.%s", goName, goName)
		linef(buf, "*out = make(%s, len(*in))", goType)
		fmt.Fprintln(buf, "for key, val := range *in {")
		if valueField.Message != nil {
			linef(buf, "var outVal %s", singularGoType(valueField, config))
			fmt.Fprintln(buf, "val.DeepCopyInto(&outVal)")
			fmt.Fprintln(buf, "(*out)[key] = outVal")
		} else {
			fmt.Fprintln(buf, "(*out)[key] = val")
		}
		fmt.Fprintln(buf, "}")
		fmt.Fprintln(buf, "}")
		return
	}

	if field.Desc.IsList() {
		elemType := singularGoType(field, config)
		linef(buf, "if in.%s != nil {", goName)
		linef(buf, "in, out := &in.%s, &out.%s", goName, goName)
		linef(buf, "*out = make([]%s, len(*in))", elemType)
		if field.Message != nil {
			fmt.Fprintln(buf, "for i := range *in {")
			fmt.Fprintln(buf, "(*in)[i].DeepCopyInto(&(*out)[i])")
			fmt.Fprintln(buf, "}")
		} else {
			fmt.Fprintln(buf, "copy(*out, *in)")
		}
		fmt.Fprintln(buf, "}")
		return
	}

	if field.Message != nil {
		goType := fieldGoType(field, parentKind, config)
		if strings.HasPrefix(goType, "*") {
			elemType := strings.TrimPrefix(goType, "*")
			linef(buf, "if in.%s != nil {", goName)
			linef(buf, "in, out := &in.%s, &out.%s", goName, goName)
			linef(buf, "*out = new(%s)", elemType)
			fmt.Fprintln(buf, "(*in).DeepCopyInto(*out)")
			fmt.Fprintln(buf, "}")
		} else {
			linef(buf, "in.%s.DeepCopyInto(&out.%s)", goName, goName)
		}
		return
	}

	if field.Desc.Kind() == protoreflect.BytesKind {
		linef(buf, "if in.%s != nil {", goName)
		linef(buf, "in, out := &in.%s, &out.%s", goName, goName)
		fmt.Fprintln(buf, "*out = make([]byte, len(*in))")
		fmt.Fprintln(buf, "copy(*out, *in)")
		fmt.Fprintln(buf, "}")
		return
	}

	if field.Desc.HasOptionalKeyword() {
		elemType := singularGoType(field, config)
		linef(buf, "if in.%s != nil {", goName)
		linef(buf, "in, out := &in.%s, &out.%s", goName, goName)
		linef(buf, "*out = new(%s)", elemType)
		fmt.Fprintln(buf, "**out = **in")
		fmt.Fprintln(buf, "}")
	}
}

func commentLines(comments protogen.Comments) []string {
	var lines []string
	scanner := bufio.NewScanner(strings.NewReader(string(comments)))
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	return lines
}

func hasCommentMarker(comments protogen.Comments, marker string) bool {
	for _, line := range commentLines(comments) {
		if strings.TrimSpace(line) == marker {
			return true
		}
	}
	return false
}

func commentDirective(comments protogen.Comments, key string) (string, bool) {
	prefix := prefixCRDMarker + key + "="
	for _, line := range commentLines(comments) {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, prefix) {
			return strings.TrimPrefix(trimmed, prefix), true
		}
	}
	return "", false
}

func writeFilteredComments(buf *bytes.Buffer, comments protogen.Comments) {
	for _, line := range commentLines(comments) {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, prefixCRDMarker) {
			continue
		}
		if trimmed == "" {
			fmt.Fprintln(buf, "//")
		} else {
			linef(buf, "// %s", trimmed)
		}
	}
}

func goFieldName(snake string) string {
	parts := strings.Split(snake, "_")
	var builder strings.Builder
	for _, part := range parts {
		if part == "" {
			continue
		}
		if part == "id" {
			builder.WriteString("ID")
			continue
		}
		runes := []rune(part)
		runes[0] = unicode.ToUpper(runes[0])
		builder.WriteString(string(runes))
	}
	return builder.String()
}

func upperSnake(pascal string) string {
	var builder strings.Builder
	runes := []rune(pascal)
	for i, r := range runes {
		if i > 0 && unicode.IsUpper(r) && (unicode.IsLower(runes[i-1]) || (i+1 < len(runes) && unicode.IsLower(runes[i+1]))) {
			builder.WriteByte('_')
		}
		builder.WriteRune(unicode.ToUpper(r))
	}
	return builder.String()
}

func upperSnakeToPascal(snake string) string {
	parts := strings.Split(snake, "_")
	var builder strings.Builder
	for _, part := range parts {
		if part == "" {
			continue
		}
		lower := strings.ToLower(part)
		if lower == "id" {
			builder.WriteString("ID")
			continue
		}
		runes := []rune(lower)
		runes[0] = unicode.ToUpper(runes[0])
		builder.WriteString(string(runes))
	}
	return builder.String()
}
