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

package options

import (
	"encoding"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"
	"unicode"
)

var (
	durationType        = reflect.TypeOf(time.Duration(0))
	stringType          = reflect.TypeOf("")
	boolType            = reflect.TypeOf(false)
	intType             = reflect.TypeOf(int(0))
	int64Type           = reflect.TypeOf(int64(0))
	float64Type         = reflect.TypeOf(float64(0))
	stringSliceType     = reflect.TypeOf([]string(nil))
	textUnmarshalerType = reflect.TypeOf((*encoding.TextUnmarshaler)(nil)).Elem()
)

// MapKeys derives the sorted, deduplicated lowerCamelCase ConfigMap keys
// for all bound option fields across one or more option struct pointers.
//
// Field traversal and lowerCamelCase naming match github.com/gke-labs/gke-labs-infra/options:
//   - Exported fields and anonymous embedded structs are traversed recursively.
//   - Fields tagged `options:"-"` and unexported non-embedded fields are skipped.
//   - Named nested structs (that do not implement encoding.TextUnmarshaler)
//     prefix their descendant keys with their field name words.
//   - Leaf fields use lowerCamelCase preserving interior acronyms
//     (e.g. UIBaseURL -> uiBaseURL, GCPProjectID -> gcpProjectID).
func MapKeys(targets ...any) ([]string, error) {
	keySet, err := KnownMapKeys(nil, targets...)
	if err != nil {
		return nil, err
	}
	if len(keySet) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys, nil
}

// KnownMapKeys returns a set containing all lowerCamelCase ConfigMap keys derived
// from targets plus any non-empty extraKeys (such as structured or deprecated
// ConfigMap keys not bound as scalar option fields).
func KnownMapKeys(extraKeys []string, targets ...any) (map[string]struct{}, error) {
	known := make(map[string]struct{}, len(extraKeys))
	for _, target := range targets {
		targetKeys, err := collectTargetMapKeys(target)
		if err != nil {
			return nil, err
		}
		for _, key := range targetKeys {
			known[key] = struct{}{}
		}
	}
	for _, key := range extraKeys {
		if key != "" {
			known[key] = struct{}{}
		}
	}
	return known, nil
}

// UnknownKeys returns a sorted slice of keys present in data that are not in knownKeys.
// Returns nil if data is empty or all keys are recognized.
func UnknownKeys(knownKeys map[string]struct{}, data map[string]string) []string {
	if len(data) == 0 {
		return nil
	}
	var unknown []string
	for key := range data {
		if _, ok := knownKeys[key]; !ok {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	return unknown
}

func collectTargetMapKeys(target any) ([]string, error) {
	structType, err := validateStructPointerType(target)
	if err != nil {
		return nil, err
	}
	var keys []string
	seen := make(map[string]string)
	if err := collectMapKeysRecursive(structType, nil, "", &keys, seen); err != nil {
		return nil, err
	}
	return keys, nil
}

func validateStructPointerType(target any) (reflect.Type, error) {
	if target == nil {
		return nil, errors.New("options: target must be a non-nil pointer to a struct")
	}
	reflected := reflect.ValueOf(target)
	if reflected.Kind() != reflect.Ptr || reflected.IsNil() {
		return nil, fmt.Errorf("options: target must be a non-nil pointer to a struct, got %T", target)
	}
	elementType := reflected.Type().Elem()
	if elementType.Kind() != reflect.Struct {
		return nil, fmt.Errorf("options: target must be a pointer to a struct, got pointer to %s", elementType.Kind())
	}
	return elementType, nil
}

func collectMapKeysRecursive(
	structType reflect.Type,
	prefixWords []string,
	pathPrefix string,
	keys *[]string,
	seen map[string]string,
) error {
	for i := 0; i < structType.NumField(); i++ {
		structField := structType.Field(i)
		optionsTag := structField.Tag.Get("options")
		if optionsTag == "-" {
			continue
		}
		if optionsTag != "" {
			return fmt.Errorf("options: field %s has unsupported options tag %q", joinFieldPath(pathPrefix, structField.Name), optionsTag)
		}

		if !structField.IsExported() && !structField.Anonymous {
			continue
		}

		fieldPath := joinFieldPath(pathPrefix, structField.Name)

		if structField.Anonymous {
			if structField.Type.Kind() != reflect.Struct {
				if !structField.IsExported() {
					continue
				}
				return fmt.Errorf("options: embedded field %s has unsupported type %s", fieldPath, structField.Type)
			}
			if !isTextUnmarshaler(structField.Type) {
				if err := collectMapKeysRecursive(structField.Type, prefixWords, fieldPath, keys, seen); err != nil {
					return err
				}
				continue
			}
			if !structField.IsExported() {
				continue
			}
		}

		if !isTextUnmarshaler(structField.Type) && structField.Type.Kind() == reflect.Struct {
			fieldWords := splitWords(structField.Name)
			nextPrefix := make([]string, 0, len(prefixWords)+len(fieldWords))
			nextPrefix = append(nextPrefix, prefixWords...)
			nextPrefix = append(nextPrefix, fieldWords...)
			if err := collectMapKeysRecursive(structField.Type, nextPrefix, fieldPath, keys, seen); err != nil {
				return err
			}
			continue
		}

		if err := validateLeafFieldType(structField.Type, fieldPath); err != nil {
			return err
		}

		fieldWords := splitWords(structField.Name)
		combinedWords := make([]string, 0, len(prefixWords)+len(fieldWords))
		combinedWords = append(combinedWords, prefixWords...)
		combinedWords = append(combinedWords, fieldWords...)
		mapKey := formatMapKey(combinedWords)

		if existingPath, exists := seen[mapKey]; exists {
			return fmt.Errorf("options: duplicate map key %q for fields %s and %s", mapKey, existingPath, fieldPath)
		}
		seen[mapKey] = fieldPath
		*keys = append(*keys, mapKey)
	}
	return nil
}

func joinFieldPath(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}

func isTextUnmarshaler(fieldType reflect.Type) bool {
	return reflect.PointerTo(fieldType).Implements(textUnmarshalerType)
}

func validateLeafFieldType(fieldType reflect.Type, fieldPath string) error {
	if fieldType == durationType || isTextUnmarshaler(fieldType) {
		return nil
	}
	switch fieldType {
	case stringType, boolType, intType, int64Type, float64Type, stringSliceType:
		return nil
	default:
		return fmt.Errorf("options: field %s has unsupported type %s", fieldPath, fieldType)
	}
}

func splitWords(identifier string) []string {
	if identifier == "" {
		return nil
	}
	var words []string
	for _, segment := range strings.Split(identifier, "_") {
		if segment == "" {
			continue
		}
		runes := []rune(segment)
		wordStart := 0
		for i := 1; i < len(runes); i++ {
			previous := runes[i-1]
			current := runes[i]
			startsNewWord := false
			if unicode.IsUpper(current) {
				if !unicode.IsUpper(previous) {
					startsNewWord = true
				} else if i+1 < len(runes) && unicode.IsLower(runes[i+1]) {
					startsNewWord = true
				}
			}
			if startsNewWord {
				words = append(words, string(runes[wordStart:i]))
				wordStart = i
			}
		}
		words = append(words, string(runes[wordStart:]))
	}
	return words
}

func formatMapKey(words []string) string {
	if len(words) == 0 {
		return ""
	}
	var builder strings.Builder
	builder.WriteString(strings.ToLower(words[0]))
	for _, word := range words[1:] {
		builder.WriteString(word)
	}
	return builder.String()
}
