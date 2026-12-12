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

package replay

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

const (
	// RuleNameUUID is the built-in rule name for RFC 4122 UUID identifiers.
	RuleNameUUID = "uuid"

	// RuleNameISO8601Timestamp is the built-in rule name for full ISO-8601 timestamps.
	RuleNameISO8601Timestamp = "iso8601_timestamp"

	// RuleNameLongHexID is the built-in rule name for long (>= 32 char) random hex IDs.
	RuleNameLongHexID = "hex_id"
)

var (
	ruleNamePattern    = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)
	placeholderPattern = regexp.MustCompile(`\{\{REPLAY:[a-zA-Z0-9_-]+:[1-9][0-9]*\}\}`)
)

// Rule defines a regex-based normalization rule that maps matching identifiers
// to deterministic placeholders of the form {{REPLAY:<name>:<ordinal>}}.
type Rule struct {
	// Name uniquely identifies the rule (must match ^[a-zA-Z0-9_-]+$).
	Name string `json:"name"`

	// Pattern is the regular expression used to locate identifiers.
	Pattern string `json:"pattern"`

	// CaptureGroup selects which submatch to replace with the placeholder.
	// Zero replaces the full match; positive values replace the corresponding
	// capturing group while preserving surrounding matched context.
	CaptureGroup int `json:"captureGroup,omitempty"`

	// RequireAlphanumericBoundaries restricts matches so the characters
	// immediately preceding and following the replaced span cannot be ASCII
	// alphanumeric ([0-9a-zA-Z]). This avoids partial matches inside larger
	// tokens without consuming adjacent delimiters.
	RequireAlphanumericBoundaries bool `json:"requireAlphanumericBoundaries,omitempty"`

	// Description optionally explains why this rule is safe to normalize.
	Description string `json:"description,omitempty"`
}

type compiledRule struct {
	rule    Rule
	pattern *regexp.Regexp
}

// DefaultRules returns the small, conservative built-in rule set that normalizes
// only identifiers safe to rename everywhere: UUIDs, ISO-8601 timestamps, and
// long (>= 32 char) hexadecimal identifiers. It never normalizes bare dates,
// counts, status codes, or version numbers an agent may reason about.
func DefaultRules() []Rule {
	return []Rule{
		{
			Name:                          RuleNameUUID,
			Pattern:                       `(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`,
			RequireAlphanumericBoundaries: true,
			Description:                   "UUID identifiers (8-4-4-4-12 hex)",
		},
		{
			Name:                          RuleNameISO8601Timestamp,
			Pattern:                       `\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])(?:[Tt](?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:[Zz]|[+-](?:[01]\d|2[0-3]):?[0-5]\d)?| (?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:[Zz]|[+-](?:[01]\d|2[0-3]):?[0-5]\d))`,
			RequireAlphanumericBoundaries: true,
			Description:                   "ISO-8601 date-time timestamps",
		},
		{
			Name:                          RuleNameLongHexID,
			Pattern:                       `(?i)[0-9a-f]{32,}`,
			RequireAlphanumericBoundaries: true,
			Description:                   "Long hexadecimal identifiers (32 or more hex characters)",
		},
	}
}

// NormalizerOption configures a Normalizer.
type NormalizerOption func(*normalizerConfig)

type normalizerConfig struct {
	version string
	rules   []Rule
}

// WithVersion sets the base normalizer version string included in lookup keys.
// Defaults to BuiltinNormalizerVersion when empty.
func WithVersion(version string) NormalizerOption {
	return func(config *normalizerConfig) {
		config.version = version
	}
}

// WithRules appends normalization rules to the normalizer in evaluation order.
func WithRules(rules ...Rule) NormalizerOption {
	return func(config *normalizerConfig) {
		config.rules = append(config.rules, rules...)
	}
}

// Normalizer applies ordered normalization rules to requests and responses,
// tracks placeholder bindings, computes whole-trajectory lookup keys, and
// restores recorded responses with safety checks against unbound placeholders.
type Normalizer struct {
	baseVersion      string
	effectiveVersion string
	rules            []compiledRule
}

// ExactNormalizer returns a Normalizer with no rules configured, performing
// exact canonical request matching without renaming any identifiers.
func ExactNormalizer() *Normalizer {
	normalizer, err := NewNormalizer()
	if err != nil {
		panic(fmt.Sprintf("exact normalizer initialization failed: %v", err))
	}
	return normalizer
}

// DefaultNormalizer returns a Normalizer configured with any suite-supplied
// custom rules (evaluated first so suite-specific compound identifiers take
// precedence) followed by the conservative built-in DefaultRules.
func DefaultNormalizer(extraRules ...Rule) (*Normalizer, error) {
	combined := make([]Rule, 0, len(extraRules)+len(DefaultRules()))
	combined = append(combined, extraRules...)
	combined = append(combined, DefaultRules()...)
	return NewNormalizer(WithRules(combined...))
}

// NewNormalizer validates and compiles a Normalizer from the given options.
// With no rules supplied, the resulting normalizer performs exact matching.
func NewNormalizer(options ...NormalizerOption) (*Normalizer, error) {
	config := normalizerConfig{
		version: BuiltinNormalizerVersion,
	}
	for _, option := range options {
		if option != nil {
			option(&config)
		}
	}
	baseVersion := strings.TrimSpace(config.version)
	if baseVersion == "" {
		baseVersion = BuiltinNormalizerVersion
	}

	compiledRules := make([]compiledRule, 0, len(config.rules))
	seenNames := make(map[string]struct{}, len(config.rules))
	for index, rule := range config.rules {
		if !ruleNamePattern.MatchString(rule.Name) {
			return nil, fmt.Errorf("rule[%d] name %q must match %s: %w", index, rule.Name, ruleNamePattern.String(), ErrInvalidRule)
		}
		if _, duplicate := seenNames[rule.Name]; duplicate {
			return nil, fmt.Errorf("duplicate rule name %q: %w", rule.Name, ErrInvalidRule)
		}
		seenNames[rule.Name] = struct{}{}
		if rule.Pattern == "" {
			return nil, fmt.Errorf("rule %q pattern must not be empty: %w", rule.Name, ErrInvalidRule)
		}
		compiled, err := regexp.Compile(rule.Pattern)
		if err != nil {
			return nil, fmt.Errorf("rule %q invalid regex: %v: %w", rule.Name, err, ErrInvalidRule)
		}
		if rule.CaptureGroup < 0 || rule.CaptureGroup > compiled.NumSubexp() {
			return nil, fmt.Errorf("rule %q captureGroup %d out of range [0, %d]: %w", rule.Name, rule.CaptureGroup, compiled.NumSubexp(), ErrInvalidRule)
		}
		compiledRules = append(compiledRules, compiledRule{
			rule:    rule,
			pattern: compiled,
		})
	}

	effectiveVersion, err := computeEffectiveNormalizerVersion(baseVersion, config.rules)
	if err != nil {
		return nil, err
	}

	return &Normalizer{
		baseVersion:      baseVersion,
		effectiveVersion: effectiveVersion,
		rules:            compiledRules,
	}, nil
}

func computeEffectiveNormalizerVersion(baseVersion string, rules []Rule) (string, error) {
	if len(rules) == 0 {
		return fmt.Sprintf("%s:exact", baseVersion), nil
	}
	type ruleFingerprint struct {
		Name                          string `json:"name"`
		Pattern                       string `json:"pattern"`
		CaptureGroup                  int    `json:"captureGroup,omitempty"`
		RequireAlphanumericBoundaries bool   `json:"requireAlphanumericBoundaries,omitempty"`
	}
	fingerprints := make([]ruleFingerprint, len(rules))
	for i, rule := range rules {
		fingerprints[i] = ruleFingerprint{
			Name:                          rule.Name,
			Pattern:                       rule.Pattern,
			CaptureGroup:                  rule.CaptureGroup,
			RequireAlphanumericBoundaries: rule.RequireAlphanumericBoundaries,
		}
	}
	encoded, err := json.Marshal(fingerprints)
	if err != nil {
		return "", fmt.Errorf("marshal normalizer rule fingerprint: %w", err)
	}
	digest := sha256.Sum256(encoded)
	return fmt.Sprintf("%s:%s", baseVersion, hex.EncodeToString(digest[:8])), nil
}

// Version returns the effective normalizer version string (combining the base
// version with a deterministic fingerprint of the active rules).
func (normalizer *Normalizer) Version() string {
	return normalizer.effectiveVersion
}

// BaseVersion returns the un-fingerprinted base version string.
func (normalizer *Normalizer) BaseVersion() string {
	return normalizer.baseVersion
}

// Rules returns a defensive copy of the normalizer's configured rules in order.
func (normalizer *Normalizer) Rules() []Rule {
	result := make([]Rule, len(normalizer.rules))
	for i, compiled := range normalizer.rules {
		result[i] = compiled.rule
	}
	return result
}

type ruleValueKey struct {
	ruleName string
	original string
}

// Bindings maps placeholders bound during request normalization back to the
// current run's original literal values.
type Bindings struct {
	placeholderToOriginal map[string]string
	originalToPlaceholder map[ruleValueKey]string
	nextOrdinalByRule     map[string]int
	captureBoundValues    map[string]string
}

func newBindings() *Bindings {
	return &Bindings{
		placeholderToOriginal: make(map[string]string),
		originalToPlaceholder: make(map[ruleValueKey]string),
		nextOrdinalByRule:     make(map[string]int),
		captureBoundValues:    make(map[string]string),
	}
}

func (bindings *Bindings) bind(ruleName string, original string, fromCaptureGroup bool) string {
	key := ruleValueKey{ruleName: ruleName, original: original}
	if existing, ok := bindings.originalToPlaceholder[key]; ok {
		return existing
	}
	ordinal := bindings.nextOrdinalByRule[ruleName] + 1
	bindings.nextOrdinalByRule[ruleName] = ordinal
	placeholder := fmt.Sprintf("{{REPLAY:%s:%d}}", ruleName, ordinal)
	bindings.originalToPlaceholder[key] = placeholder
	bindings.placeholderToOriginal[placeholder] = original
	if fromCaptureGroup && original != "" {
		if _, exists := bindings.captureBoundValues[original]; !exists {
			bindings.captureBoundValues[original] = placeholder
		}
	}
	return placeholder
}

func (bindings *Bindings) clone() *Bindings {
	cloned := newBindings()
	for key, value := range bindings.placeholderToOriginal {
		cloned.placeholderToOriginal[key] = value
	}
	for key, value := range bindings.originalToPlaceholder {
		cloned.originalToPlaceholder[key] = value
	}
	for key, value := range bindings.nextOrdinalByRule {
		cloned.nextOrdinalByRule[key] = value
	}
	for key, value := range bindings.captureBoundValues {
		cloned.captureBoundValues[key] = value
	}
	return cloned
}

// Lookup returns the original value bound to placeholder, if present.
func (bindings *Bindings) Lookup(placeholder string) (string, bool) {
	if bindings == nil {
		return "", false
	}
	value, ok := bindings.placeholderToOriginal[placeholder]
	return value, ok
}

// Values returns a copy of the placeholder-to-original binding map.
func (bindings *Bindings) Values() map[string]string {
	if bindings == nil {
		return map[string]string{}
	}
	result := make(map[string]string, len(bindings.placeholderToOriginal))
	for placeholder, original := range bindings.placeholderToOriginal {
		result[placeholder] = original
	}
	return result
}

// Len returns the number of bound placeholders.
func (bindings *Bindings) Len() int {
	if bindings == nil {
		return 0
	}
	return len(bindings.placeholderToOriginal)
}

type textSegment struct {
	text        string
	placeholder bool
}

func (normalizer *Normalizer) normalizeString(input string, bindings *Bindings, replaceCaptureBound bool) string {
	if input == "" || len(normalizer.rules) == 0 {
		return input
	}

	segments := []textSegment{{text: input, placeholder: false}}
	for _, compiled := range normalizer.rules {
		segments = applyRuleToSegments(segments, compiled, bindings)
	}
	if replaceCaptureBound && bindings != nil && len(bindings.captureBoundValues) > 0 {
		segments = applyCaptureBoundValuesToSegments(segments, bindings.captureBoundValues)
	}

	var builder strings.Builder
	builder.Grow(len(input))
	for _, segment := range segments {
		builder.WriteString(segment.text)
	}
	return builder.String()
}

func applyRuleToSegments(segments []textSegment, compiled compiledRule, bindings *Bindings) []textSegment {
	var output []textSegment
	for _, segment := range segments {
		if segment.placeholder || segment.text == "" {
			output = append(output, segment)
			continue
		}
		output = append(output, applyRuleToPlainText(segment.text, compiled, bindings)...)
	}
	return output
}

func applyRuleToPlainText(text string, compiled compiledRule, bindings *Bindings) []textSegment {
	if compiled.rule.CaptureGroup == 0 {
		matches := compiled.pattern.FindAllStringIndex(text, -1)
		if len(matches) == 0 {
			return []textSegment{{text: text, placeholder: false}}
		}
		var result []textSegment
		cursor := 0
		for _, match := range matches {
			start, end := match[0], match[1]
			if end <= start {
				continue
			}
			if compiled.rule.RequireAlphanumericBoundaries && !hasAlphanumericBoundaries(text, start, end) {
				continue
			}
			if start > cursor {
				result = append(result, textSegment{text: text[cursor:start], placeholder: false})
			}
			placeholder := bindings.bind(compiled.rule.Name, text[start:end], false)
			result = append(result, textSegment{text: placeholder, placeholder: true})
			cursor = end
		}
		if cursor < len(text) {
			result = append(result, textSegment{text: text[cursor:], placeholder: false})
		}
		if len(result) == 0 {
			return []textSegment{{text: text, placeholder: false}}
		}
		return result
	}

	var result []textSegment
	cursor := 0
	searchOffset := 0

	for searchOffset <= len(text) {
		matchIndices := compiled.pattern.FindStringSubmatchIndex(text[searchOffset:])
		if matchIndices == nil {
			break
		}
		groupIndex := compiled.rule.CaptureGroup
		start := searchOffset + matchIndices[groupIndex*2]
		end := searchOffset + matchIndices[groupIndex*2+1]
		fullEnd := searchOffset + matchIndices[1]

		if start < 0 || end <= start {
			if fullEnd > searchOffset {
				searchOffset = fullEnd
			} else {
				searchOffset++
			}
			continue
		}

		if compiled.rule.RequireAlphanumericBoundaries && !hasAlphanumericBoundaries(text, start, end) {
			searchOffset = start + 1
			continue
		}

		if start > cursor {
			result = append(result, textSegment{text: text[cursor:start], placeholder: false})
		}
		matchedValue := text[start:end]
		placeholder := bindings.bind(compiled.rule.Name, matchedValue, true)
		result = append(result, textSegment{text: placeholder, placeholder: true})
		cursor = end
		searchOffset = end
	}

	if cursor < len(text) {
		result = append(result, textSegment{text: text[cursor:], placeholder: false})
	}
	if len(result) == 0 {
		return []textSegment{{text: text, placeholder: false}}
	}
	return result
}

func applyCaptureBoundValuesToSegments(segments []textSegment, captureBoundValues map[string]string) []textSegment {
	originals := make([]string, 0, len(captureBoundValues))
	for original := range captureBoundValues {
		originals = append(originals, original)
	}
	// Replace longest values first for deterministic prefix-safe substitution.
	sort.Slice(originals, func(i, j int) bool {
		if len(originals[i]) != len(originals[j]) {
			return len(originals[i]) > len(originals[j])
		}
		return originals[i] < originals[j]
	})

	current := segments
	for _, original := range originals {
		placeholder := captureBoundValues[original]
		var next []textSegment
		for _, segment := range current {
			if segment.placeholder || segment.text == "" {
				next = append(next, segment)
				continue
			}
			next = append(next, replaceBoundedLiteral(segment.text, original, placeholder)...)
		}
		current = next
	}
	return current
}

func replaceBoundedLiteral(text string, original string, placeholder string) []textSegment {
	if original == "" {
		return []textSegment{{text: text, placeholder: false}}
	}
	var result []textSegment
	cursor := 0
	searchOffset := 0

	for searchOffset <= len(text)-len(original) {
		relativeIndex := strings.Index(text[searchOffset:], original)
		if relativeIndex < 0 {
			break
		}
		start := searchOffset + relativeIndex
		end := start + len(original)
		if !hasAlphanumericBoundaries(text, start, end) {
			searchOffset = start + 1
			continue
		}
		if start > cursor {
			result = append(result, textSegment{text: text[cursor:start], placeholder: false})
		}
		result = append(result, textSegment{text: placeholder, placeholder: true})
		cursor = end
		searchOffset = end
	}

	if cursor < len(text) {
		result = append(result, textSegment{text: text[cursor:], placeholder: false})
	}
	if len(result) == 0 {
		return []textSegment{{text: text, placeholder: false}}
	}
	return result
}

func hasAlphanumericBoundaries(text string, start int, end int) bool {
	if start > 0 && isASCIIAlphanumeric(text[start-1]) {
		return false
	}
	if end < len(text) && isASCIIAlphanumeric(text[end]) {
		return false
	}
	return true
}

func isASCIIAlphanumeric(character byte) bool {
	return (character >= '0' && character <= '9') ||
		(character >= 'a' && character <= 'z') ||
		(character >= 'A' && character <= 'Z')
}

// NormalizeRequest normalizes the full trajectory request into a canonical
// NormalizedRequest, computes its whole-trajectory lookup key, and returns the
// placeholder bindings captured during normalization.
func (normalizer *Normalizer) NormalizeRequest(request Request) (NormalizedRequest, string, *Bindings, error) {
	bindings := newBindings()
	normalized, err := normalizer.normalizeRequestWithBindings(request, bindings)
	if err != nil {
		return NormalizedRequest{}, "", nil, err
	}
	key, err := normalizer.computeRequestKey(normalized)
	if err != nil {
		return NormalizedRequest{}, "", nil, err
	}
	return normalized, key, bindings, nil
}

func (normalizer *Normalizer) normalizeRequestWithBindings(request Request, bindings *Bindings) (NormalizedRequest, error) {
	normalized := NormalizedRequest{
		Model:        normalizer.normalizeString(request.Model, bindings, false),
		SystemPrompt: normalizer.normalizeString(request.SystemPrompt, bindings, false),
	}

	if len(request.Tools) > 0 {
		normalized.Tools = make([]any, len(request.Tools))
		for i, rawTool := range request.Tools {
			decoded, err := decodeJSONValue(rawTool)
			if err != nil {
				return NormalizedRequest{}, fmt.Errorf("decode tools[%d]: %w", i, err)
			}
			normalizedValue, err := normalizer.normalizeValue(decoded, bindings, false)
			if err != nil {
				return NormalizedRequest{}, fmt.Errorf("normalize tools[%d]: %w", i, err)
			}
			normalized.Tools[i] = normalizedValue
		}
	}

	if len(request.Settings) > 0 {
		normalizedSettings, err := normalizer.normalizeMap(request.Settings, bindings, false)
		if err != nil {
			return NormalizedRequest{}, fmt.Errorf("normalize settings: %w", err)
		}
		normalized.Settings = normalizedSettings
	}

	if len(request.ModelConfig) > 0 {
		normalizedModelConfig, err := normalizer.normalizeMap(request.ModelConfig, bindings, false)
		if err != nil {
			return NormalizedRequest{}, fmt.Errorf("normalize modelConfig: %w", err)
		}
		normalized.ModelConfig = normalizedModelConfig
	}

	if len(request.Messages) > 0 {
		normalized.Messages = make([]Message, len(request.Messages))
		for i, message := range request.Messages {
			normalizedMessage, err := normalizer.normalizeMessage(message, bindings)
			if err != nil {
				return NormalizedRequest{}, fmt.Errorf("normalize messages[%d]: %w", i, err)
			}
			normalized.Messages[i] = normalizedMessage
		}
	}

	if len(request.Extra) > 0 {
		normalizedExtra, err := normalizer.normalizeMap(request.Extra, bindings, false)
		if err != nil {
			return NormalizedRequest{}, fmt.Errorf("normalize extra: %w", err)
		}
		normalized.Extra = normalizedExtra
	}

	return normalized, nil
}

func (normalizer *Normalizer) normalizeMessage(message Message, bindings *Bindings) (Message, error) {
	normalized := Message{
		Role: normalizer.normalizeString(message.Role, bindings, false),
		Text: normalizer.normalizeString(message.Text, bindings, false),
	}
	if len(message.ToolCalls) > 0 {
		normalized.ToolCalls = make([]ToolCall, len(message.ToolCalls))
		for i, toolCall := range message.ToolCalls {
			normalizedToolCall, err := normalizer.normalizeToolCall(toolCall, bindings, false)
			if err != nil {
				return Message{}, fmt.Errorf("toolCalls[%d]: %w", i, err)
			}
			normalized.ToolCalls[i] = normalizedToolCall
		}
	}
	if len(message.ToolResults) > 0 {
		normalized.ToolResults = make([]ToolResult, len(message.ToolResults))
		for i, toolResult := range message.ToolResults {
			normalized.ToolResults[i] = ToolResult{
				ID:       normalizer.normalizeString(toolResult.ID, bindings, false),
				Name:     normalizer.normalizeString(toolResult.Name, bindings, false),
				Command:  normalizer.normalizeString(toolResult.Command, bindings, false),
				Output:   normalizer.normalizeString(toolResult.Output, bindings, false),
				ExitCode: toolResult.ExitCode,
				IsError:  toolResult.IsError,
			}
		}
	}
	if len(message.Parts) > 0 {
		normalized.Parts = make([]any, len(message.Parts))
		for i, part := range message.Parts {
			normalizedPart, err := normalizer.normalizeValue(part, bindings, false)
			if err != nil {
				return Message{}, fmt.Errorf("parts[%d]: %w", i, err)
			}
			normalized.Parts[i] = normalizedPart
		}
	}
	return normalized, nil
}

func (normalizer *Normalizer) normalizeToolCall(toolCall ToolCall, bindings *Bindings, replaceCaptureBound bool) (ToolCall, error) {
	normalized := ToolCall{
		ID:      normalizer.normalizeString(toolCall.ID, bindings, replaceCaptureBound),
		Name:    normalizer.normalizeString(toolCall.Name, bindings, replaceCaptureBound),
		Command: normalizer.normalizeString(toolCall.Command, bindings, replaceCaptureBound),
		Opaque:  normalizer.normalizeString(toolCall.Opaque, bindings, replaceCaptureBound),
	}
	if len(toolCall.Arguments) > 0 {
		normalizedArguments, err := normalizer.normalizeMap(toolCall.Arguments, bindings, replaceCaptureBound)
		if err != nil {
			return ToolCall{}, fmt.Errorf("arguments: %w", err)
		}
		normalized.Arguments = normalizedArguments
	}
	return normalized, nil
}

func (normalizer *Normalizer) normalizeMap(input map[string]any, bindings *Bindings, replaceCaptureBound bool) (map[string]any, error) {
	if input == nil {
		return nil, nil
	}
	keys := make([]string, 0, len(input))
	for key := range input {
		keys = append(keys, key)
	}
	slices.Sort(keys)

	result := make(map[string]any, len(input))
	for _, key := range keys {
		normalizedValue, err := normalizer.normalizeValue(input[key], bindings, replaceCaptureBound)
		if err != nil {
			return nil, fmt.Errorf("key %q: %w", key, err)
		}
		result[key] = normalizedValue
	}
	return result, nil
}

func (normalizer *Normalizer) normalizeValue(value any, bindings *Bindings, replaceCaptureBound bool) (any, error) {
	if value == nil {
		return nil, nil
	}
	switch typed := value.(type) {
	case string:
		return normalizer.normalizeString(typed, bindings, replaceCaptureBound), nil
	case bool:
		return typed, nil
	case json.Number:
		return canonicalizeJSONNumber(typed)
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		encoded, err := json.Marshal(typed)
		if err != nil {
			return nil, err
		}
		return canonicalizeJSONNumber(json.Number(encoded))
	case map[string]any:
		return normalizer.normalizeMap(typed, bindings, replaceCaptureBound)
	case []any:
		result := make([]any, len(typed))
		for i, element := range typed {
			normalizedElement, err := normalizer.normalizeValue(element, bindings, replaceCaptureBound)
			if err != nil {
				return nil, fmt.Errorf("[%d]: %w", i, err)
			}
			result[i] = normalizedElement
		}
		return result, nil
	case json.RawMessage:
		decoded, err := decodeJSONValue(typed)
		if err != nil {
			return nil, err
		}
		return normalizer.normalizeValue(decoded, bindings, replaceCaptureBound)
	default:
		// Normalize arbitrary Go structs/slices/maps via JSON round-trip for canonical structure.
		encoded, err := json.Marshal(typed)
		if err != nil {
			return nil, fmt.Errorf("marshal value of type %T: %w", typed, err)
		}
		decoded, err := decodeJSONValue(encoded)
		if err != nil {
			return nil, fmt.Errorf("decode value of type %T: %w", typed, err)
		}
		return normalizer.normalizeValue(decoded, bindings, replaceCaptureBound)
	}
}

func decodeJSONValue(data []byte) (any, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("unexpected trailing JSON content")
		}
		return nil, fmt.Errorf("invalid trailing JSON content: %w", err)
	}
	return value, nil
}

func canonicalizeJSONNumber(number json.Number) (json.Number, error) {
	raw := number.String()
	if intValue, intErr := strconv.ParseInt(raw, 10, 64); intErr == nil {
		return json.Number(strconv.FormatInt(intValue, 10)), nil
	} else if floatValue, floatErr := strconv.ParseFloat(raw, 64); floatErr == nil {
		const maxExactFloat64Integer = 1 << 53
		if floatValue >= -maxExactFloat64Integer && floatValue <= maxExactFloat64Integer && floatValue == math.Trunc(floatValue) {
			return json.Number(strconv.FormatInt(int64(floatValue), 10)), nil
		}
		return json.Number(strconv.FormatFloat(floatValue, 'g', -1, 64)), nil
	} else {
		return "", fmt.Errorf("invalid JSON number %q: %w", raw, floatErr)
	}
}

// NormalizeResponse normalizes a model response using the bindings captured from
// its corresponding request. Any identifiers matching the request reuse the same
// placeholders; identifiers appearing only in the response receive fresh
// placeholders (which will trigger the unbound-placeholder guard on replay).
func (normalizer *Normalizer) NormalizeResponse(response Response, requestBindings *Bindings) (Response, error) {
	var workingBindings *Bindings
	if requestBindings != nil {
		workingBindings = requestBindings.clone()
	} else {
		workingBindings = newBindings()
	}

	normalized := Response{
		StatusCode:   response.StatusCode,
		FinishReason: response.FinishReason,
		Error:        response.Error,
		Truncated:    response.Truncated,
		Filtered:     response.Filtered,
		Text:         normalizer.normalizeString(response.Text, workingBindings, true),
		Usage:        response.Usage,
	}

	if len(response.ToolCalls) > 0 {
		normalized.ToolCalls = make([]ToolCall, len(response.ToolCalls))
		for i, toolCall := range response.ToolCalls {
			normalizedToolCall, err := normalizer.normalizeToolCall(toolCall, workingBindings, true)
			if err != nil {
				return Response{}, fmt.Errorf("normalize response toolCalls[%d]: %w", i, err)
			}
			normalized.ToolCalls[i] = normalizedToolCall
		}
	}

	if len(bytes.TrimSpace(response.RawBody)) > 0 {
		decoded, err := decodeJSONValue(response.RawBody)
		if err != nil {
			return Response{}, fmt.Errorf("decode response rawBody: %w", err)
		}
		normalizedBody, err := normalizer.normalizeValue(decoded, workingBindings, true)
		if err != nil {
			return Response{}, fmt.Errorf("normalize response rawBody: %w", err)
		}
		encoded, err := json.Marshal(normalizedBody)
		if err != nil {
			return Response{}, fmt.Errorf("marshal normalized response rawBody: %w", err)
		}
		normalized.RawBody = json.RawMessage(encoded)
	}

	if len(response.Headers) > 0 {
		headerKeys := make([]string, 0, len(response.Headers))
		for key := range response.Headers {
			headerKeys = append(headerKeys, key)
		}
		slices.Sort(headerKeys)
		normalized.Headers = make(map[string]string, len(response.Headers))
		for _, key := range headerKeys {
			normalized.Headers[key] = normalizer.normalizeString(response.Headers[key], workingBindings, true)
		}
	}

	return normalized, nil
}

// RestoreResponse substitutes placeholders in a recorded normalized response
// with the current run's bound values. If any placeholder in the response is not
// present in bindings, RestoreResponse returns the list of unbound placeholders
// and an error wrapping ErrUnboundPlaceholder without serving the response.
func RestoreResponse(recorded Response, bindings *Bindings) (Response, []string, error) {
	unboundSet := make(map[string]struct{})
	restoreText := func(text string) string {
		if text == "" {
			return text
		}
		return placeholderPattern.ReplaceAllStringFunc(text, func(placeholder string) string {
			if value, ok := bindings.Lookup(placeholder); ok {
				return value
			}
			unboundSet[placeholder] = struct{}{}
			return placeholder
		})
	}

	restored := Response{
		StatusCode:   recorded.StatusCode,
		FinishReason: recorded.FinishReason,
		Error:        recorded.Error,
		Truncated:    recorded.Truncated,
		Filtered:     recorded.Filtered,
		Text:         restoreText(recorded.Text),
		Usage:        recorded.Usage,
	}

	if len(recorded.ToolCalls) > 0 {
		restored.ToolCalls = make([]ToolCall, len(recorded.ToolCalls))
		for i, toolCall := range recorded.ToolCalls {
			restoredArguments, err := restoreMap(toolCall.Arguments, restoreText)
			if err != nil {
				return Response{}, nil, fmt.Errorf("restore toolCalls[%d].arguments: %w", i, err)
			}
			restored.ToolCalls[i] = ToolCall{
				ID:        restoreText(toolCall.ID),
				Name:      restoreText(toolCall.Name),
				Command:   restoreText(toolCall.Command),
				Arguments: restoredArguments,
				Opaque:    restoreText(toolCall.Opaque),
			}
		}
	}

	if len(bytes.TrimSpace(recorded.RawBody)) > 0 {
		decoded, err := decodeJSONValue(recorded.RawBody)
		if err != nil {
			return Response{}, nil, fmt.Errorf("decode recorded rawBody: %w", err)
		}
		restoredBody, err := restoreValue(decoded, restoreText)
		if err != nil {
			return Response{}, nil, fmt.Errorf("restore recorded rawBody: %w", err)
		}
		encoded, err := json.Marshal(restoredBody)
		if err != nil {
			return Response{}, nil, fmt.Errorf("marshal restored rawBody: %w", err)
		}
		restored.RawBody = json.RawMessage(encoded)
	}

	if len(recorded.Headers) > 0 {
		restored.Headers = make(map[string]string, len(recorded.Headers))
		for key, value := range recorded.Headers {
			restored.Headers[key] = restoreText(value)
		}
	}

	if len(unboundSet) > 0 {
		unbound := make([]string, 0, len(unboundSet))
		for placeholder := range unboundSet {
			unbound = append(unbound, placeholder)
		}
		slices.Sort(unbound)
		return Response{}, unbound, fmt.Errorf("%s: %w", strings.Join(unbound, ", "), ErrUnboundPlaceholder)
	}

	return restored, nil, nil
}

func restoreMap(input map[string]any, restoreText func(string) string) (map[string]any, error) {
	if input == nil {
		return nil, nil
	}
	keys := make([]string, 0, len(input))
	for key := range input {
		keys = append(keys, key)
	}
	slices.Sort(keys)

	result := make(map[string]any, len(input))
	for _, key := range keys {
		restoredValue, err := restoreValue(input[key], restoreText)
		if err != nil {
			return nil, fmt.Errorf("key %q: %w", key, err)
		}
		result[key] = restoredValue
	}
	return result, nil
}

func restoreValue(value any, restoreText func(string) string) (any, error) {
	if value == nil {
		return nil, nil
	}
	switch typed := value.(type) {
	case string:
		return restoreText(typed), nil
	case bool, json.Number, int, int64, float64:
		return typed, nil
	case map[string]any:
		return restoreMap(typed, restoreText)
	case []any:
		result := make([]any, len(typed))
		for i, element := range typed {
			restoredElement, err := restoreValue(element, restoreText)
			if err != nil {
				return nil, fmt.Errorf("[%d]: %w", i, err)
			}
			result[i] = restoredElement
		}
		return result, nil
	default:
		encoded, err := json.Marshal(typed)
		if err != nil {
			return nil, err
		}
		decoded, err := decodeJSONValue(encoded)
		if err != nil {
			return nil, err
		}
		return restoreValue(decoded, restoreText)
	}
}

type keyEnvelope struct {
	SchemaVersion     int               `json:"schemaVersion"`
	NormalizerVersion string            `json:"normalizerVersion"`
	Request           NormalizedRequest `json:"request"`
}

func (normalizer *Normalizer) computeRequestKey(normalized NormalizedRequest) (string, error) {
	envelope := keyEnvelope{
		SchemaVersion:     CurrentRecordingSchemaVersion,
		NormalizerVersion: normalizer.effectiveVersion,
		Request:           normalized,
	}
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return "", fmt.Errorf("marshal request key envelope: %w", err)
	}
	digest := sha256.Sum256(encoded)
	return "sha256:" + hex.EncodeToString(digest[:]), nil
}

// ComputeResponseHash returns a deterministic content hash (sha256:<hex>) for a
// normalized response.
func ComputeResponseHash(response Response) (string, error) {
	encoded, err := json.Marshal(response)
	if err != nil {
		return "", fmt.Errorf("marshal response for hashing: %w", err)
	}
	digest := sha256.Sum256(encoded)
	return "sha256:" + hex.EncodeToString(digest[:]), nil
}
