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
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"

	"github.com/pmezard/go-difflib/difflib"
)

const (
	maxClosestCandidatesToRefine = 5
	maxFieldDiffs                = 10
	maxFieldValueLength          = 256
	maxUnifiedDiffBytes          = 4096
	unifiedDiffContextLines      = 2
)

type diagnosticCandidate struct {
	key               string
	normalizerVersion string
	normalizedRequest NormalizedRequest
}

type scoredCandidate struct {
	candidate     diagnosticCandidate
	formattedText string
	fastScore     float64
}

func diagnoseClosestMiss(
	missedRequest NormalizedRequest,
	currentNormalizerVersion string,
	candidatesInput []diagnosticCandidate,
) *ClosestMatch {
	if len(candidatesInput) == 0 {
		return nil
	}

	missedText := formatNormalizedRequest(missedRequest)
	missedLineCounts := countLines(missedText)

	candidates := make([]scoredCandidate, 0, len(candidatesInput))
	for _, item := range candidatesInput {
		entryText := formatNormalizedRequest(item.normalizedRequest)
		fastScore := diceLineSimilarity(missedLineCounts, countLines(entryText))
		candidates = append(candidates, scoredCandidate{
			candidate:     item,
			formattedText: entryText,
			fastScore:     fastScore,
		})
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].fastScore != candidates[j].fastScore {
			return candidates[i].fastScore > candidates[j].fastScore
		}
		return candidates[i].candidate.key < candidates[j].candidate.key
	})

	refineLimit := min(len(candidates), maxClosestCandidatesToRefine)
	missedLines := difflib.SplitLines(missedText)

	var bestCandidate *diagnosticCandidate
	var bestFormatted string
	bestSimilarity := -1.0

	for i := 0; i < refineLimit; i++ {
		scored := candidates[i]
		candidateLines := difflib.SplitLines(scored.formattedText)
		matcher := difflib.NewMatcher(candidateLines, missedLines)
		similarity := matcher.Ratio()
		if similarity > bestSimilarity || (similarity == bestSimilarity && (bestCandidate == nil || scored.candidate.key < bestCandidate.key)) {
			bestSimilarity = similarity
			candidateCopy := scored.candidate
			bestCandidate = &candidateCopy
			bestFormatted = scored.formattedText
		}
	}

	if bestCandidate == nil {
		return nil
	}

	fieldDiffs := diffNormalizedRequests(bestCandidate.normalizedRequest, missedRequest)
	firstDifferencePath := ""
	if bestCandidate.normalizerVersion != currentNormalizerVersion && len(fieldDiffs) == 0 {
		firstDifferencePath = "normalizerVersion"
		fieldDiffs = append(fieldDiffs, FieldDiff{
			Path:     "normalizerVersion",
			Recorded: bestCandidate.normalizerVersion,
			Actual:   currentNormalizerVersion,
		})
	} else if len(fieldDiffs) > 0 {
		firstDifferencePath = fieldDiffs[0].Path
	}

	unifiedDiff, diffErr := difflib.GetUnifiedDiffString(difflib.UnifiedDiff{
		A:        difflib.SplitLines(bestFormatted),
		B:        missedLines,
		FromFile: "recorded",
		ToFile:   "actual",
		Context:  unifiedDiffContextLines,
	})
	if diffErr != nil {
		unifiedDiff = fmt.Sprintf("unable to render unified diff: %v", diffErr)
	}
	unifiedDiff = truncateString(unifiedDiff, maxUnifiedDiffBytes)

	shortKey := bestCandidate.key
	if len(shortKey) > 19 {
		shortKey = shortKey[:19] + "..."
	}

	var summary string
	if firstDifferencePath != "" {
		summary = fmt.Sprintf("closest recorded key %s (similarity %.2f): first difference at %s", shortKey, bestSimilarity, firstDifferencePath)
	} else {
		summary = fmt.Sprintf("closest recorded key %s (similarity %.2f)", shortKey, bestSimilarity)
	}
	if bestCandidate.normalizerVersion != currentNormalizerVersion && firstDifferencePath != "normalizerVersion" {
		summary += fmt.Sprintf(" (normalizer version %q vs %q)", bestCandidate.normalizerVersion, currentNormalizerVersion)
	}

	return &ClosestMatch{
		Key:                 bestCandidate.key,
		Similarity:          bestSimilarity,
		NormalizerVersion:   bestCandidate.normalizerVersion,
		FirstDifferencePath: firstDifferencePath,
		FieldDiffs:          fieldDiffs,
		UnifiedDiff:         unifiedDiff,
		Summary:             summary,
	}
}

func formatNormalizedRequest(request NormalizedRequest) string {
	encoded, err := json.MarshalIndent(request, "", "  ")
	if err != nil {
		return fmt.Sprintf("%+v", request)
	}
	return string(encoded) + "\n"
}

func countLines(text string) map[string]int {
	lines := strings.Split(text, "\n")
	counts := make(map[string]int, len(lines))
	for _, line := range lines {
		counts[line]++
	}
	return counts
}

func diceLineSimilarity(left map[string]int, right map[string]int) float64 {
	var leftTotal, rightTotal, overlap int
	for line, leftCount := range left {
		leftTotal += leftCount
		if rightCount := right[line]; rightCount > 0 {
			overlap += min(leftCount, rightCount)
		}
	}
	for _, rightCount := range right {
		rightTotal += rightCount
	}
	if leftTotal+rightTotal == 0 {
		return 1.0
	}
	return float64(2*overlap) / float64(leftTotal+rightTotal)
}

func diffNormalizedRequests(recorded NormalizedRequest, actual NormalizedRequest) []FieldDiff {
	var diffs []FieldDiff
	appendDiff := func(path string, recordedValue string, actualValue string) {
		if len(diffs) >= maxFieldDiffs {
			return
		}
		diffs = append(diffs, FieldDiff{
			Path:     path,
			Recorded: truncateString(recordedValue, maxFieldValueLength),
			Actual:   truncateString(actualValue, maxFieldValueLength),
		})
	}

	if recorded.Model != actual.Model {
		appendDiff("model", recorded.Model, actual.Model)
	}
	if recorded.SystemPrompt != actual.SystemPrompt {
		appendDiff("systemPrompt", recorded.SystemPrompt, actual.SystemPrompt)
	}
	if !reflect.DeepEqual(recorded.Tools, actual.Tools) {
		diffAnySlice("tools", recorded.Tools, actual.Tools, appendDiff)
	}
	if !reflect.DeepEqual(recorded.Settings, actual.Settings) {
		diffAnyMap("settings", recorded.Settings, actual.Settings, appendDiff)
	}
	if !reflect.DeepEqual(recorded.ModelConfig, actual.ModelConfig) {
		diffAnyMap("modelConfig", recorded.ModelConfig, actual.ModelConfig, appendDiff)
	}
	diffMessages(recorded.Messages, actual.Messages, appendDiff)
	if !reflect.DeepEqual(recorded.Extra, actual.Extra) {
		diffAnyMap("extra", recorded.Extra, actual.Extra, appendDiff)
	}

	return diffs
}

func diffMessages(recorded []Message, actual []Message, appendDiff func(path, recordedValue, actualValue string)) {
	commonLength := min(len(recorded), len(actual))
	for i := 0; i < commonLength; i++ {
		prefix := fmt.Sprintf("messages[%d]", i)
		if recorded[i].Role != actual[i].Role {
			appendDiff(prefix+".role", recorded[i].Role, actual[i].Role)
		}
		if recorded[i].Text != actual[i].Text {
			appendDiff(prefix+".text", recorded[i].Text, actual[i].Text)
		}
		diffToolCalls(prefix+".toolCalls", recorded[i].ToolCalls, actual[i].ToolCalls, appendDiff)
		diffToolResults(prefix+".toolResults", recorded[i].ToolResults, actual[i].ToolResults, appendDiff)
		if !reflect.DeepEqual(recorded[i].Parts, actual[i].Parts) {
			diffAnySlice(prefix+".parts", recorded[i].Parts, actual[i].Parts, appendDiff)
		}
	}
	if len(recorded) != len(actual) {
		appendDiff("messages.length", fmt.Sprintf("%d", len(recorded)), fmt.Sprintf("%d", len(actual)))
	}
}

func diffToolCalls(prefix string, recorded []ToolCall, actual []ToolCall, appendDiff func(path, recordedValue, actualValue string)) {
	commonLength := min(len(recorded), len(actual))
	for i := 0; i < commonLength; i++ {
		itemPrefix := fmt.Sprintf("%s[%d]", prefix, i)
		if recorded[i].ID != actual[i].ID {
			appendDiff(itemPrefix+".id", recorded[i].ID, actual[i].ID)
		}
		if recorded[i].Name != actual[i].Name {
			appendDiff(itemPrefix+".name", recorded[i].Name, actual[i].Name)
		}
		if recorded[i].Command != actual[i].Command {
			appendDiff(itemPrefix+".command", recorded[i].Command, actual[i].Command)
		}
		if recorded[i].Opaque != actual[i].Opaque {
			appendDiff(itemPrefix+".opaque", recorded[i].Opaque, actual[i].Opaque)
		}
		if !reflect.DeepEqual(recorded[i].Arguments, actual[i].Arguments) {
			diffAnyMap(itemPrefix+".arguments", recorded[i].Arguments, actual[i].Arguments, appendDiff)
		}
	}
	if len(recorded) != len(actual) {
		appendDiff(prefix+".length", fmt.Sprintf("%d", len(recorded)), fmt.Sprintf("%d", len(actual)))
	}
}

func diffToolResults(prefix string, recorded []ToolResult, actual []ToolResult, appendDiff func(path, recordedValue, actualValue string)) {
	commonLength := min(len(recorded), len(actual))
	for i := 0; i < commonLength; i++ {
		itemPrefix := fmt.Sprintf("%s[%d]", prefix, i)
		if recorded[i].ID != actual[i].ID {
			appendDiff(itemPrefix+".id", recorded[i].ID, actual[i].ID)
		}
		if recorded[i].Name != actual[i].Name {
			appendDiff(itemPrefix+".name", recorded[i].Name, actual[i].Name)
		}
		if recorded[i].Command != actual[i].Command {
			appendDiff(itemPrefix+".command", recorded[i].Command, actual[i].Command)
		}
		if recorded[i].Output != actual[i].Output {
			appendDiff(itemPrefix+".output", recorded[i].Output, actual[i].Output)
		}
		if recorded[i].ExitCode != actual[i].ExitCode {
			appendDiff(itemPrefix+".exitCode", fmt.Sprintf("%d", recorded[i].ExitCode), fmt.Sprintf("%d", actual[i].ExitCode))
		}
		if recorded[i].IsError != actual[i].IsError {
			appendDiff(itemPrefix+".isError", fmt.Sprintf("%t", recorded[i].IsError), fmt.Sprintf("%t", actual[i].IsError))
		}
	}
	if len(recorded) != len(actual) {
		appendDiff(prefix+".length", fmt.Sprintf("%d", len(recorded)), fmt.Sprintf("%d", len(actual)))
	}
}

func diffAnyMap(prefix string, recorded map[string]any, actual map[string]any, appendDiff func(path, recordedValue, actualValue string)) {
	keySet := make(map[string]struct{}, len(recorded)+len(actual))
	for key := range recorded {
		keySet[key] = struct{}{}
	}
	for key := range actual {
		keySet[key] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	slices.Sort(keys)

	for _, key := range keys {
		recordedValue, hasRecorded := recorded[key]
		actualValue, hasActual := actual[key]
		path := prefix + "." + key
		if !hasRecorded {
			appendDiff(path, "<missing>", formatCompactJSON(actualValue))
			continue
		}
		if !hasActual {
			appendDiff(path, formatCompactJSON(recordedValue), "<missing>")
			continue
		}
		diffAnyValue(path, recordedValue, actualValue, appendDiff)
	}
}

func diffAnySlice(prefix string, recorded []any, actual []any, appendDiff func(path, recordedValue, actualValue string)) {
	commonLength := min(len(recorded), len(actual))
	for i := 0; i < commonLength; i++ {
		diffAnyValue(fmt.Sprintf("%s[%d]", prefix, i), recorded[i], actual[i], appendDiff)
	}
	if len(recorded) != len(actual) {
		appendDiff(prefix+".length", fmt.Sprintf("%d", len(recorded)), fmt.Sprintf("%d", len(actual)))
	}
}

func diffAnyValue(path string, recorded any, actual any, appendDiff func(path, recordedValue, actualValue string)) {
	if reflect.DeepEqual(recorded, actual) {
		return
	}
	recordedMap, recordedIsMap := recorded.(map[string]any)
	actualMap, actualIsMap := actual.(map[string]any)
	if recordedIsMap && actualIsMap {
		diffAnyMap(path, recordedMap, actualMap, appendDiff)
		return
	}
	recordedSlice, recordedIsSlice := recorded.([]any)
	actualSlice, actualIsSlice := actual.([]any)
	if recordedIsSlice && actualIsSlice {
		diffAnySlice(path, recordedSlice, actualSlice, appendDiff)
		return
	}
	appendDiff(path, formatCompactJSON(recorded), formatCompactJSON(actual))
}

func formatCompactJSON(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprintf("%v", value)
	}
	return string(encoded)
}

func truncateString(text string, limit int) string {
	if limit <= 0 || len(text) <= limit {
		return text
	}
	const ellipsis = "...[truncated]"
	if limit <= len(ellipsis) {
		return text[:limit]
	}
	return text[:limit-len(ellipsis)] + ellipsis
}
