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

// Package main provides a lightweight CLI for computing eval statistics
// from JSONL streams of sample evaluations.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"text/tabwriter"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/stats"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
)

// EvalRecord represents one record in the input JSONL.
type EvalRecord struct {
	Eval           string   `json:"eval"`
	SampleID       string   `json:"sample_id"`
	BaseScore      *float64 `json:"base_score,omitempty"`
	PRScore        *float64 `json:"pr_score,omitempty"`
	CandidateScore *float64 `json:"candidate_score,omitempty"`
}

// EvalSummary holds computed statistics for output formatting.
type EvalSummary struct {
	Eval     string               `json:"eval"`
	BaseMean float64              `json:"base_mean"`
	PRMean   float64              `json:"pr_mean"`
	Delta    float64              `json:"delta"`
	CILow    float64              `json:"ci_lower"`
	CIHigh   float64              `json:"ci_upper"`
	Decision stats.Decision       `json:"decision"`
	Estimate stats.PairedEstimate `json:"estimate"`
}

// RunOutput encapsulates the full CLI output in JSON mode.
type RunOutput struct {
	Evals   []EvalSummary    `json:"evals"`
	Verdict stats.RunVerdict `json:"verdict"`
}

// SingleRunEvalSummary holds per-eval stats for JSON output from a Run object.
type SingleRunEvalSummary struct {
	Eval        string                       `json:"eval"`
	Phase       string                       `json:"phase"`
	Samples     int                          `json:"samples"`
	Successes   int                          `json:"successes"`
	SuccessRate *float64                     `json:"successRate,omitempty"`
	CI          *v1alpha1.ConfidenceInterval `json:"ci,omitempty"`
}

// SingleRunOutput encapsulates the Run output in JSON mode.
type SingleRunOutput struct {
	Run       string                       `json:"run"`
	Phase     string                       `json:"phase"`
	Evals     []SingleRunEvalSummary       `json:"evals"`
	Summary   *v1alpha1.RunSummary         `json:"summary,omitempty"`
	Discovery *v1alpha1.RunDiscoveryStatus `json:"discovery,omitempty"`
}

func main() {
	margin := flag.Float64("margin", 0.05, "Equivalence margin for stopping rule (e.g. 0.05 for ±0.05)")
	conf := flag.Float64("confidence", 0.95, "Confidence level (e.g. 0.95 for 95% CI)")
	sampleCap := flag.Int("sample-cap", 0, "Sample cap (0 for unlimited)")
	budget := flag.Float64("budget", 0.0, "Spend budget in dollars (0 for unlimited)")
	spent := flag.Float64("spent", 0.0, "Current spend in dollars")
	final := flag.Bool("final", false, "Treat input as complete run: sets sample cap to samples run so unresolved evals become inconclusive rather than continue")
	jsonOut := flag.Bool("json", false, "Output results in JSON format")
	fromRun := flag.String("from-run", "", "Read Run by name from Kubernetes cluster and print per-eval statistics")
	fromComparison := flag.String("from-comparison", "", "Read Comparison by name from Kubernetes cluster and print comparison statistics")
	namespace := flag.String("namespace", "eval-runner", "Kubernetes namespace for -from-run and -from-comparison (defaults to eval-runner)")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: evalstats [flags] [file.jsonl]\n\n")
		fmt.Fprintf(os.Stderr, "Reads JSONL lines of {eval, sample_id, base_score, pr_score} and outputs\n")
		fmt.Fprintf(os.Stderr, "per-eval paired statistics and the run-level verdict.\n\n")
		fmt.Fprintf(os.Stderr, "Alternatively, use -from-run <name> or -from-comparison <name> to inspect results from the cluster.\n\n")
		fmt.Fprintf(os.Stderr, "Flags:\n")
		flag.PrintDefaults()
	}

	flag.Parse()

	if *fromComparison != "" {
		cfg, err := config.GetConfig()
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error getting Kubernetes config: %v\n", err)
			os.Exit(1)
		}

		scheme := runtime.NewScheme()
		utilruntime.Must(clientgoscheme.AddToScheme(scheme))
		utilruntime.Must(v1alpha1.AddToScheme(scheme))

		cl, err := client.New(cfg, client.Options{Scheme: scheme})
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error creating Kubernetes client: %v\n", err)
			os.Exit(1)
		}

		compNS := *namespace
		compName := *fromComparison
		if strings.Contains(compName, "/") {
			parts := strings.SplitN(compName, "/", 2)
			compNS = parts[0]
			compName = parts[1]
		}

		var comp v1alpha1.Comparison
		if err := cl.Get(context.Background(), types.NamespacedName{Namespace: compNS, Name: compName}, &comp); err != nil {
			fmt.Fprintf(os.Stderr, "Error getting Comparison %s/%s: %v\n", compNS, compName, err)
			os.Exit(1)
		}

		if *jsonOut {
			if err := PrintComparisonJSON(os.Stdout, &comp); err != nil {
				fmt.Fprintf(os.Stderr, "Error formatting JSON: %v\n", err)
				os.Exit(1)
			}
			return
		}

		if err := PrintComparisonTable(os.Stdout, &comp); err != nil {
			fmt.Fprintf(os.Stderr, "Error printing table: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if *fromRun != "" {
		cfg, err := config.GetConfig()
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error getting Kubernetes config: %v\n", err)
			os.Exit(1)
		}

		scheme := runtime.NewScheme()
		utilruntime.Must(clientgoscheme.AddToScheme(scheme))
		utilruntime.Must(v1alpha1.AddToScheme(scheme))

		cl, err := client.New(cfg, client.Options{Scheme: scheme})
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error creating Kubernetes client: %v\n", err)
			os.Exit(1)
		}

		runNS := *namespace
		runName := *fromRun
		if strings.Contains(runName, "/") {
			parts := strings.SplitN(runName, "/", 2)
			runNS = parts[0]
			runName = parts[1]
		}

		var run v1alpha1.Run
		if err := cl.Get(context.Background(), types.NamespacedName{Namespace: runNS, Name: runName}, &run); err != nil {
			fmt.Fprintf(os.Stderr, "Error getting Run %s/%s: %v\n", runNS, runName, err)
			os.Exit(1)
		}

		if *jsonOut {
			if err := PrintRunJSON(os.Stdout, &run); err != nil {
				fmt.Fprintf(os.Stderr, "Error encoding JSON output: %v\n", err)
				os.Exit(1)
			}
			return
		}

		if err := PrintRunTable(os.Stdout, &run); err != nil {
			fmt.Fprintf(os.Stderr, "Error writing output: %v\n", err)
			os.Exit(1)
		}
		return
	}

	var reader io.Reader = os.Stdin
	if flag.NArg() > 0 && flag.Arg(0) != "-" {
		f, err := os.Open(flag.Arg(0))
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error opening file %s: %v\n", flag.Arg(0), err)
			os.Exit(1)
		}
		defer func() {
			if closeErr := f.Close(); closeErr != nil {
				fmt.Fprintf(os.Stderr, "Warning: error closing %s: %v\n", flag.Arg(0), closeErr)
			}
		}()
		reader = f
	}

	evalsCand := make(map[string][]stats.SampleScore)
	evalsBase := make(map[string][]stats.SampleScore)

	scanner := bufio.NewScanner(reader)
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		var rec EvalRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			fmt.Fprintf(os.Stderr, "Warning: failed to parse JSON at line %d: %v\n", lineNum, err)
			continue
		}

		evalID := rec.Eval
		if evalID == "" {
			evalID = "default"
		}

		prScore := rec.PRScore
		if prScore == nil {
			prScore = rec.CandidateScore
		}

		if prScore != nil {
			evalsCand[evalID] = append(evalsCand[evalID], stats.SampleScore{
				ID:    rec.SampleID,
				Score: *prScore,
			})
		}

		if rec.BaseScore != nil {
			evalsBase[evalID] = append(evalsBase[evalID], stats.SampleScore{
				ID:    rec.SampleID,
				Score: *rec.BaseScore,
			})
		}
	}

	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "Error reading input: %v\n", err)
		os.Exit(1)
	}

	// Gather all unique eval names
	evalNamesMap := make(map[string]struct{})
	for e := range evalsCand {
		evalNamesMap[e] = struct{}{}
	}
	for e := range evalsBase {
		evalNamesMap[e] = struct{}{}
	}

	var evalNames []string
	for e := range evalNamesMap {
		evalNames = append(evalNames, e)
	}
	sort.Strings(evalNames)

	var summaries []EvalSummary
	var reports []stats.EvalReport

	for _, name := range evalNames {
		cand := evalsCand[name]
		base := evalsBase[name]

		est := stats.ComparePaired(cand, base, *conf)
		capToUse := *sampleCap
		if *final && capToUse == 0 {
			capToUse = est.NumPairs
		}
		dec := stats.Decide(est, *margin, est.NumPairs, capToUse, *spent, *budget)

		summaries = append(summaries, EvalSummary{
			Eval:     name,
			BaseMean: est.BaseMean,
			PRMean:   est.CandidateMean,
			Delta:    est.MeanDelta,
			CILow:    est.CI.Lower,
			CIHigh:   est.CI.Upper,
			Decision: dec,
			Estimate: est,
		})

		reports = append(reports, stats.EvalReport{
			ID:           name,
			Label:        dec.Label,
			Estimate:     est,
			PImprovement: est.PImprovement,
		})
	}

	verdict := stats.AggregateVerdict(reports)

	if *jsonOut {
		out := RunOutput{
			Evals:   summaries,
			Verdict: verdict,
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(out); err != nil {
			fmt.Fprintf(os.Stderr, "Error encoding JSON output: %v\n", err)
			os.Exit(1)
		}
		return
	}

	// Text table output
	if err := printTable(summaries); err != nil {
		fmt.Fprintf(os.Stderr, "Error writing output: %v\n", err)
		os.Exit(1)
	}

	fmt.Println()
	fmt.Printf("VERDICT: %s · P(improvement) = %.2f\n", verdict.Verdict, verdict.PImprovement)
	if verdict.Summary != "" {
		fmt.Printf("Summary: %s\n", verdict.Summary)
	}
}

func printTable(summaries []EvalSummary) error {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
	if _, err := fmt.Fprintln(w, "EVAL\tBASE\tTHIS PR\tΔ (95% CI)\tLABEL\tN\tDROPPED"); err != nil {
		return err
	}
	for _, s := range summaries {
		deltaStr := fmt.Sprintf("%+.2f [%+.2f, %+.2f]", s.Delta, s.CILow, s.CIHigh)
		droppedStr := fmt.Sprintf("%d/%d", s.Estimate.DroppedCandidate, s.Estimate.DroppedBaseline)
		if _, err := fmt.Fprintf(w, "%s\t%.2f\t%.2f\t%s\t%s\t%d\t%s\n",
			s.Eval,
			s.BaseMean,
			s.PRMean,
			deltaStr,
			s.Decision.Label,
			s.Estimate.NumPairs,
			droppedStr,
		); err != nil {
			return err
		}
	}
	return w.Flush()
}

// PrintRunTable writes a formatted table of evals with success rates and confidence intervals from a Run.
func PrintRunTable(w io.Writer, run *v1alpha1.Run) error {
	if len(run.Status.Evals) == 0 && run.Status.Discovery != nil {
		if _, err := fmt.Fprintf(w, "Discovery: %d evals (%d eligible)\n", run.Status.Discovery.EvalCount, run.Status.Discovery.EligibleEvalCount); err != nil {
			return err
		}
		if run.Status.Discovery.ManifestPath != "" {
			if _, err := fmt.Fprintf(w, "Manifest: %s\n", run.Status.Discovery.ManifestPath); err != nil {
				return err
			}
		}
		tw := tabwriter.NewWriter(w, 0, 0, 3, ' ', 0)
		if _, err := fmt.Fprintln(tw, "EVAL\tSTATUS"); err != nil {
			return err
		}
		for _, id := range run.Status.Discovery.EvalIDs {
			if _, err := fmt.Fprintf(tw, "%s\tdiscovered\n", id); err != nil {
				return err
			}
		}
		if run.Status.Discovery.EvalCount > len(run.Status.Discovery.EvalIDs) {
			if _, err := fmt.Fprintf(tw, "... (%d more evals in manifest)\n", run.Status.Discovery.EvalCount-len(run.Status.Discovery.EvalIDs)); err != nil {
				return err
			}
		}
		return tw.Flush()
	}

	tw := tabwriter.NewWriter(w, 0, 0, 3, ' ', 0)
	if _, err := fmt.Fprintln(tw, "EVAL\tRATE (95% CI)\tN\tMETHOD"); err != nil {
		return err
	}

	for _, t := range run.Status.Evals {
		var rateCI string
		method := "-"

		if t.SuccessRate != nil {
			if t.SuccessRateCI != nil {
				rateCI = fmt.Sprintf("%.2f [%.2f, %.2f]", *t.SuccessRate, t.SuccessRateCI.Lower, t.SuccessRateCI.Upper)
				method = t.SuccessRateCI.Method
			} else {
				rateCI = fmt.Sprintf("%.2f", *t.SuccessRate)
			}
		} else if t.Phase == v1alpha1.EvalPhaseCompleted && t.Samples > 0 {
			est := stats.Proportion(t.Successes, t.Samples, 0.95)
			rateCI = fmt.Sprintf("%.2f [%.2f, %.2f]", est.Point, est.CI.Lower, est.CI.Upper)
			method = "wilson"
		} else if t.Phase == v1alpha1.EvalPhaseFailed {
			rateCI = "failed"
		} else if t.Phase != "" {
			rateCI = strings.ToLower(string(t.Phase))
		} else {
			rateCI = "-"
		}

		if _, err := fmt.Fprintf(tw, "%s\t%s\t%d\t%s\n",
			t.ID,
			rateCI,
			t.Samples,
			method,
		); err != nil {
			return err
		}
	}

	if err := tw.Flush(); err != nil {
		return err
	}

	if run.Status.Summary != nil {
		if _, err := fmt.Fprintln(w); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "Evals: %d completed, %d failed (%d total) · Total samples: %d\n",
			run.Status.Summary.EvalsCompleted,
			run.Status.Summary.EvalsFailed,
			run.Status.Summary.EvalsTotal,
			run.Status.Summary.TotalSamples,
		); err != nil {
			return err
		}
		if run.Status.Summary.MeanSuccessRate != nil && run.Status.Summary.SuccessRateRange != nil {
			if _, err := fmt.Fprintf(w, "Mean success rate: %.2f (range %.2f-%.2f)\n",
				*run.Status.Summary.MeanSuccessRate,
				run.Status.Summary.SuccessRateRange.Min,
				run.Status.Summary.SuccessRateRange.Max,
			); err != nil {
				return err
			}
		}
		if estimate := run.Status.Summary.SuiteEstimate; estimate != nil && estimate.IsSubset {
			if err := printSuiteEstimateLine(w, estimate); err != nil {
				return err
			}
		}
	}

	return nil
}

func printSuiteEstimateLine(writer io.Writer, estimate *v1alpha1.SuiteEstimateStatus) error {
	if estimate == nil || !estimate.IsSubset || estimate.TotalEvals <= 0 {
		return nil
	}
	line := fmt.Sprintf("Estimated full-suite score: %.1f%% [%.1f%%, %.1f%%]",
		estimate.Score*100.0, estimate.ScoreCI.Lower*100.0, estimate.ScoreCI.Upper*100.0)
	if estimate.Delta != nil {
		line += fmt.Sprintf(" · Δ %+.1f pp", *estimate.Delta*100.0)
		if estimate.DeltaCI != nil {
			line += fmt.Sprintf(" [%+.1f pp, %+.1f pp]", estimate.DeltaCI.Lower*100.0, estimate.DeltaCI.Upper*100.0)
		}
	}
	line += fmt.Sprintf(" (%d / %d evals evaluated · modeled from subset)", estimate.EvaluatedEvals, estimate.TotalEvals)
	_, err := fmt.Fprintln(writer, line)
	return err
}

// PrintRunJSON writes JSON output for a Run.
func PrintRunJSON(w io.Writer, run *v1alpha1.Run) error {
	var evalSummaries []SingleRunEvalSummary
	for _, t := range run.Status.Evals {
		evalSummaries = append(evalSummaries, SingleRunEvalSummary{
			Eval:        t.ID,
			Phase:       string(t.Phase),
			Samples:     t.Samples,
			Successes:   t.Successes,
			SuccessRate: t.SuccessRate,
			CI:          t.SuccessRateCI,
		})
	}
	out := SingleRunOutput{
		Run:       run.Name,
		Phase:     string(run.Status.Phase),
		Evals:     evalSummaries,
		Summary:   run.Status.Summary,
		Discovery: run.Status.Discovery,
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}

// ComparisonOutput encapsulates the Comparison output in JSON mode.
type ComparisonOutput struct {
	Comparison    string                          `json:"comparison"`
	Phase         string                          `json:"phase,omitempty"`
	Verdict       string                          `json:"verdict,omitempty"`
	PImprovement  *float64                        `json:"pImprovement,omitempty"`
	Baseline      string                          `json:"baseline"`
	Candidate     string                          `json:"candidate"`
	Evals         []v1alpha1.ComparisonEvalStatus `json:"evals"`
	SuiteEstimate *v1alpha1.SuiteEstimateStatus   `json:"suiteEstimate,omitempty"`
	SummaryPath   string                          `json:"summaryPath,omitempty"`
	Message       string                          `json:"message,omitempty"`
}

// PrintComparisonTable writes a formatted table of comparison results matching the PR comment mockup.
func PrintComparisonTable(w io.Writer, comp *v1alpha1.Comparison) error {
	tw := tabwriter.NewWriter(w, 0, 0, 3, ' ', 0)
	if _, err := fmt.Fprintln(tw, "eval\tbase\tthis PR\tΔ (95% CI)\tlabel\truns\twins/losses/ties"); err != nil {
		return err
	}

	for _, t := range comp.Status.Evals {
		baseStr := "-"
		if t.BaseRate != nil {
			baseStr = fmt.Sprintf("%.2f", *t.BaseRate)
		}
		prStr := "-"
		if t.CandidateRate != nil {
			prStr = fmt.Sprintf("%.2f", *t.CandidateRate)
		}
		deltaStr := "-"
		if t.Delta != nil && t.DeltaCI != nil {
			deltaStr = fmt.Sprintf("%+.2f [%+.2f, %+.2f]", *t.Delta, t.DeltaCI.Lower, t.DeltaCI.Upper)
		} else if t.Delta != nil {
			deltaStr = fmt.Sprintf("%+.2f", *t.Delta)
		}
		labelStr := string(t.Label)
		runsStr := fmt.Sprintf("%d", t.Pairs)
		wltStr := fmt.Sprintf("%d/%d/%d", t.Wins, t.Losses, t.Ties)

		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			t.ID,
			baseStr,
			prStr,
			deltaStr,
			labelStr,
			runsStr,
			wltStr,
		); err != nil {
			return err
		}
	}

	if err := tw.Flush(); err != nil {
		return err
	}

	if comp.Status.Verdict != "" {
		if _, err := fmt.Fprintln(w); err != nil {
			return err
		}
		verdictLine := fmt.Sprintf("Verdict: %s", comp.Status.Verdict)
		if comp.Status.PImprovement != nil {
			verdictLine += fmt.Sprintf(" · P(improvement) = %.2f", *comp.Status.PImprovement)
		}
		if _, err := fmt.Fprintln(w, verdictLine); err != nil {
			return err
		}
	}
	if comp.Status.Message != "" {
		if _, err := fmt.Fprintf(w, "Summary: %s\n", comp.Status.Message); err != nil {
			return err
		}
	}
	if estimate := comp.Status.SuiteEstimate; estimate != nil && estimate.IsSubset {
		if err := printSuiteEstimateLine(w, estimate); err != nil {
			return err
		}
	}

	return nil
}

// PrintComparisonJSON writes JSON output for a Comparison.
func PrintComparisonJSON(w io.Writer, comp *v1alpha1.Comparison) error {
	out := ComparisonOutput{
		Comparison:    comp.Name,
		Phase:         string(comp.Status.Phase),
		Verdict:       string(comp.Status.Verdict),
		PImprovement:  comp.Status.PImprovement,
		Baseline:      comp.Spec.Baseline.Run,
		Candidate:     comp.Spec.Candidate.Run,
		Evals:         comp.Status.Evals,
		SuiteEstimate: comp.Status.SuiteEstimate,
		SummaryPath:   comp.Status.SummaryPath,
		Message:       comp.Status.Message,
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}
