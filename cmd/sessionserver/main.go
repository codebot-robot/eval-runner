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
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gke-labs/eval-runner/pkg/artifacts/sinkconfig"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/scoped"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	"github.com/gke-labs/eval-runner/pkg/version"
	"k8s.io/klog/v2"
)

const startupBackfillTimeout = 30 * time.Second

func main() {
	var listenAddress string
	var databasePath string
	var maxWatchEvents int64
	var artifactConfig sinkconfig.Config
	var showVersion bool

	flag.StringVar(&listenAddress, "listen-addr", ":8080", "TCP address for the HTTP server to listen on")
	flag.StringVar(&databasePath, "db-path", "/data/sessions.db", "Path to the SQLite database file")
	flag.Int64Var(&maxWatchEvents, "max-watch-events", sessionserver.DefaultMaxWatchEvents, "Maximum number of historical watch events retained in SQLite (negative disables compaction)")
	if err := sinkconfig.BindFlags(flag.CommandLine, &artifactConfig); err != nil {
		fmt.Fprintf(os.Stderr, "unable to bind artifact storage flags: %v\n", err)
		os.Exit(1)
	}
	flag.BoolVar(&showVersion, "version", false, "Print version information and exit")
	klog.InitFlags(flag.CommandLine)
	flag.Parse()

	if showVersion {
		fmt.Println(version.String())
		os.Exit(0)
	}

	defer klog.Flush()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := scoped.Log(ctx)

	resolvedArtifactConfig, err := sinkconfig.Resolve(nil, options.WithFlagSet(flag.CommandLine))
	if err != nil {
		logger.Error(err, "unable to resolve artifact storage configuration")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	store, err := sessionserver.OpenStore(sessionserver.StoreOptions{
		Path:           databasePath,
		MaxWatchEvents: maxWatchEvents,
	})
	if err != nil {
		logger.Error(err, "unable to open session store", "path", databasePath)
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			logger.Error(closeErr, "error closing session store")
		}
	}()

	if resolvedArtifactConfig.ArtifactBucket != "" || resolvedArtifactConfig.ArtifactDir != "" {
		backfillRunSummariesOnStartup(ctx, store, resolvedArtifactConfig)
		if ctx.Err() != nil {
			return
		}
	}

	handler := sessionserver.NewServer(store)

	// WriteTimeout is intentionally left unset (0) so long-lived Kubernetes WATCH streams
	// are not terminated prematurely; per-watch timeoutSeconds controls stream lifetime.
	httpServer := &http.Server{
		Addr:              listenAddress,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		logger.Info("sessionserver listening", "version", version.String(), "listenAddr", listenAddress, "db", databasePath)
		if serveErr := httpServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error(serveErr, "HTTP server failed")
			klog.FlushAndExit(klog.ExitFlushTimeout, 1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down sessionserver gracefully")

	// Unblock active WATCH streams first while keeping SQLite open so in-flight CRUD/status
	// requests finish cleanly during HTTP server drain, then close the database via defer.
	store.CloseWatches()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if shutdownErr := httpServer.Shutdown(shutdownCtx); shutdownErr != nil {
		logger.Error(shutdownErr, "HTTP server shutdown error")
	}
}

func backfillRunSummariesOnStartup(ctx context.Context, store *sessionserver.Store, artifactConfig sinkconfig.Config) {
	logger := scoped.Log(ctx)
	backfillCtx, cancel := context.WithTimeout(ctx, startupBackfillTimeout)
	defer cancel()

	sink, err := sinkconfig.NewStore(backfillCtx, artifactConfig)
	if err != nil {
		logger.Error(err, "unable to configure artifact sink for run summary backfill", "bucket", artifactConfig.ArtifactBucket, "dir", artifactConfig.ArtifactDir)
		return
	}
	if sink == nil {
		return
	}
	defer func() {
		if closeErr := sink.Close(); closeErr != nil {
			logger.Error(closeErr, "error closing artifact sink after run summary backfill")
		}
	}()

	count, err := store.BackfillRunSummariesFromSink(backfillCtx, sink)
	if err != nil {
		logger.Error(err, "run summary backfill from artifact sink failed", "completedRuns", count)
		return
	}
	logger.Info("backfilled run summaries from artifact sink", "count", count, "bucket", artifactConfig.ArtifactBucket, "dir", artifactConfig.ArtifactDir)
}
