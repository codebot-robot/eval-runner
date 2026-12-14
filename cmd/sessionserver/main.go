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
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	"github.com/gke-labs/eval-runner/pkg/version"
)

func importRunsFromKube(ctx context.Context, store *sessionserver.Store, namespace string) (sessionserver.ImportRunsResult, error) {
	restConfig, err := config.GetConfig()
	if err != nil {
		return sessionserver.ImportRunsResult{}, fmt.Errorf("loading kubeconfig: %w", err)
	}
	objectScheme := runtime.NewScheme()
	if err := apiv1alpha1.AddToScheme(objectScheme); err != nil {
		return sessionserver.ImportRunsResult{}, fmt.Errorf("registering Run scheme: %w", err)
	}
	kubeClient, err := client.New(restConfig, client.Options{Scheme: objectScheme})
	if err != nil {
		return sessionserver.ImportRunsResult{}, fmt.Errorf("creating kube-apiserver client: %w", err)
	}
	return sessionserver.ImportRuns(ctx, kubeClient, store, namespace)
}

func main() {
	var listenAddress string
	var databasePath string
	var maxWatchEvents int64
	var importRunsNamespace string
	var importRunsOnly bool
	var showVersion bool

	config.RegisterFlags(flag.CommandLine)
	flag.StringVar(&listenAddress, "listen-addr", ":8080", "TCP address for the HTTP server to listen on")
	flag.StringVar(&databasePath, "db-path", "/data/sessions.db", "Path to the SQLite database file")
	flag.Int64Var(&maxWatchEvents, "max-watch-events", sessionserver.DefaultMaxWatchEvents, "Maximum number of historical watch events retained in SQLite (negative disables compaction)")
	flag.StringVar(&importRunsNamespace, "import-runs-namespace", "", "Optional Kubernetes namespace to import existing Run objects from kube-apiserver into SQLite before serving (empty disables import)")
	flag.BoolVar(&importRunsOnly, "import-runs-only", false, "Exit after completing --import-runs-namespace import without starting the HTTP server")
	flag.BoolVar(&showVersion, "version", false, "Print version information and exit")
	flag.Parse()

	if showVersion {
		fmt.Println(version.String())
		os.Exit(0)
	}

	importRunsNamespace = strings.TrimSpace(importRunsNamespace)
	if importRunsOnly && importRunsNamespace == "" {
		log.Fatalf("--import-runs-only requires --import-runs-namespace")
	}

	store, err := sessionserver.OpenStore(sessionserver.StoreOptions{
		Path:           databasePath,
		MaxWatchEvents: maxWatchEvents,
	})
	if err != nil {
		log.Fatalf("unable to open session store at %q: %v", databasePath, err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			log.Printf("error closing session store: %v", closeErr)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if importRunsNamespace != "" {
		result, importErr := importRunsFromKube(ctx, store, importRunsNamespace)
		if importErr != nil {
			if closeErr := store.Close(); closeErr != nil {
				log.Printf("error closing session store: %v", closeErr)
			}
			log.Fatalf("unable to import Runs from kube-apiserver namespace %q: %v", importRunsNamespace, importErr)
		}
		log.Printf("sessionserver: imported %d Runs and skipped %d existing Runs from kube-apiserver namespace %q",
			result.Imported, result.Skipped, importRunsNamespace)
		if importRunsOnly {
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
		log.Printf("sessionserver %s listening on %s (db=%s)", version.String(), listenAddress, databasePath)
		if serveErr := httpServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			log.Fatalf("HTTP server failed: %v", serveErr)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down sessionserver gracefully...")

	// Unblock active WATCH streams first while keeping SQLite open so in-flight CRUD/status
	// requests finish cleanly during HTTP server drain, then close the database via defer.
	store.CloseWatches()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if shutdownErr := httpServer.Shutdown(shutdownCtx); shutdownErr != nil {
		log.Printf("HTTP server shutdown error: %v", shutdownErr)
	}
}
