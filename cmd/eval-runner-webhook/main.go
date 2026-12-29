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
	"strings"
	"syscall"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge"
	forgegithub "github.com/gke-labs/eval-runner/pkg/forge/github"
	"github.com/gke-labs/eval-runner/pkg/forge/gitremote"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/scoped"
	"github.com/gke-labs/eval-runner/pkg/version"
	"github.com/gke-labs/eval-runner/pkg/webhook"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
}

func newRunClient(runServerURL string, objectScheme *runtime.Scheme) (client.Client, error) {
	if runServerURL == "" {
		return nil, nil
	}
	requestConfig := &rest.Config{
		Host:    runServerURL,
		QPS:     -1,
		Timeout: 30 * time.Second,
	}
	runClient, err := client.New(requestConfig, client.Options{Scheme: objectScheme})
	if err != nil {
		return nil, fmt.Errorf("create sessionserver Run client for %q: %w", runServerURL, err)
	}
	return runClient, nil
}

func lookupWebhookEnv(key string) (string, bool) {
	if value, found := os.LookupEnv(key); found {
		return value, true
	}
	if key == options.DefaultEnvPrefix+"NAMESPACE" {
		if podNamespace, found := os.LookupEnv("POD_NAMESPACE"); found && strings.TrimSpace(podNamespace) != "" {
			return podNamespace, true
		}
	}
	return "", false
}

func main() {
	var webhookOptions webhook.Options
	var showVersion bool

	if err := webhook.BindFlags(flag.CommandLine, &webhookOptions); err != nil {
		fmt.Fprintf(os.Stderr, "unable to bind webhook flags: %v\n", err)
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
	ctrllog.SetLogger(klog.NewKlogr())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := scoped.Log(ctx)

	resolveOptions := []options.ResolveOption{
		options.WithFlagSet(flag.CommandLine),
		options.WithLookupEnv(lookupWebhookEnv),
	}

	bootstrapConfig, err := webhook.Resolve(nil, resolveOptions...)
	if err != nil {
		logger.Error(err, "configuration error")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	logger.Info("starting eval-runner-webhook", "version", version.String(), "listenAddr", bootstrapConfig.ListenAddr, "namespace", bootstrapConfig.Namespace)

	restConfig, err := config.GetConfig()
	if err != nil {
		logger.Error(err, "unable to get kubeconfig")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	k8sClient, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		logger.Error(err, "unable to create kubernetes client")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	configMap, err := webhook.LoadClusterConfig(ctx, k8sClient, bootstrapConfig.Namespace, bootstrapConfig.ConfigMapName)
	if err != nil {
		logger.Error(err, "could not load configmap", "namespace", bootstrapConfig.Namespace, "configmap", bootstrapConfig.ConfigMapName)
	}

	cfg, err := webhook.Resolve(configMap, resolveOptions...)
	if err != nil {
		logger.Error(err, "configuration error")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}
	runClient, err := newRunClient(cfg.RunServerURL, scheme)
	if err != nil {
		logger.Error(err, "unable to create sessionserver Run client")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}
	if runClient != nil {
		logger.Info("using dedicated sessionserver for Run storage", "url", cfg.RunServerURL)
	} else {
		logger.Info("using kube-apiserver for Run storage")
	}
	cfg.Client = k8sClient
	cfg.RunClient = runClient
	cfg.ForgeRegistry = forge.NewDefaultRegistry(forgegithub.New(), gitremote.New())

	if len(cfg.WebhookRepositories) == 0 {
		logger.Info("webhookRepositories allow-list is empty; all repositories will be rejected (set to '*' to allow all)")
	} else {
		logger.Info("webhookRepositories allow-list configured", "repositories", cfg.WebhookRepositories)
	}

	logger.Info("allowedCloneHosts allow-list configured", "hosts", cfg.AllowedCloneHosts)

	server := webhook.NewServer(cfg)
	server.Start()
	defer server.Stop()

	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           server,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		logger.Info("eval-runner-webhook listening", "listenAddr", cfg.ListenAddr, "namespace", cfg.Namespace, "configmap", cfg.ConfigMapName)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error(err, "HTTP server failed")
			klog.FlushAndExit(klog.ExitFlushTimeout, 1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down eval-runner-webhook gracefully")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error(err, "HTTP server shutdown error")
	}
}
