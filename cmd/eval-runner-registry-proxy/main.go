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
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gke-labs/eval-runner/pkg/registryportal"
	"github.com/gke-labs/eval-runner/pkg/scoped"
	"github.com/gke-labs/eval-runner/pkg/version"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
)

func main() {
	var listenAddress string
	var registryNamespace string
	var showVersion bool

	flag.StringVar(&listenAddress, "listen-addr", registryportal.DefaultPullProxyListenAddress, "Loopback TCP address for the read-only OCI pull proxy (must be a loopback IP such as 127.0.0.1:25000)")
	flag.StringVar(&registryNamespace, "registry-namespace", registryportal.DefaultNamespace, "Kubernetes namespace containing controller-managed per-repository OCI registry Services")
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

	listenAddress = strings.TrimSpace(listenAddress)
	if err := registryportal.ValidateLoopbackListenAddress(listenAddress); err != nil {
		logger.Error(err, "invalid --listen-addr", "listenAddr", listenAddress)
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	effectiveNamespace := registryportal.EffectiveNamespace(registryNamespace)
	if errs := validation.IsDNS1123Label(effectiveNamespace); len(errs) > 0 {
		logger.Error(errors.New(strings.Join(errs, "; ")), "invalid --registry-namespace", "registryNamespace", registryNamespace)
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	restConfig, err := config.GetConfig()
	if err != nil {
		logger.Error(err, "unable to load kubernetes config")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		logger.Error(err, "unable to create kubernetes clientset")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	resolver := registryportal.NewKubernetesServiceResolver(clientset, effectiveNamespace)
	go func() {
		if syncErr := resolver.Start(ctx); syncErr != nil && !errors.Is(syncErr, context.Canceled) {
			logger.Error(syncErr, "registry service informer failed to sync")
			klog.FlushAndExit(klog.ExitFlushTimeout, 1)
		}
	}()

	listener, err := net.Listen("tcp", listenAddress)
	if err != nil {
		logger.Error(err, "unable to listen", "listenAddr", listenAddress)
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	handler := registryportal.NewPullProxyHandler(registryportal.PullProxyOptions{
		Resolver:       resolver,
		ReadinessCheck: resolver.HasSynced,
		Logger:         logger.WithName("registry-pull-proxy"),
	})

	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	logger.Info("starting eval-runner-registry-proxy", "version", version.String(), "listenAddr", listener.Addr().String(), "registryNamespace", effectiveNamespace)

	serverErrorChannel := make(chan error, 1)
	go func() {
		if serveErr := server.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			serverErrorChannel <- serveErr
		}
		close(serverErrorChannel)
	}()

	select {
	case serveErr := <-serverErrorChannel:
		if serveErr != nil {
			logger.Error(serveErr, "registry pull proxy server failed")
			klog.FlushAndExit(klog.ExitFlushTimeout, 1)
		}
	case <-ctx.Done():
		logger.Info("shutting down eval-runner-registry-proxy")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Error(shutdownErr, "graceful shutdown error")
		}
	}
}
