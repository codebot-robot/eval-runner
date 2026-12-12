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
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gke-labs/eval-runner/pkg/registryportal"
	"github.com/gke-labs/eval-runner/pkg/version"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
)

func main() {
	var listenAddress string
	var registryNamespace string
	var showVersion bool

	flag.StringVar(&listenAddress, "listen-addr", registryportal.DefaultPullProxyListenAddress, "Loopback TCP address for the read-only OCI pull proxy (must be a loopback IP such as 127.0.0.1:25000)")
	flag.StringVar(&registryNamespace, "registry-namespace", registryportal.DefaultNamespace, "Kubernetes namespace containing controller-managed per-repository OCI registry Services")
	flag.BoolVar(&showVersion, "version", false, "Print version information and exit")
	flag.Parse()

	if showVersion {
		fmt.Println(version.String())
		os.Exit(0)
	}

	listenAddress = strings.TrimSpace(listenAddress)
	if err := registryportal.ValidateLoopbackListenAddress(listenAddress); err != nil {
		log.Fatalf("invalid --listen-addr: %v", err)
	}

	effectiveNamespace := registryportal.EffectiveNamespace(registryNamespace)
	if errs := validation.IsDNS1123Label(effectiveNamespace); len(errs) > 0 {
		log.Fatalf("invalid --registry-namespace %q: %v", registryNamespace, errs)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	restConfig, err := config.GetConfig()
	if err != nil {
		log.Fatalf("unable to load kubernetes config: %v", err)
	}

	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		log.Fatalf("unable to create kubernetes clientset: %v", err)
	}

	resolver := registryportal.NewKubernetesServiceResolver(clientset, effectiveNamespace)
	go func() {
		if syncErr := resolver.Start(ctx); syncErr != nil && !errors.Is(syncErr, context.Canceled) {
			log.Fatalf("registry service informer failed to sync: %v", syncErr)
		}
	}()

	listener, err := net.Listen("tcp", listenAddress)
	if err != nil {
		log.Fatalf("unable to listen on %s: %v", listenAddress, err)
	}

	handler := registryportal.NewPullProxyHandler(registryportal.PullProxyOptions{
		Resolver:       resolver,
		ReadinessCheck: resolver.HasSynced,
		Logger:         klog.Background().WithName("registry-pull-proxy"),
	})

	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	log.Printf("starting eval-runner-registry-proxy %s on %s (registry namespace %s)", version.String(), listener.Addr().String(), effectiveNamespace)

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
			log.Fatalf("registry pull proxy server failed: %v", serveErr)
		}
	case <-ctx.Done():
		log.Printf("shutting down eval-runner-registry-proxy")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil {
			log.Printf("graceful shutdown error: %v", shutdownErr)
		}
	}
}
