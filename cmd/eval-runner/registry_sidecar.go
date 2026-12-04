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
	"net/url"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gke-labs/eval-runner/pkg/registryportal"
)

func runRegistryServicePortalSidecar(arguments []string) {
	flagSet := flag.NewFlagSet(registryportal.SidecarSubcommand, flag.ExitOnError)

	var upstreamRaw string
	var readWriteAddress string
	var readOnlyAddress string
	var pullRequestPrebuildAddress string

	flagSet.StringVar(&upstreamRaw, "upstream", fmt.Sprintf("http://127.0.0.1:%d", registryportal.UpstreamRegistryPort), "Upstream OCI registry URL.")
	flagSet.StringVar(&readWriteAddress, "read-write-address", fmt.Sprintf(":%d", registryportal.PortReadWrite), "Listen address for read-write registry endpoint.")
	flagSet.StringVar(&readOnlyAddress, "read-only-address", fmt.Sprintf(":%d", registryportal.PortReadOnly), "Listen address for strict read-only registry endpoint.")
	flagSet.StringVar(&pullRequestPrebuildAddress, "pull-request-prebuild-address", fmt.Sprintf(":%d", registryportal.PortPullRequestPrebuild), "Listen address for pull request prebuild registry endpoint.")
	if err := flagSet.Parse(arguments); err != nil {
		log.Fatalf("failed to parse %s flags: %v", registryportal.SidecarSubcommand, err)
	}

	upstreamURL, err := url.Parse(upstreamRaw)
	if err != nil {
		log.Fatalf("invalid --upstream URL %q: %v", upstreamRaw, err)
	}

	listeners := []struct {
		name    string
		address string
		mode    registryportal.AccessMode
	}{
		{name: "read-write", address: readWriteAddress, mode: registryportal.AccessModeReadWrite},
		{name: "read-only", address: readOnlyAddress, mode: registryportal.AccessModeReadOnly},
		{name: "pull-request-prebuild", address: pullRequestPrebuildAddress, mode: registryportal.AccessModePullRequestPrebuild},
	}

	servers := make([]*http.Server, 0, len(listeners))
	for _, listener := range listeners {
		handler, handlerErr := registryportal.NewHandler(upstreamURL, listener.mode)
		if handlerErr != nil {
			log.Fatalf("failed to initialize %s registry sidecar handler: %v", listener.name, handlerErr)
		}
		servers = append(servers, &http.Server{
			Addr:              listener.address,
			Handler:           handler,
			ReadHeaderTimeout: 30 * time.Second,
		})
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errorChannel := make(chan error, len(servers))
	var waitGroup sync.WaitGroup
	for i, server := range servers {
		listenerName := listeners[i].name
		waitGroup.Add(1)
		go func(httpServer *http.Server, name string) {
			defer waitGroup.Done()
			log.Printf("starting %s registry service portal listener on %s -> %s", name, httpServer.Addr, upstreamURL.String())
			if serveErr := httpServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
				errorChannel <- fmt.Errorf("%s listener (%s) failed: %w", name, httpServer.Addr, serveErr)
			}
		}(server, listenerName)
	}

	var exitErr error
	select {
	case <-ctx.Done():
		log.Printf("shutting down registry service portal sidecar")
	case serveErr := <-errorChannel:
		exitErr = serveErr
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for i, httpServer := range servers {
		if shutdownErr := httpServer.Shutdown(shutdownCtx); shutdownErr != nil {
			log.Printf("error shutting down %s registry service portal listener: %v", listeners[i].name, shutdownErr)
		}
	}
	waitGroup.Wait()

	if exitErr != nil {
		log.Fatalf("%v", exitErr)
	}
}
