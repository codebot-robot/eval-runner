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

func main() {
	var upstreamRaw string
	var readWriteAddr string
	var readOnlyAddr string
	var pullRequestPrebuildAddr string

	flag.StringVar(&upstreamRaw, "upstream", fmt.Sprintf("http://127.0.0.1:%d", registryportal.UpstreamRegistryPort), "Upstream OCI registry URL.")
	flag.StringVar(&readWriteAddr, "readwrite-addr", fmt.Sprintf(":%d", registryportal.PortReadWrite), "Listen address for read-write registry endpoint.")
	flag.StringVar(&readOnlyAddr, "readonly-addr", fmt.Sprintf(":%d", registryportal.PortReadOnly), "Listen address for strict read-only registry endpoint.")
	flag.StringVar(&pullRequestPrebuildAddr, "pr-prebuild-addr", fmt.Sprintf(":%d", registryportal.PortPullRequestPrebuild), "Listen address for pull request prebuild registry endpoint.")
	flag.Parse()

	upstreamURL, err := url.Parse(upstreamRaw)
	if err != nil {
		log.Fatalf("invalid --upstream URL %q: %v", upstreamRaw, err)
	}

	listeners := []struct {
		name string
		addr string
		mode registryportal.AccessMode
	}{
		{name: "read-write", addr: readWriteAddr, mode: registryportal.AccessModeReadWrite},
		{name: "read-only", addr: readOnlyAddr, mode: registryportal.AccessModeReadOnly},
		{name: "pr-prebuild", addr: pullRequestPrebuildAddr, mode: registryportal.AccessModePullRequestPrebuild},
	}

	servers := make([]*http.Server, 0, len(listeners))
	for _, listener := range listeners {
		handler, handlerErr := registryportal.NewHandler(upstreamURL, listener.mode)
		if handlerErr != nil {
			log.Fatalf("failed to initialize %s registry proxy handler: %v", listener.name, handlerErr)
		}
		servers = append(servers, &http.Server{
			Addr:              listener.addr,
			Handler:           handler,
			ReadHeaderTimeout: 30 * time.Second,
		})
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, len(servers))
	var wg sync.WaitGroup
	for i, server := range servers {
		listenerName := listeners[i].name
		wg.Add(1)
		go func(srv *http.Server, name string) {
			defer wg.Done()
			log.Printf("starting %s registry proxy listener on %s -> %s", name, srv.Addr, upstreamURL.String())
			if serveErr := srv.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
				errCh <- fmt.Errorf("%s listener (%s) failed: %w", name, srv.Addr, serveErr)
			}
		}(server, listenerName)
	}

	var exitErr error
	select {
	case <-ctx.Done():
		log.Printf("shutting down registry proxy")
	case serveErr := <-errCh:
		exitErr = serveErr
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for i, server := range servers {
		if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil {
			log.Printf("error shutting down %s registry proxy listener: %v", listeners[i].name, shutdownErr)
		}
	}
	wg.Wait()

	if exitErr != nil {
		log.Fatalf("%v", exitErr)
	}
}
