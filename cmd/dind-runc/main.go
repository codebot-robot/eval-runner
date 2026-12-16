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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

const (
	servicePortalCAPath    = "/etc/service-portal/ca/tls.crt"
	systemCABundlePath     = "/etc/ssl/certs/ca-certificates.crt"
	runtimeDirectory       = "/run/service-portal"
	containerCABundlePath  = "/dev/shm/service-portal-ca-certificates.crt"
	containerAptConfigPath = "/dev/shm/service-portal-apt.conf"
)

var injectedEnvironment = [][2]string{
	{"SSL_CERT_FILE", containerCABundlePath},
	{"REQUESTS_CA_BUNDLE", containerCABundlePath},
	{"NODE_EXTRA_CA_CERTS", containerCABundlePath},
	{"CURL_CA_BUNDLE", containerCABundlePath},
	{"GIT_SSL_CAINFO", containerCABundlePath},
	{"APT_CONFIG", containerAptConfigPath},
}

func main() {
	if destination, isInstall := parseInstallDestination(os.Args[1:]); isInstall {
		if destination == "" {
			fatalf("usage: dind-runc --install <destination>")
		}
		if err := installSelf(destination); err != nil {
			fatalf("%v", err)
		}
		return
	}
	selfExecutable, err := os.Executable()
	if err != nil {
		fatalf("resolving executable: %v", err)
	}
	realRunc, err := findRealRunc(os.Getenv("DIND_REAL_RUNC"), os.Getenv("PATH"), selfExecutable)
	if err != nil {
		fatalf("%v", err)
	}
	if subcommand, bundleDirectory := parseCommandAndBundle(os.Args[1:]); subcommand == "create" || subcommand == "run" {
		if _, err := os.Stat(servicePortalCAPath); err == nil {
			if caPath, aptPath, err := ensureRuntimeFiles(runtimeDirectory, systemCABundlePath, servicePortalCAPath); err != nil {
				fmt.Fprintf(os.Stderr, "dind-runc: warning: %v\n", err)
			} else if err := mutateBundleConfig(bundleDirectory, caPath, aptPath); err != nil {
				fmt.Fprintf(os.Stderr, "dind-runc: warning: %v\n", err)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			fmt.Fprintf(os.Stderr, "dind-runc: warning: %v\n", err)
		}
	}
	if err := syscall.Exec(realRunc, os.Args, os.Environ()); err != nil {
		fatalf("exec %q: %v", realRunc, err)
	}
}

func fatalf(format string, arguments ...any) {
	fmt.Fprintf(os.Stderr, "dind-runc: "+format+"\n", arguments...)
	os.Exit(1)
}

func parseInstallDestination(arguments []string) (string, bool) {
	if len(arguments) == 0 || (arguments[0] != "--install" && !strings.HasPrefix(arguments[0], "--install=")) {
		return "", false
	}
	if arguments[0] == "--install" && len(arguments) == 2 {
		return arguments[1], true
	}
	if destination, ok := strings.CutPrefix(arguments[0], "--install="); ok && len(arguments) == 1 {
		return destination, true
	}
	return "", true
}

func installSelf(destination string) error {
	executablePath, err := os.Executable()
	if err != nil {
		return err
	}
	content, err := os.ReadFile(executablePath)
	if err != nil {
		return err
	}
	return writeFileAtomic(destination, content, 0o755)
}

func writeFileAtomic(path string, content []byte, mode os.FileMode) (returnErr error) {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return err
	}
	file, err := os.CreateTemp(directory, ".dind-runc-*")
	if err != nil {
		return err
	}
	temporaryPath := file.Name()
	defer func() {
		if returnErr != nil {
			if removeErr := os.Remove(temporaryPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				returnErr = errors.Join(returnErr, removeErr)
			}
		}
	}()
	_, writeErr := file.Write(content)
	if err := errors.Join(writeErr, file.Chmod(mode), file.Close()); err != nil {
		return err
	}
	return os.Rename(temporaryPath, path)
}

func findRealRunc(overridePath, pathEnvironment, selfExecutable string) (string, error) {
	if overridePath != "" {
		return overridePath, nil
	}
	selfInfo, err := os.Stat(selfExecutable)
	if err != nil {
		return "", err
	}
	for _, directory := range filepath.SplitList(pathEnvironment) {
		candidate := filepath.Join(directory, "runc")
		info, err := os.Stat(candidate)
		if err != nil || info.IsDir() || info.Mode()&0o111 == 0 || os.SameFile(selfInfo, info) {
			continue
		}
		return candidate, nil
	}
	return "", errors.New("real runc binary not found in PATH")
}

func parseCommandAndBundle(arguments []string) (string, string) {
	subcommand, start := "", len(arguments)
	for i := 0; i < len(arguments) && arguments[i] != "--"; i++ {
		if !strings.HasPrefix(arguments[i], "-") {
			subcommand, start = arguments[i], i+1
			break
		}
		switch arguments[i] {
		case "--root", "--log", "--log-format", "--criu", "--rootless":
			i++
		}
	}
	if subcommand != "create" && subcommand != "run" {
		return subcommand, ""
	}
	bundleDirectory := "."
	for i := start; i < len(arguments) && arguments[i] != "--"; i++ {
		if (arguments[i] == "--bundle" || arguments[i] == "-b") && i+1 < len(arguments) {
			bundleDirectory, i = arguments[i+1], i+1
		} else if value, ok := strings.CutPrefix(arguments[i], "--bundle="); ok {
			bundleDirectory = value
		} else if value, ok := strings.CutPrefix(arguments[i], "-b="); ok {
			bundleDirectory = value
		}
	}
	return subcommand, bundleDirectory
}

func ensureFile(path string, generate func() ([]byte, error)) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	content, err := generate()
	if err != nil {
		return err
	}
	return writeFileAtomic(path, content, 0o644)
}

func ensureRuntimeFiles(targetDirectory, systemBundlePath, servicePortalCA string) (string, string, error) {
	caPath := filepath.Join(targetDirectory, "ca-certificates.crt")
	aptPath := filepath.Join(targetDirectory, "apt.conf")
	err := ensureFile(caPath, func() ([]byte, error) {
		systemBundle, err := os.ReadFile(systemBundlePath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		portalCA, err := os.ReadFile(servicePortalCA)
		if err != nil {
			return nil, err
		}
		if len(systemBundle) > 0 && systemBundle[len(systemBundle)-1] != '\n' {
			systemBundle = append(systemBundle, '\n')
		}
		return append(systemBundle, portalCA...), nil
	})
	if err == nil {
		err = ensureFile(aptPath, func() ([]byte, error) {
			return fmt.Appendf(nil, "Acquire::https::CaInfo %q;\n", containerCABundlePath), nil
		})
	}
	return caPath, aptPath, err
}

func mutateBundleConfig(bundleDirectory, hostCA, hostApt string) error {
	configPath := filepath.Join(bundleDirectory, "config.json")
	info, err := os.Stat(configPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	raw, err := os.ReadFile(configPath)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var spec map[string]any
	if err := decoder.Decode(&spec); err != nil {
		return fmt.Errorf("decoding %q: %w", configPath, err)
	}
	if !mutateSpec(spec, hostCA, hostApt) {
		return nil
	}
	updated, err := json.Marshal(spec)
	if err != nil {
		return fmt.Errorf("encoding %q: %w", configPath, err)
	}
	return writeFileAtomic(configPath, updated, info.Mode().Perm())
}

func eligibleMounts(spec map[string]any) (map[string]any, []any, map[string]bool, bool) {
	process, _ := spec["process"].(map[string]any)
	mounts, _ := spec["mounts"].([]any)
	if process == nil || mounts == nil {
		return nil, nil, nil, false
	}
	if arguments, _ := process["args"].([]any); len(arguments) > 0 {
		if first, _ := arguments[0].(string); first == "/sbin/init" || first == "/lib/systemd/systemd" || first == "/usr/local/bin/entrypoint" {
			return nil, nil, nil, false
		}
	}
	hasDevShm, destinations := false, make(map[string]bool, len(mounts))
	for _, entry := range mounts {
		mount, _ := entry.(map[string]any)
		if destination, _ := mount["destination"].(string); destination != "" {
			cleaned := filepath.Clean(destination)
			if cleaned == "/lib/modules" {
				return nil, nil, nil, false
			}
			hasDevShm = hasDevShm || cleaned == "/dev/shm"
			destinations[cleaned] = true
		}
	}
	return process, mounts, destinations, hasDevShm
}

func mutateSpec(spec map[string]any, hostCA, hostApt string) bool {
	process, mounts, destinations, ok := eligibleMounts(spec)
	if !ok {
		return false
	}
	changed := false
	for _, desired := range [][2]string{{hostCA, containerCABundlePath}, {hostApt, containerAptConfigPath}} {
		if !destinations[desired[1]] {
			mounts = append(mounts, map[string]any{
				"destination": desired[1], "type": "bind", "source": desired[0], "options": []string{"rbind", "ro"},
			})
			changed = true
		}
	}
	spec["mounts"] = mounts

	environment, _ := process["env"].([]any)
	existingKeys := make(map[string]bool, len(environment))
	for _, entry := range environment {
		if value, ok := entry.(string); ok {
			key, _, _ := strings.Cut(value, "=")
			existingKeys[key] = true
		}
	}
	for _, item := range injectedEnvironment {
		if !existingKeys[item[0]] {
			environment = append(environment, item[0]+"="+item[1])
			changed = true
		}
	}
	process["env"] = environment
	return changed
}
