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
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestMutateBundleConfig(t *testing.T) {
	bundleDirectory := t.TempDir()
	configPath := filepath.Join(bundleDirectory, "config.json")
	initial := `{"ociVersion":"1.0.2","unknown":{"keep":true,"big":18446744073709551615},"process":{"args":["/bin/sh"],"env":["PATH=/usr/bin","SSL_CERT_FILE=/custom/ca.pem"]},"mounts":[{"destination":"/proc"},{"destination":"/dev/shm"}]}`
	if err := os.WriteFile(configPath, []byte(initial), 0o600); err != nil {
		t.Fatalf("write config.json: %v", err)
	}

	hostCA, hostApt := "/run/service-portal/ca-certificates.crt", "/run/service-portal/apt.conf"
	if err := mutateBundleConfig(bundleDirectory, hostCA, hostApt); err != nil {
		t.Fatalf("mutateBundleConfig: %v", err)
	}
	if info, err := os.Stat(configPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("config.json mode = %v (err=%v), want 0600", info, err)
	}
	firstBytes, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatalf("read config.json: %v", err)
	}
	var spec map[string]any
	decoder := json.NewDecoder(bytes.NewReader(firstBytes))
	decoder.UseNumber()
	if err := decoder.Decode(&spec); err != nil {
		t.Fatalf("decode config.json: %v", err)
	}

	unknown := spec["unknown"].(map[string]any)
	if unknown["keep"] != true || unknown["big"] != json.Number("18446744073709551615") {
		t.Fatalf("unknown fields not preserved: %#v", unknown)
	}
	mounts := spec["mounts"].([]any)
	if len(mounts) != 4 {
		t.Fatalf("mounts count = %d, want 4", len(mounts))
	}
	for i, want := range [][2]string{{hostCA, containerCABundlePath}, {hostApt, containerAptConfigPath}} {
		mount := mounts[2+i].(map[string]any)
		if mount["type"] != "bind" || mount["source"] != want[0] || mount["destination"] != want[1] || !slices.Equal(toStrings(mount["options"]), []string{"rbind", "ro"}) {
			t.Errorf("unexpected bind mount[%d]: %#v", 2+i, mount)
		}
	}
	wantEnvironment := []string{
		"PATH=/usr/bin", "SSL_CERT_FILE=/custom/ca.pem",
		"REQUESTS_CA_BUNDLE=" + containerCABundlePath, "NODE_EXTRA_CA_CERTS=" + containerCABundlePath,
		"CURL_CA_BUNDLE=" + containerCABundlePath, "GIT_SSL_CAINFO=" + containerCABundlePath,
		"APT_CONFIG=" + containerAptConfigPath,
	}
	if got := toStrings(spec["process"].(map[string]any)["env"]); !slices.Equal(got, wantEnvironment) {
		t.Errorf("process.env = %v, want %v", got, wantEnvironment)
	}
	if err := mutateBundleConfig(bundleDirectory, hostCA, hostApt); err != nil {
		t.Fatalf("second mutateBundleConfig: %v", err)
	}
	if secondBytes, err := os.ReadFile(configPath); err != nil || !bytes.Equal(firstBytes, secondBytes) {
		t.Errorf("mutateBundleConfig not idempotent (err=%v)", err)
	}
}

func TestMutateSpecSkipsContainers(t *testing.T) {
	specs := []string{
		`{"process":{"args":["/app"]},"mounts":[{"destination":"/proc"}]}`,
		`{"process":{"args":["/sbin/init"]},"mounts":[{"destination":"/dev/shm"}]}`,
		`{"process":{"args":["/usr/local/bin/entrypoint","/sbin/init"]},"mounts":[{"destination":"/dev/shm"}]}`,
		`{"process":{"args":["/bin/sh"]},"mounts":[{"destination":"/dev/shm"},{"destination":"/lib/modules"}]}`,
	}
	for _, rawSpec := range specs {
		var spec map[string]any
		if err := json.Unmarshal([]byte(rawSpec), &spec); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if mutateSpec(spec, "/run/service-portal/ca-certificates.crt", "/run/service-portal/apt.conf") {
			t.Errorf("expected container to be skipped: %s", rawSpec)
		}
	}
}

func TestParseCommandAndBundle(t *testing.T) {
	tests := []struct {
		arguments      []string
		wantSubcommand string
		wantBundle     string
	}{
		{[]string{"--root", "/run/runc", "--log", "/tmp/runc.log", "--log-format", "json", "create", "--bundle", "/tmp/b1", "id"}, "create", "/tmp/b1"},
		{[]string{"--root=/run/runc", "--systemd-cgroup", "run", "-b", "/tmp/b2", "id"}, "run", "/tmp/b2"},
		{[]string{"create", "id"}, "create", "."},
		{[]string{"--debug", "create", "--bundle=/tmp/b3", "id"}, "create", "/tmp/b3"},
		{[]string{"--root", "/run/runc", "start", "id"}, "start", ""},
		{[]string{"exec", "id", "sh"}, "exec", ""},
		{[]string{"--version"}, "", ""},
	}
	for _, testCase := range tests {
		subcommand, bundle := parseCommandAndBundle(testCase.arguments)
		if subcommand != testCase.wantSubcommand || bundle != testCase.wantBundle {
			t.Errorf("parseCommandAndBundle(%v) = (%q, %q), want (%q, %q)", testCase.arguments, subcommand, bundle, testCase.wantSubcommand, testCase.wantBundle)
		}
	}
}

func TestInstallSelf(t *testing.T) {
	parseCases := []struct {
		arguments       []string
		wantDestination string
		wantInstall     bool
	}{
		{[]string{"--install", "/bin/dind-runc"}, "/bin/dind-runc", true},
		{[]string{"--install=/bin/dind-runc"}, "/bin/dind-runc", true},
		{[]string{"--install"}, "", true},
		{[]string{"--install="}, "", true},
		{[]string{"create", "id"}, "", false},
	}
	for _, testCase := range parseCases {
		destination, isInstall := parseInstallDestination(testCase.arguments)
		if destination != testCase.wantDestination || isInstall != testCase.wantInstall {
			t.Errorf("parseInstallDestination(%v) = (%q, %v), want (%q, %v)", testCase.arguments, destination, isInstall, testCase.wantDestination, testCase.wantInstall)
		}
	}

	installedPath := filepath.Join(t.TempDir(), "nested", "dind-runc")
	if err := installSelf(installedPath); err != nil {
		t.Fatalf("installSelf: %v", err)
	}
	info, err := os.Stat(installedPath)
	if err != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("stat installed binary: info=%v err=%v, want mode 0755", info, err)
	}
	executablePath, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	wantBytes, err := os.ReadFile(executablePath)
	if err != nil {
		t.Fatalf("read executable: %v", err)
	}
	if gotBytes, err := os.ReadFile(installedPath); err != nil || !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("installed binary mismatch (err=%v)", err)
	}
}

func toStrings(raw any) []string {
	items := raw.([]any)
	result := make([]string, len(items))
	for i, item := range items {
		result[i] = item.(string)
	}
	return result
}
