# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

FROM alpine:3.21
RUN apk add --no-cache git git-daemon lighttpd busybox-static
COPY images/git-server/lighttpd.conf /etc/lighttpd/lighttpd.conf
WORKDIR /work
COPY examples/support-agent/ ./
RUN git config --global user.email "test@example.com" && \
    git config --global user.name "Test" && \
    git init -b main && \
    git add . && \
    git commit -m "initial commit" && \
    git clone --bare /work /git/support-agent.git && \
    touch /git/support-agent.git/git-daemon-export-ok && \
    git rm -r .evals && \
    git commit -m "remove evals list" && \
    git clone --bare /work /git/no-evals.git && \
    touch /git/no-evals.git/git-daemon-export-ok && \
    rm -rf /work

WORKDIR /terminal-bench-work
COPY examples/terminal-bench/ ./
COPY examples/terminal-bench/ examples/terminal-bench/
COPY images/git-server/fixtures/terminal-bench/solve-instruction.md ./
COPY images/git-server/fixtures/terminal-bench/noop-instruction.md ./
COPY images/git-server/fixtures/terminal-bench/agent-tasks.json .evals/agent-tasks.json
COPY images/git-server/fixtures/terminal-bench/list.sh .evals/list
RUN chmod +x .evals/list && \
    git config --global user.email "test@example.com" && \
    git config --global user.name "Test" && \
    git init -b main && \
    git add . && \
    git commit -m "initial commit" && \
    git clone --bare /terminal-bench-work /git/terminal-bench.git && \
    touch /git/terminal-bench.git/git-daemon-export-ok && \
    rm -rf /terminal-bench-work

WORKDIR /prebuilt-image-work
RUN mkdir -p env .evals && \
    cp /bin/busybox.static env/busybox.static && \
    chmod 0755 env/busybox.static && \
    printf 'built-via-per-repo-registry\n' > env/marker.txt && \
    printf 'FROM scratch\nCOPY busybox.static /bin/busybox\nCOPY marker.txt /etc/prebuilt-marker\nRUN ["/bin/busybox", "--install", "-s", "/bin"]\n' > env/Dockerfile && \
    cat <<'LISTEOF' > .evals/list
#!/bin/sh
cat <<'EOF'
{
  "images": [
    {
      "name": "prebuilt-env:v1",
      "context": "env",
      "dockerfile": "env/Dockerfile"
    }
  ],
  "evals": [
    {
      "id": "registry/prebuilt_pull",
      "spec": "prebuilt.py@eval",
      "image": "prebuilt-env:v1",
      "command": [
        "/bin/sh",
        "-c",
        "read marker < /etc/prebuilt-marker && test \"$marker\" = \"built-via-per-repo-registry\" && printf '{\"schemaVersion\": 1, \"samples\": [{\"id\": \"sample-1\", \"passed\": true, \"score\": 1.0, \"message\": \"%s\"}]}\n' \"$marker\" > /out/results.json"
      ],
      "resources": [
        { "type": "sandbox" }
      ]
    }
  ]
}
EOF
LISTEOF
RUN chmod +x .evals/list && \
    git config --global user.email "test@example.com" && \
    git config --global user.name "Test" && \
    git init -b main && \
    git add . && \
    git commit -m "initial prebuilt-image fixture" && \
    git clone --bare /prebuilt-image-work /git/prebuilt-image.git && \
    touch /git/prebuilt-image.git/git-daemon-export-ok && \
    rm -rf /prebuilt-image-work

WORKDIR /docs-work
COPY evals/ evals/
COPY .evals/ .evals/
COPY README.md README.md
COPY docs/ docs/
RUN sed -i '/readme_comprehension_blind/s/},/}/; /terminal-bench/d' .evals/list && \
    git config --global user.email "test@example.com" && \
    git config --global user.name "Test" && \
    git init -b main && \
    git add . && \
    git commit -m "initial commit" && \
    git clone --bare /docs-work /git/docs-eval.git && \
    touch /git/docs-eval.git/git-daemon-export-ok && \
    sed -i '2i sleep 60' .evals/list && \
    git commit -am "slow evals list" && \
    git clone --bare /docs-work /git/docs-eval-slow.git && \
    touch /git/docs-eval-slow.git/git-daemon-export-ok && \
    git rm -r .evals && \
    git commit -m "remove evals list" && \
    git clone --bare /docs-work /git/docs-no-manifest.git && \
    touch /git/docs-no-manifest.git/git-daemon-export-ok && \
    git clone /git/docs-eval.git /docs-fork-work && \
    cd /docs-fork-work && \
    git checkout -b feature && \
    echo "fork candidate change" >> README.md && \
    git commit -am "candidate commit in fork" && \
    git clone --bare /docs-fork-work /git/docs-eval-fork.git && \
    touch /git/docs-eval-fork.git/git-daemon-export-ok && \
    mkdir -p /git/gke-labs /git/codebot-robot && \
    cp -a /git/docs-eval.git /git/gke-labs/eval-runner.git && \
    touch /git/gke-labs/eval-runner.git/git-daemon-export-ok && \
    cp -a /git/docs-eval-fork.git /git/codebot-robot/eval-runner.git && \
    touch /git/codebot-robot/eval-runner.git/git-daemon-export-ok && \
    rm -rf /docs-fork-work && \
    cd /docs-work && \
    mkdir -p /var/empty && \
    rm -rf /var/tmp && \
    ln -s /tmp /var/tmp && \
    chown -R 65534:65534 /git /var/empty && \
    chmod -R 775 /git && \
    cp -a /git /git-baked && \
    git config --system --add safe.directory '*' && \
    git config --system http.receivepack true && \
    rm -rf /docs-work
USER 65534:65534
EXPOSE 80
CMD ["lighttpd", "-D", "-f", "/etc/lighttpd/lighttpd.conf"]
