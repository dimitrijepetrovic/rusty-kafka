// Jenkins pipeline for rusty-kafka.
//
// One job, `rusty-kafka-build`, tracks */master through a Gogs push webhook: lint
// and test. It publishes nothing. Adapted from rust/iowho's pipeline. See
// jenkins/pipeline/README.md.

pipeline {
    // This Jenkins has no static executors, so the pod is declared inline.
    // Bootstrap installs the toolchain pinned in rust-toolchain.toml.
    agent {
        kubernetes {
            defaultContainer 'build'
            yaml '''
apiVersion: v1
kind: Pod
spec:
  # Same two nodes the Jenkins chart and every other pipeline here use.
  affinity:
    nodeAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        nodeSelectorTerms:
          - matchExpressions:
              - key: kubernetes.io/hostname
                operator: In
                values:
                  - k8s-dell-01
                  - k8s-acer-01
  containers:
    - name: build
      image: ubuntu:26.04
      command: ['cat']
      tty: true
      volumeMounts:
        # Toolchain, crates registry, target dir and apt downloads; survives
        # the pod. See jenkins/pipeline/cache-pvc.yaml.
        - name: cache
          mountPath: /cache
      resources:
        requests:
          cpu: '2'
          memory: 2Gi
        limits:
          memory: 4Gi
  volumes:
    - name: cache
      persistentVolumeClaim:
        claimName: rusty-kafka-build-cache
'''
        }
    }

    options {
        timestamps()
        ansiColor('xterm')
        timeout(time: 60, unit: 'MINUTES')
        buildDiscarder(logRotator(numToKeepStr: '30'))
        disableConcurrentBuilds()
    }

    environment {
        DEBIAN_FRONTEND = 'noninteractive'
        CARGO_TERM_COLOR = 'always'
        // All on the cache volume. disableConcurrentBuilds() above is what
        // makes that safe: one pod per job (and so per cache) at a time.
        CARGO_HOME = '/cache/cargo'
        RUSTUP_HOME = '/cache/rustup'
        CARGO_TARGET_DIR = '/cache/target'
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
            }
        }

        stage('Bootstrap') {
            steps {
                sh '''
                    set -eu
                    # Keep downloaded .debs on the cache volume. The image's
                    # docker-clean hook would delete them after every install.
                    rm -f /etc/apt/apt.conf.d/docker-clean
                    mkdir -p /cache/apt/partial
                    echo 'Dir::Cache::Archives "/cache/apt";' > /etc/apt/apt.conf.d/99cache

                    # Error-Mode=any: by default `apt-get update` exits 0 even when
                    # every fetch failed, which would skip this retry.
                    for i in $(seq 1 15); do
                        apt-get update -qq -o APT::Update::Error-Mode=any && break
                        [ "$i" = 15 ] && { echo "no egress after 15 attempts (apt-get update)" >&2; exit 1; }
                        sleep 2
                    done
                    echo "egress: ok"

                    apt-get install -y -qq --no-install-recommends \\
                        build-essential ca-certificates curl git

                    # The toolchain version (and clippy/rustfmt) comes from
                    # rust-toolchain.toml; rustup installs it on first use.
                    # Installed once onto the cache volume; later builds reuse it.
                    if [ ! -x "$CARGO_HOME/bin/rustup" ]; then
                        curl -sSf --retry 5 https://sh.rustup.rs | sh -s -- -y -q --no-modify-path --profile minimal --default-toolchain none
                    fi
                    # Not via PATH in `environment`: the kubernetes plugin would
                    # take it from the agent, not this container. rustup's
                    # proxies dispatch on their own name, so symlinks work.
                    ln -sf "$CARGO_HOME"/bin/* /usr/local/bin/
                    rustup toolchain install
                    rustc --version
                    cargo --version

                    # The target dir only grows (old dependency versions,
                    # previous toolchains). Start it over past 6 GiB of the
                    # volume's 10.
                    used=$(du -sm "$CARGO_TARGET_DIR" 2>/dev/null | cut -f1)
                    echo "cache: target ${used:-0} MiB, registry $(du -sm "$CARGO_HOME/registry" 2>/dev/null | cut -f1) MiB"
                    if [ "${used:-0}" -gt 6144 ]; then
                        echo "cache: target dir over 6 GiB, cleaning"
                        cargo clean
                    fi

                    # checkout ran over the agent's remoting channel (uid 1000);
                    # everything here runs as root. Same workspace, different
                    # user, so git refuses it without this.
                    git config --global --add safe.directory "$WORKSPACE"
                '''
            }
        }

        stage('Lint') {
            steps {
                sh '''
                    set -eu
                    cargo fmt --check
                    cargo clippy --locked --all-targets -- -D warnings
                '''
            }
        }

        stage('Test') {
            steps {
                // Not a release build: this one also checks for overflows and runs
                // the debug assertions.
                sh 'cargo test --locked'
                // The log once more, with direct I/O.
                sh 'DIRECT_IO=1 cargo test --locked --lib'
            }
        }
    }
}
