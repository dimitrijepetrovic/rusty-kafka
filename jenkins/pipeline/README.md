# rusty-kafka build pipeline

`Jenkinsfile` at the repo root runs as one job, `rusty-kafka-build`. A Gogs push webhook triggers it for
`*/master`. It is adapted from `rust/iowho`'s, without the packages and their publishing.

| Stage | What it does |
|---|---|
| Bootstrap | apt cache config, build tools, rustup with the toolchain pinned in `rust-toolchain.toml` |
| Lint | `cargo fmt --check`, then `cargo clippy --locked --all-targets -- -D warnings` |
| Test | `cargo test --locked`, then the unit tests again with direct I/O |

Not run here: everything in `harness/`. It needs Docker, Java and a download of Apache Kafka, and takes
longer. Run it by hand, see the README at the root.

The pod is a single `ubuntu:26.04` container on `k8s-dell-01` or `k8s-acer-01`. The toolchain, the crates
registry, the target directory and apt's downloads are kept on the claim `rusty-kafka-build-cache` (10 GiB on
Longhorn). Bootstrap empties the target directory once it passes 6 GiB. `disableConcurrentBuilds()` keeps the
claim to one pod at a time.

## Setup

`$JUSER` and `$TOKEN` are a Jenkins user and an API token. The admin token is in Akeyless at
`/misc/jenkins/api-token`, as JSON with the fields `username` and `password` (the token).

1. **The build cache:** `kubectl apply -f jenkins/pipeline/cache-pvc.yaml`
2. **The job:**
   ```bash
   printf 'user = "%s:%s"\n' "$JUSER" "$TOKEN" | curl -K - -H 'Content-Type: application/xml' \
     --data-binary @jenkins/pipeline/job-rusty-kafka-build.xml \
     'https://jenkins.jenkins.svc.home.k8s/createItem?name=rusty-kafka-build'
   ```
   To update the job, POST the same file to `.../job/rusty-kafka-build/config.xml`.
3. **Gogs deploy key (Gogs UI):** add the public key of the `gogs-deploy-key` Jenkins credential to
   `rust/rusty-kafka` under Settings → Deploy Keys. Read-only access is enough.
4. **Push webhook (Gogs UI):** Settings → Webhooks → Add Webhook → Gogs:
   - Payload URL: `https://jenkins.jenkins.svc.home.k8s/gogs-webhook/?job=rusty-kafka-build`
   - Content type: `application/json`
   - Secret: empty
   - Trigger: just the push event
