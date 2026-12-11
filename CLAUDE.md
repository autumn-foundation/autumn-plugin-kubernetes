# CLAUDE.md

Kubernetes plugin for autumn-web 0.11. Style for all docs and comments: ASD-STE100.

## Layout

| Path | Contents |
|---|---|
| `src/policy.rs` | Verified core: lease decision, belief, timing rules, jitter, grace period. Pure. |
| `verus/policy.rs` | Verus spec and proofs for `src/policy.rs`. Keep both in step. |
| `src/api/` | `KubeApi` trait, `KubeClientApi` (kube), `MemoryKubeApi` (fake). |
| `src/config.rs` | `[kubernetes]` config, profile files, `AUTUMN_KUBERNETES__*` env. |
| `src/pod.rs` | `PodInfo` (Downward API). |
| `src/leader.rs` | Elector loop, `Leadership`, `LeaderTask`, `LeaderTasks`. |
| `src/configmap.rs` | `ConfigMapStore` and the watch task. |
| `src/events.rs` | Pod events. Never fails the app. |
| `src/health.rs`, `src/metrics.rs` | Actuator health and Prometheus metrics. |
| `src/manifest.rs` | YAML generator. |
| `src/plugin.rs` | `KubernetesPlugin`, `KubernetesRuntime`. |
| `tests/` | `leader.rs`, `plugin.rs`, `manifest.rs`, `contract.rs` (fake). `load.rs` (config loading through `examples/manifests`). `apiserver.rs` (real server). `common/contract.rs`: one contract for all `KubeApi`s. |
| `xtask/src/repo/envtest.rs` | Starts etcd and kube-apiserver. No containers. |
| `docs/` | `plan.md`, `ac-evidence.md`, ADRs. |

## Commands

CI runs each gate through `cargo xtask <task>` (`xtask/src/repo.rs`). `cargo xtask list` shows the commands. `cargo xtask ci` runs all CI tasks in order. A new CI step is a task plus one `run: cargo xtask <task>` line. Do not put logic in the YAML.

```bash
git config core.hooksPath .githooks   # pre-commit: cargo xtask pre-commit
cargo xtask fmt
cargo xtask clippy
cargo xtask test
cargo xtask coverage        # starts etcd + kube-apiserver, runs llvm-cov, stops them
cargo xtask envtest-start   # real API server for a manual run: prints export KUBE_IT_DIR=...
KUBE_IT_DIR=$PWD/target/envtest cargo test --test apiserver
cargo xtask envtest-stop
cargo xtask verus
cargo xtask k8s-1.32        # each of 1.32..1.36
```

## Rules

- README Rust snippets are doctests. Make them compile; use `no_run`, not `ignore`.
  `tests/doc_snippets.rs` checks the TOML snippets and the version pins in the docs.
- Write the test first. See it fail. Then write the code.
- A change to `src/policy.rs` needs the same change in `verus/policy.rs`. Run Verus.
- Only `src/api/` calls Kubernetes. Other code uses `KubeApi`.
- `MemoryKubeApi` must pass `tests/common/contract.rs`. Add a new rule there first, and check it on the real server.
- Do not turn on a k8s-openapi version feature in `[dependencies]`. Only in `[dev-dependencies]`.
- The library must build on k8s-openapi `v1_32` to `v1_36`. If a field type changes, use JSON (see `role_binding`).
- A metrics label is a lease or ConfigMap name from config. Never a URL or pod name.
- Health output has no URLs, tokens, or raw error text. Use `KubeError::class`.
- No `unwrap` or `expect` in `src/` outside tests.
- Time in tests: `#[tokio::test(start_paused = true)]`. The elector uses `tokio::time`.
- Leader belief must end before a takeover is possible. Do not extend belief on an error.
- Tests that clear `proxy_url` do it only for the loopback test server.

## Autumn API notes (0.8.0)

- `TestApp` runs startup hooks on a runtime that ends after startup. Tasks that
  the plugin spawns (elector, watches) stop with it. Test runtime behavior with
  `KubernetesPlugin::start`, not with `TestApp`.
- `TestApp` does not run shutdown hooks. `plugin::tests` calls the hook body.
- autumn drops a shutdown hook future when the budget ends. The hook spawns
  its work, so the work continues in order while the process runs. If the
  process exits first, the work stops, and the lease expires.
