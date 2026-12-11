//! The tasks of this repository. Each CI step runs one of them.

use crate::{SELF_CHECK, Step, Task};

use std::path::Path;

use smop::prelude::*;

/// The specs of the `verus` task: files, or directories of `.rs` specs.
pub const VERUS_SPECS: &[&str] = &["verus/policy.rs"];

mod envtest;

/// Runs the tests with coverage against a local API server. Builds the
/// examples first: llvm-cov builds them as test harnesses, and the tests
/// that run the example programs use these normal builds.
fn coverage(root: &Path) -> Result<()> {
    sh::cargo()
        .args(["build", "--locked", "--examples"])
        .dir(root)
        .echo()
        .run()?;
    envtest::start(root)?;
    let result = sh::cargo()
        .args([
            "llvm-cov",
            "--locked",
            "--all-targets",
            "--fail-under-lines",
            "85",
            "--lcov",
            "--output-path",
            "lcov.info",
        ])
        .env("KUBE_IT_DIR", envtest::run_dir(root))
        .env("KUBE_IT_REQUIRED", "1")
        .env("AUTUMN_K8S_EXAMPLES_DIR", "target/debug/examples")
        .dir(root)
        .echo()
        .run();
    if result.is_err() {
        envtest::print_log_tail(root);
    }
    envtest::stop(root)?;
    result
}

/// The tasks, in the order of `cargo xtask list`.
pub const TASKS: &[Task] = &[
    Task {
        name: "fmt",
        about: "Check the format of each crate.",
        steps: &[Step::Cargo(&["fmt", "--all", "--", "--check"])],
    },
    Task {
        name: "clippy",
        about: "Lint each target with warnings denied.",
        steps: &[Step::Cargo(&[
            "clippy",
            "--locked",
            "--all-targets",
            "--",
            "-D",
            "warnings",
        ])],
    },
    Task {
        name: "self-check",
        about: "Lint and test the xtask crate: the task table and the CI guards.",
        steps: SELF_CHECK,
    },
    Task {
        name: "k8s-1.32",
        about: "Check the library on Kubernetes 1.32 (k8s-openapi).",
        steps: &[Step::CargoEnv(
            &[("K8S_OPENAPI_ENABLED_VERSION", "1.32")],
            &["check", "--locked", "--lib"],
        )],
    },
    Task {
        name: "k8s-1.33",
        about: "Check the library on Kubernetes 1.33 (k8s-openapi).",
        steps: &[Step::CargoEnv(
            &[("K8S_OPENAPI_ENABLED_VERSION", "1.33")],
            &["check", "--locked", "--lib"],
        )],
    },
    Task {
        name: "k8s-1.34",
        about: "Check the library on Kubernetes 1.34 (k8s-openapi).",
        steps: &[Step::CargoEnv(
            &[("K8S_OPENAPI_ENABLED_VERSION", "1.34")],
            &["check", "--locked", "--lib"],
        )],
    },
    Task {
        name: "k8s-1.35",
        about: "Check the library on Kubernetes 1.35 (k8s-openapi).",
        steps: &[Step::CargoEnv(
            &[("K8S_OPENAPI_ENABLED_VERSION", "1.35")],
            &["check", "--locked", "--lib"],
        )],
    },
    Task {
        name: "k8s-1.36",
        about: "Check the library on Kubernetes 1.36 (k8s-openapi).",
        steps: &[Step::CargoEnv(
            &[("K8S_OPENAPI_ENABLED_VERSION", "1.36")],
            &["check", "--locked", "--lib"],
        )],
    },
    Task {
        name: "test",
        about: "Run each test, doc tests too. The API server tests skip without KUBE_IT_DIR.",
        steps: &[Step::Cargo(&["test", "--locked"])],
    },
    Task {
        name: "envtest-start",
        about: "Start etcd and kube-apiserver for the API server tests. Prints `export KUBE_IT_DIR=...`.",
        steps: &[Step::Run("envtest-start", envtest::start)],
    },
    Task {
        name: "envtest-stop",
        about: "Stop the processes of envtest-start.",
        steps: &[Step::Run("envtest-stop", envtest::stop)],
    },
    Task {
        name: "coverage",
        about: "Build the examples, start the API server, run the tests with coverage (fail under 85% of the lines), stop the API server. Writes lcov.info.",
        steps: &[Step::Run("coverage", coverage)],
    },
    Task {
        name: "doctest",
        about: "Run the README and API doc examples. Coverage does not run them.",
        steps: &[Step::Cargo(&["test", "--locked", "--doc"])],
    },
    Task {
        name: "verus",
        about: "Build Verus at the pinned commit and verify the policy spec.",
        steps: &[Step::Run("verus", crate::verus::run)],
    },
    Task {
        name: "pre-commit",
        about: "Run fmt, clippy and test. The git hook runs this task.",
        steps: &[Step::Task("fmt"), Step::Task("clippy"), Step::Task("test")],
    },
];

/// The tasks of `cargo xtask ci`, in the order of the CI jobs.
pub const CI: &[&str] = &[
    "fmt",
    "clippy",
    "self-check",
    "k8s-1.32",
    "k8s-1.33",
    "k8s-1.34",
    "k8s-1.35",
    "k8s-1.36",
    "coverage",
    "doctest",
    "verus",
];

/// The tasks that only run locally. CI does not run them.
pub const LOCAL: &[&str] = &["test", "envtest-start", "envtest-stop", "pre-commit"];
