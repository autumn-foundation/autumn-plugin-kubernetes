//! A local etcd and `kube-apiserver` for the API server tests. No
//! containers.
//!
//! `start` downloads the pinned binaries to
//! `~/.cache/autumn-envtest/<version>` (CI caches this directory), starts
//! both processes in the background and waits for `/readyz`. Then it writes
//! two kubeconfigs to the run directory (`KUBE_IT_DIR`, default
//! `target/envtest`):
//!
//! - `admin.kubeconfig`: a user in `system:masters`.
//! - `app.kubeconfig`: `system:serviceaccount:it-app:shop` (RBAC only).
//!
//! `stop` stops both processes. Needs `openssl` and `curl`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use smop::prelude::*;

/// The Kubernetes version of `kube-apiserver`.
const K8S_VERSION: &str = "v1.34.1";

/// The etcd version.
const ETCD_VERSION: &str = "v3.5.21";

/// The secure port of `kube-apiserver`.
const PORT: u16 = 16443;

/// The client port of etcd. The peer port is the next one.
const ETCD_PORT: u16 = 12379;

/// The processes, in stop order.
const PROCESSES: &[&str] = &["apiserver", "etcd"];

/// The directory of the binaries. `ENVTEST_BIN` overrides it.
fn bin_dir() -> PathBuf {
    std::env::var_os("ENVTEST_BIN").map_or_else(
        || path::home().join(".cache/autumn-envtest").join(K8S_VERSION),
        PathBuf::from,
    )
}

/// The run directory. `KUBE_IT_DIR` overrides it.
pub fn run_dir(root: &Path) -> PathBuf {
    std::env::var_os("KUBE_IT_DIR").map_or_else(|| root.join("target/envtest"), PathBuf::from)
}

#[cfg(unix)]
fn make_executable(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))?;
    Ok(())
}

#[cfg(not(unix))]
fn make_executable(_path: &Path) -> Result<()> {
    bail!("envtest runs on x86_64 Linux only")
}

/// Downloads the binaries that are not in [`bin_dir`].
fn fetch() -> Result<PathBuf> {
    let bin = bin_dir();
    fs::create_dir_all(&bin)?;
    let apiserver = bin.join("kube-apiserver");
    if !apiserver.is_file() {
        http::download(
            &format!("https://dl.k8s.io/release/{K8S_VERSION}/bin/linux/amd64/kube-apiserver"),
            &apiserver,
        )?;
        make_executable(&apiserver)?;
    }
    let etcd = bin.join("etcd");
    if !etcd.is_file() {
        let work = fs::temp_dir()?;
        let archive = work.path().join("etcd.tgz");
        http::download(
            &format!(
                "https://storage.googleapis.com/etcd/{ETCD_VERSION}/etcd-{ETCD_VERSION}-linux-amd64.tar.gz"
            ),
            &archive,
        )?;
        archive::extract_tar_gz(&archive, work.path())?;
        fs::copy(
            work.path()
                .join(format!("etcd-{ETCD_VERSION}-linux-amd64/etcd")),
            &etcd,
        )?;
        make_executable(&etcd)?;
    }
    Ok(bin)
}

/// A random hex token from `openssl rand`.
fn token(prefix: &str) -> Result<String> {
    let hex = sh::cmd("openssl").args(["rand", "-hex", "16"]).output()?;
    Ok(format!("{prefix}-{}", hex.trim()))
}

/// The text of a kubeconfig for `user` with `token`.
fn kubeconfig(run: &Path, user: &str, token: &str) -> String {
    let ca = run.join("certs/apiserver.crt");
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: envtest\n  cluster:\n    \
         server: https://127.0.0.1:{PORT}\n    certificate-authority: {}\nusers:\n- name: {user}\n  \
         user:\n    token: {token}\ncontexts:\n- name: envtest\n  context:\n    cluster: envtest\n    \
         user: {user}\n    namespace: default\ncurrent-context: envtest\n",
        ca.display()
    )
}

/// Starts a process in the background with its output in `<name>.log`, and
/// writes its pid to `<name>.pid`.
fn spawn(run: &Path, name: &str, program: &Path, args: &[String]) -> Result<()> {
    let child = sh::cmd(program)
        .args(args)
        .stdout_file(run.join(format!("{name}.log")))
        .stderr_to_stdout()
        .spawn()?;
    fs::write_string(run.join(format!("{name}.pid")), child.id().to_string())
}

/// Starts etcd and `kube-apiserver`, and waits until the API server is
/// ready.
pub fn start(root: &Path) -> Result<()> {
    let bin = fetch()?;
    stop(root)?;
    let run = run_dir(root);
    fs::remove_if_exists(&run)?;
    fs::create_dir_all(run.join("etcd"))?;
    fs::create_dir_all(run.join("certs"))?;
    let sa_key = run.join("sa.key");
    sh::cmd("openssl")
        .args(["genrsa", "-out"])
        .arg(&sa_key)
        .arg("2048")
        .quiet()
        .run()?;
    let admin = token("admin")?;
    let app = token("app")?;
    fs::write_string(
        run.join("tokens.csv"),
        format!(
            "{admin},admin,admin,system:masters\n{app},system:serviceaccount:it-app:shop,shop,\
             \"system:serviceaccounts,system:serviceaccounts:it-app,system:authenticated\"\n"
        ),
    )?;
    let etcd_url = format!("http://127.0.0.1:{ETCD_PORT}");
    let path = |p: PathBuf| p.display().to_string();
    spawn(
        &run,
        "etcd",
        &bin.join("etcd"),
        &[
            "--data-dir".into(),
            path(run.join("etcd")),
            "--listen-client-urls".into(),
            etcd_url.clone(),
            "--advertise-client-urls".into(),
            etcd_url.clone(),
            "--listen-peer-urls".into(),
            format!("http://127.0.0.1:{}", ETCD_PORT + 1),
        ],
    )?;
    spawn(
        &run,
        "apiserver",
        &bin.join("kube-apiserver"),
        &[
            "--etcd-servers".into(),
            etcd_url,
            "--cert-dir".into(),
            path(run.join("certs")),
            "--secure-port".into(),
            PORT.to_string(),
            "--bind-address".into(),
            "127.0.0.1".into(),
            "--advertise-address".into(),
            "127.0.0.1".into(),
            "--service-account-issuer".into(),
            "https://kubernetes.default.svc".into(),
            "--service-account-key-file".into(),
            path(sa_key.clone()),
            "--service-account-signing-key-file".into(),
            path(sa_key),
            "--service-cluster-ip-range".into(),
            "10.0.0.0/24".into(),
            "--authorization-mode".into(),
            "RBAC".into(),
            "--token-auth-file".into(),
            path(run.join("tokens.csv")),
            "--disable-admission-plugins".into(),
            "ServiceAccount".into(),
        ],
    )?;
    let ready = || {
        sh::cmd("curl")
            .args(["-fsk", "-H", &format!("Authorization: Bearer {admin}")])
            .arg(format!("https://127.0.0.1:{PORT}/readyz"))
            .quiet()
            .success()
            .unwrap_or(false)
    };
    if sh::wait_until(Duration::from_secs(120), ready).is_err() {
        bail!(
            "kube-apiserver did not become ready; see {}",
            run.join("apiserver.log").display()
        );
    }
    fs::write_string(
        run.join("admin.kubeconfig"),
        kubeconfig(&run, "admin", &admin),
    )?;
    fs::write_string(run.join("app.kubeconfig"), kubeconfig(&run, "shop", &app))?;
    println!("export KUBE_IT_DIR={}", run.display());
    Ok(())
}

/// Stops the processes that [`start`] started.
pub fn stop(root: &Path) -> Result<()> {
    let run = run_dir(root);
    for name in PROCESSES {
        let pid_file = run.join(format!("{name}.pid"));
        if pid_file.is_file() {
            let pid = fs::read_string(&pid_file)?;
            let _ = sh::cmd("kill").arg(pid.trim()).quiet().success();
            fs::remove(&pid_file)?;
        }
    }
    Ok(())
}

/// Prints the last lines of the API server log.
pub fn print_log_tail(root: &Path) {
    let log = run_dir(root).join("apiserver.log");
    if let Ok(text) = fs::read_string(&log) {
        let lines: Vec<&str> = text.lines().collect();
        eprintln!("--- last lines of {} ---", log.display());
        for line in &lines[lines.len().saturating_sub(100)..] {
            eprintln!("{line}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_kubeconfig_names_the_user_the_token_and_the_ca() {
        let text = kubeconfig(Path::new("/run"), "shop", "app-1");
        assert!(text.contains("server: https://127.0.0.1:16443"));
        assert!(text.contains("certificate-authority: /run/certs/apiserver.crt"));
        assert!(text.contains("- name: shop\n  user:\n    token: app-1"));
        assert!(text.contains("current-context: envtest"));
    }
}
