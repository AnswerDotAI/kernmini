use kernmini::{ConnectionFile, ConnectionInfo, discover_kernelspecs, install_kernelspec, kernelspec_dirs};
use serde_json::Map;
use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use uuid::Uuid;

struct TempDir(PathBuf);
impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("kernmini-{tag}-{}", Uuid::new_v4().simple()));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for TempDir { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }

#[test]
fn connection_file_allocates_distinct_ports_and_cleans_up() {
    let conn = ConnectionFile::create_local("kernmini-test").unwrap();
    let mut info = conn.info().clone();
    let ports = HashSet::from([info.shell_port, info.iopub_port, info.stdin_port, info.control_port, info.hb_port]);
    assert_eq!(ports.len(), 5);
    assert!(ports.iter().all(|&p| p > 0));
    assert_eq!(ConnectionInfo::read(conn.path()).unwrap(), info);
    for (ip, want) in [("127.0.0.1", "127.0.0.1:12345"), ("::1", "[::1]:12345"), ("[::1]", "[::1]:12345")] {
        info.ip = ip.into();
        assert_eq!(info.address(12345).unwrap(), want);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(fs::metadata(conn.path()).unwrap().permissions().mode() & 0o777, 0o600);
    }
    let path = conn.path().to_path_buf();
    drop(conn);
    assert!(!path.exists());
}

#[test]
fn symlinked_venv_launcher_preserves_venv_kernelspecs_and_python() {
    struct EnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (k, v) in &self.0 { unsafe { match v { Some(val) => std::env::set_var(k, val), None => std::env::remove_var(k) } } }
        }
    }
    let _guard = EnvRestore(["VIRTUAL_ENV", "CONDA_PREFIX"].into_iter().map(|k| (k, std::env::var_os(k))).collect());
    unsafe {
        std::env::remove_var("VIRTUAL_ENV");
        std::env::remove_var("CONDA_PREFIX");
    }

    let tmp = TempDir::new("kspec");
    let venv = tmp.0.join("venv");
    let cache_bin = tmp.0.join("cache").join("bin");
    let active_venv = tmp.0.join("active");
    fs::create_dir_all(venv.join("bin")).unwrap();
    fs::create_dir_all(&cache_bin).unwrap();
    fs::create_dir_all(active_venv.join("bin")).unwrap();
    fs::write(venv.join("pyvenv.cfg"), "home = /usr/bin\n").unwrap();
    let venv_python = venv.join("bin").join("python");
    let active_python = active_venv.join("bin").join("python");
    fs::write(&venv_python, "").unwrap();
    fs::write(&active_python, "").unwrap();
    let real_bin = cache_bin.join("jupygate");
    fs::write(&real_bin, "").unwrap();
    let launcher = venv.join("bin").join("jupygate");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&real_bin, &launcher).unwrap();
    #[cfg(not(unix))]
    fs::copy(&real_bin, &launcher).unwrap();

    let spec_name = format!("ktest_{}", Uuid::new_v4().simple());
    install_kernelspec(
        &spec_name, &["python".into(), "-m".into(), "demo".into(), "-f".into(), "{connection_file}".into()], "Demo", "python", Map::new(), Some(&venv))
    .unwrap();
    let explicit_name = format!("kexp_{}", Uuid::new_v4().simple());
    let explicit_py = tmp.0.join("explicit-python");
    install_kernelspec(
        &explicit_name, &[explicit_py.to_string_lossy().into_owned(), "-m".into(), "demo".into(), "-f".into(), "{connection_file}".into()], "Explicit",
        "python", Map::new(), Some(&venv)).unwrap();

    let dirs = kernelspec_dirs(Some(&launcher));
    assert!(dirs.contains(&venv.join("share").join("jupyter").join("kernels")));
    let specs = discover_kernelspecs(Some(&launcher));
    let spec = specs.get(&spec_name).expect("discovered symlinked venv kernelspec");
    assert_eq!(spec.argv(Some(&launcher))[0], venv_python.to_string_lossy());

    // Active VIRTUAL_ENV beats both the launcher prefix and the kernelspec's own prefix, while explicit paths stay untouched.
    unsafe { std::env::set_var("VIRTUAL_ENV", &active_venv); }
    let dirs = kernelspec_dirs(Some(&launcher));
    let pos = |p: &PathBuf| dirs.iter().position(|d| d == &p.join("share").join("jupyter").join("kernels")).unwrap();
    assert!(pos(&active_venv) < pos(&venv));
    assert_eq!(spec.argv(Some(&launcher))[0], active_python.to_string_lossy());
    assert_eq!(specs.get(&explicit_name).unwrap().argv(Some(&launcher))[0], explicit_py.to_string_lossy());
}
