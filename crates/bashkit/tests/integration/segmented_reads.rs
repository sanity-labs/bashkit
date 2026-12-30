use bashkit::{Bash, DirEntry, FileSystem, FileSystemExt, FileType, Metadata, Result};
use std::{
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

const LINE: &[u8] = b"123456789abcdef\n";
#[derive(Clone)]
struct Log {
    size: u64,
    reads: Trace,
    data: Option<Arc<[u8]>>,
    short: usize,
    fail_at: Option<u64>,
    blocked: Option<Arc<tokio::sync::Notify>>,
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
}
type Trace = Arc<Mutex<Vec<(u64, usize)>>>;
impl Log {
    fn new(size: u64) -> Self {
        Self {
            size,
            reads: Default::default(),
            data: None,
            short: usize::MAX,
            fail_at: None,
            blocked: None,
            writes: Default::default(),
        }
    }
    fn text(data: &str) -> Self {
        Self {
            data: Some(data.as_bytes().into()),
            ..Self::new(data.len() as u64)
        }
    }
    fn shell(&self) -> Bash {
        Bash::builder()
            .fs(Arc::new(self.clone()))
            .cwd("/")
            .rootfs(false)
            .follow_symlinks(false)
            .build()
    }
}

#[async_trait::async_trait]
impl bashkit::ReadHandle for Log {
    fn size(&self) -> u64 {
        self.size
    }
    fn is_text(&self) -> bool {
        self.data.as_ref().is_none_or(|d| !d.contains(&0))
    }
    async fn read_at(&mut self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        assert!(dst.len() <= 65536 && offset + dst.len() as u64 <= self.size);
        self.reads.lock().unwrap().push((offset, dst.len()));
        if let Some(started) = &self.blocked {
            started.notify_one();
            return std::future::pending().await;
        }
        if self.fail_at.is_some_and(|at| offset >= at) {
            return Err(io::Error::other("read failed").into());
        }
        let len = dst.len().min(self.short);
        let dst = &mut dst[..len];
        if let Some(data) = &self.data {
            dst.copy_from_slice(&data[offset as usize..][..len]);
            return Ok(len);
        }
        for (i, b) in dst.iter_mut().enumerate() {
            *b = LINE[(offset as usize + i) % LINE.len()];
        }
        Ok(dst.len())
    }
}

impl FileSystemExt for Log {}
#[async_trait::async_trait]
impl FileSystem for Log {
    async fn open_read(&self, path: &Path) -> Result<Option<Box<dyn bashkit::ReadHandle>>> {
        if path == Path::new("/good") {
            return Ok(Some(Box::new(Self::text("ok\n"))));
        }
        if path == Path::new("/missing") {
            return Err(io::Error::new(io::ErrorKind::NotFound, "file not found").into());
        }
        if path == Path::new("/denied") {
            return Err(
                io::Error::new(io::ErrorKind::PermissionDenied, "read access denied").into(),
            );
        }
        assert_ne!(path, Path::new("/out"));
        if path != Path::new("/log") {
            return Ok(None);
        }
        let mut version = self.clone();
        if let Some(bytes) = self.writes.lock().unwrap().last() {
            version.size = bytes.len() as u64;
            version.data = Some(bytes.as_slice().into());
        }
        Ok(Some(Box::new(version)))
    }
    async fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
        assert_ne!(path, Path::new("/missing"));
        assert_ne!(path, Path::new("/denied"));
        assert_ne!(path, Path::new("/out"));
        if path != Path::new("/log") {
            return Err(io::Error::from(io::ErrorKind::NotFound).into());
        }
        panic!("whole read of synthetic file")
    }
    async fn stat(&self, p: &Path) -> Result<Metadata> {
        match p.to_str() {
            Some("/") => Ok(Metadata {
                file_type: FileType::Directory,
                ..Default::default()
            }),
            Some("/good") => Ok(Metadata {
                size: 3,
                ..Default::default()
            }),
            Some("/log") => Ok(Metadata {
                size: self.size,
                ..Default::default()
            }),
            _ => Err(io::Error::from(io::ErrorKind::NotFound).into()),
        }
    }
    async fn exists(&self, p: &Path) -> Result<bool> {
        Ok(self.stat(p).await.is_ok())
    }
    async fn read_dir(&self, p: &Path) -> Result<Vec<DirEntry>> {
        assert_eq!(p, Path::new("/"));
        Ok(vec![DirEntry {
            name: "log".into(),
            metadata: self.stat(Path::new("/log")).await?,
        }])
    }
    async fn write_file(&self, path: &Path, bytes: &[u8]) -> Result<()> {
        assert_eq!(path, Path::new("/log"));
        *self.writes.lock().unwrap() = vec![bytes.to_vec()];
        Ok(())
    }
    async fn append_file(&self, path: &Path, bytes: &[u8]) -> Result<()> {
        assert_eq!(path, Path::new("/out"));
        self.writes.lock().unwrap().push(bytes.to_vec());
        Ok(())
    }
    async fn mkdir(&self, _: &Path, _: bool) -> Result<()> {
        unreachable!()
    }
    async fn remove(&self, _: &Path, _: bool) -> Result<()> {
        unreachable!()
    }
    async fn rename(&self, _: &Path, _: &Path) -> Result<()> {
        unreachable!()
    }
    async fn copy(&self, _: &Path, _: &Path) -> Result<()> {
        unreachable!()
    }
    async fn symlink(&self, _: &Path, _: &Path) -> Result<()> {
        unreachable!()
    }
    async fn read_link(&self, _: &Path) -> Result<PathBuf> {
        unreachable!()
    }
    async fn chmod(&self, _: &Path, _: u32) -> Result<()> {
        unreachable!()
    }
}

#[tokio::test]
async fn one_byte_suffix() {
    let size = (1u64 << 33) + 3;
    let log = Arc::new(Log::new(size));
    let mut bash = Bash::builder()
        .fs(log.clone())
        .cwd("/")
        .rootfs(false)
        .follow_symlinks(false)
        .build();
    let result = bash.exec("tail -c 1 /log").await.unwrap();
    assert_eq!(result.stdout.as_bytes(), b"3");
    assert_eq!(*log.reads.lock().unwrap(), [(size - 1, 1)]);
}

#[tokio::test]
async fn early_exit_and_redirection() {
    let log = Log::new(1 << 33);
    let mut bash = log.shell();
    for (cmd, expected) in [
        ("tail -c 1 < /log", "\n"),
        ("tail /log", &"123456789abcdef\n".repeat(10)),
        ("head -n 1 /log", "123456789abcdef\n"),
        ("rg -q abc /log", ""),
        ("rg -l abc /log", "/log\n"),
        ("rg -m1 -n abc < /log", "1:123456789abcdef\n"),
        ("grep -q abc /log", ""),
        ("grep -m1 abc < /log", "123456789abcdef\n"),
        ("sed -n '1p;1q' /log", "123456789abcdef\n"),
        ("cat /log | head -c 1", "1"),
        ("cat < /log | head -c 1", "1"),
    ] {
        log.reads.lock().unwrap().clear();
        let r = bash
            .exec(cmd)
            .await
            .unwrap_or_else(|e| panic!("{cmd}: {e}"));
        assert_eq!(r.exit_code, 0, "{cmd}: {}", r.stderr);
        assert_eq!(r.stdout.as_bytes(), expected.as_bytes(), "{cmd}");
        assert_eq!(log.reads.lock().unwrap().len(), 1, "{cmd}");
    }
}

async fn compare(data: &str, short: usize, commands: &[&str]) {
    let mut log = Log::text(data);
    log.short = short;
    let mut bash = log.shell();
    let fs = Arc::new(bashkit::InMemoryFs::new());
    fs.write_file(Path::new("/log"), data.as_bytes())
        .await
        .unwrap();
    let mut legacy = Bash::builder()
        .fs(fs)
        .cwd("/")
        .rootfs(false)
        .follow_symlinks(false)
        .build();
    for cmd in commands {
        let expected = legacy.exec(cmd).await.unwrap();
        let actual = bash
            .exec(cmd)
            .await
            .unwrap_or_else(|e| panic!("{cmd}: {e}"));
        assert_eq!(
            actual.exit_code, expected.exit_code,
            "{cmd}: {}",
            actual.stderr
        );
        assert_eq!(
            actual.stderr.as_bytes(),
            expected.stderr.as_bytes(),
            "{cmd}"
        );
        assert_eq!(
            actual.stdout.as_bytes(),
            expected.stdout.as_bytes(),
            "{cmd}"
        );
    }
}

#[tokio::test]
async fn failed_opens_preserve_operand_diagnostics_and_valid_output() {
    for command in [
        "cat /missing /log",
        "cat /log /missing /log",
        "cat -n /missing",
        "cat -n /log /missing /log",
        "set -o pipefail; cat /missing /log | head -n 1",
        "wc -c /missing /log",
        "wc -l /log /missing /log",
        "cut -c1 /missing /log",
        "sort /missing /log",
        "uniq /missing",
        "sed 's/a/b/' /missing",
        "diff /missing /missing",
    ] {
        compare("abc\n", 2, &[command]).await;
    }
    #[cfg(feature = "jq")]
    compare("42\n", 2, &["jq -s . /missing /log"]).await;
}

#[tokio::test]
async fn refused_opens_are_never_retried_as_whole_reads() {
    let mut bash = Log::text("ok\n").shell();
    for (cmd, expected) in [
        ("cat /log /denied /log", "ok\nok\n"),
        ("wc -c /denied /log", "3 /log\n3 total\n"),
        ("cut -c1 /denied /log", "o\n"),
    ] {
        let result = bash.exec(cmd).await.unwrap();
        assert_eq!(result.exit_code, 1, "{cmd}");
        assert!(
            result.stderr.contains("/denied: read access denied"),
            "{cmd}: {}",
            result.stderr
        );
        assert_eq!(result.stdout, expected, "{cmd}");
    }
}

#[tokio::test]
async fn late_read_failure_still_visits_later_files() {
    let mut log = Log::text("a\nb\n");
    log.short = 2;
    log.fail_at = Some(2);
    let mut bash = log.shell();
    for (cmd, expected) in [
        ("cat /log /good", "a\nok\n"),
        ("set -o pipefail; cat /log /good | cat", "a\nok\n"),
        ("wc -c /log /good", "3 /good\n3 total\n"),
        ("cut -c1 /log /good", "a\no\n"),
    ] {
        let result = bash.exec(cmd).await.unwrap();
        assert_eq!(result.exit_code, 1, "{cmd}");
        assert!(
            result.stderr.contains("/log: read failed"),
            "{cmd}: {}",
            result.stderr
        );
        assert_eq!(result.stdout, expected, "{cmd}");
    }
}

#[tokio::test]
async fn compare_small_reads() {
    for data in ["", "a", "\n", "a\n\n", "α\r\nα\r\nβ α\nlast"] {
        compare(
            data,
            2,
            &[
                "tail -n 1 /log",
                "tail -n 0 /log",
                "head -n -1 /log",
                "head -n 2 /log /log",
                "tail -c +3 /log",
                "tail -n +2 /log",
                "tail -c 999999999999 /log",
                "tail -c 0 /log",
                "sort /log",
                "sort < /log",
                "diff /log /log",
                "cat /log",
                "cat -n /log",
                "cat /log | tail -n 2",
                "wc -clmwL /log",
                "wc < /log",
                "rg -n -b --column α /log",
                "rg -c α /log",
                "rg --count-matches α /log",
                "rg --crlf -v α /log",
                "rg -q α /log",
                "rg -l α /log",
                "rg --files-without-match α /log",
                "rg --include-zero -c x /log",
                "rg -C1 α /log",
                "grep -n α /log",
                "grep -c α /log",
                "cut -c1 /log",
                "cut -c1 < /log",
                "uniq -c /log",
                "uniq < /log",
                "sed 's/α/x/' /log",
                "sed 's/α/x/' < /log",
                "tr a A < /log",
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn records_cross_blocks() {
    let data = format!(
        "{}\n{}🦀needle\r\nneedle",
        "a\n".repeat(2048),
        "b".repeat(65536 - 4099)
    );
    compare(
        &data,
        65536,
        &[
            "rg -nb --column needle /log",
            "rg -c needle /log",
            "grep -n needle /log",
            "wc -clmwL /log",
            "tail -n 2 /log",
            "head -n -2 /log",
            "cat /log | tail -n 2",
        ],
    )
    .await;
}

#[tokio::test]
async fn errors_and_budget_do_not_fall_back() {
    let mut log = Log::new(1 << 33);
    let denied = log.shell().exec("tail /denied").await.unwrap();
    assert_eq!(denied.exit_code, 1);
    assert!(
        denied.stderr.contains("read access denied"),
        "{}",
        denied.stderr
    );
    log.fail_at = Some(65536);
    let result = log.shell().exec("rg -c abc /log").await.unwrap();
    assert_eq!(result.exit_code, 2);
    assert!(result.stdout.is_empty());
    log.short = 0;
    assert_ne!(
        log.shell().exec("rg -q abc /log").await.unwrap().exit_code,
        0
    );
    let log = Arc::new(Log::new(1 << 33));
    let script = "rg -c abc /log || true";
    let mut bash = Bash::builder()
        .fs(log.clone())
        .limits(
            bashkit::ExecutionLimits::new()
                .max_aggregate_input_bytes((script.len() + "-cabc/log".len() + 17) as u64),
        )
        .build();
    assert!(bash.exec(script).await.is_err());
    assert_eq!(*log.reads.lock().unwrap(), [(0, 17)]);
}

#[tokio::test]
async fn write_and_append_do_not_read_target() {
    let log = Log::new(1 << 33);
    let mut bash = log.shell();
    let mut pinned = bash
        .fs()
        .open_read(Path::new("/log"))
        .await
        .unwrap()
        .unwrap();
    let result = bash.exec("echo new > /log").await.unwrap();
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    assert_eq!(log.writes.lock().unwrap().concat(), b"new\n");
    assert!(log.reads.lock().unwrap().is_empty());
    let mut byte = [0];
    pinned.read_at(0, &mut byte).await.unwrap();
    assert_eq!(&byte, b"1");
    assert_eq!(bash.exec("head -c 1 /log").await.unwrap().stdout, "n");

    log.writes.lock().unwrap().clear();
    let result = bash.exec(": >> /out").await.unwrap();
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    assert!(!log.writes.lock().unwrap().is_empty());
    let result = bash
        .exec("echo a >> /out; seq 30000 | tee -a /out > /dev/null")
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    let writes = log.writes.lock().unwrap();
    assert!(writes.len() > 3);
    assert_eq!(
        writes.concat(),
        format!(
            "a\n{}",
            (1..=30000).map(|i| format!("{i}\n")).collect::<String>()
        )
        .as_bytes()
    );
}

type ViewSlot = Arc<Mutex<Option<Box<dyn bashkit::ReadHandle>>>>;
struct HoldView(ViewSlot);

#[bashkit::async_trait]
impl bashkit::Builtin for HoldView {
    async fn execute(&self, ctx: bashkit::BuiltinContext<'_>) -> Result<bashkit::ExecResult> {
        let view = ctx.fs.open_read(Path::new("/mnt/log")).await?;
        *self.0.lock().unwrap() = view;
        Ok(bashkit::ExecResult::ok(String::new()))
    }
}

#[tokio::test]
async fn mount_and_execution_revocation() {
    let slot = ViewSlot::default();
    let mut bash = Bash::builder()
        .builtin("hold", Box::new(HoldView(slot.clone())))
        .build();
    let log = Arc::new(Log::text("hi"));
    bash.mount("/mnt", log.clone()).unwrap();
    assert_eq!(
        bash.exec("tail -c 1 /mnt/log; hold").await.unwrap().stdout,
        "i"
    );
    let mut view = slot.lock().unwrap().take().unwrap();
    let err = view.read_at(0, &mut [0]).await.unwrap_err();
    assert!(err.to_string().contains("revoked"));
    assert_eq!(*log.reads.lock().unwrap(), [(1, 1)]);
}

#[tokio::test]
async fn full_scan_and_live_memory_are_independent() {
    let log = Arc::new(Log::new(2 << 20));
    let mut bash = Bash::builder()
        .fs(log.clone())
        .limits(bashkit::ExecutionLimits::new().max_live_intermediate_bytes(512 << 10))
        .build();
    for script in [
        "rg -c abc /log",
        "grep -c abc /log",
        "wc -l < /log",
        "cat /log | wc -l",
    ] {
        let result = bash
            .exec(script)
            .await
            .unwrap_or_else(|e| panic!("{script}: {e}"));
        assert_eq!(result.stdout, "131072\n", "{script}: {}", result.stderr);
    }
    log.reads.lock().unwrap().clear();
    assert!(bash.exec("sort /log").await.is_err());
    assert!(log.reads.lock().unwrap().is_empty());
}

#[cfg(feature = "jq")]
#[tokio::test]
async fn json_inputs_use_bounded_collection() {
    compare("{\"n\":3}\n", 2, &["jq .n /log", "jq .n < /log"]).await;
}

#[tokio::test]
async fn cancellation_drops_pending_read() {
    let started = Arc::new(tokio::sync::Notify::new());
    let log = Log {
        blocked: Some(started.clone()),
        ..Log::new(1 << 33)
    };
    let mut shell = log.shell();
    let token = shell.cancellation_token();
    let cancel = async {
        started.notified().await;
        token.store(true, std::sync::atomic::Ordering::Release);
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        tokio::join!(shell.exec("rg -c x /log"), cancel)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(bashkit::Error::Cancelled)));
    assert_eq!(log.reads.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn late_binary_marker_and_long_records() {
    compare(
        &format!("match\n{}\0", "x".repeat(65536)),
        16384,
        &["rg match /log", "grep match /log", "wc -cm /log"],
    )
    .await;
    let log = Arc::new(Log::text(&"x".repeat(1 << 20)));
    let mut bash = Bash::builder()
        .fs(log.clone())
        .limits(bashkit::ExecutionLimits::new().max_live_intermediate_bytes(256 << 10))
        .build();
    assert!(bash.exec("rg missing /log").await.is_err());
    assert!(log.reads.lock().unwrap().len() < 16);
}
