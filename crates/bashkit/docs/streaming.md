# Streaming commands

Read command input and deliver output while a script runs. Register a `Command`
with `BashBuilder::command`; the handler writes bytes and returns its exit status
separately.

**See also:**

- [Custom builtins](custom_builtins.md), buffered handlers and shell extensions.
- [Streaming guide](https://bashkit.sh/docs/streaming/), Python/JS examples, runtime support and migration.
- [Execution API](https://docs.rs/bashkit/latest/bashkit/struct.Execution.html), all builder options.

## Register a live command

```rust
use bashkit::{async_trait, Bash, Command, CommandContext, CommandStatus};

struct Copy;

#[async_trait]
impl Command for Copy {
    async fn execute(&self, ctx: CommandContext<'_>) -> bashkit::Result<CommandStatus> {
        while let Some(bytes) = ctx.stdin.read_chunk().await? {
            ctx.stdout.write_all(&bytes).await?;
        }
        Ok(CommandStatus::success())
    }
}

# #[tokio::main]
# async fn main() -> bashkit::Result<()> {
let mut bash = Bash::builder().command("copy", Copy).build();
let mut delivered = Vec::new();
let result = bash.execute("printf hello | copy")
    .stdout(&mut delivered)
    .capture(1024)
    .await?;

assert_eq!(delivered, b"hello");
assert_eq!(result.stdout.as_bytes(), b"hello");
assert_eq!(result.exit_code, 0);
# Ok(())
# }
```

`.stdout(&mut writer)` and `.stderr(&mut writer)` accept Tokio async byte
writers. The example uses a `Vec<u8>` to collect delivered bytes in the host;
replace it with your destination's async writer to forward output. For async
callbacks, use `.stdout_fn(callback)` and `.stderr_fn(callback)`, which await
callbacks returning `Result<()>`.

`.capture(n)` retains at most `n` bytes per stream in the final `ExecResult`.
Without capture, the result's output fields are empty. Output without a sink or
capture is drained and discarded. Use `as_bytes()` on captured `StreamData` for
exact bytes.

Pass stdin, invocation arguments or request-scoped extensions through
`.options(ExecOptions)`. See the [Rust API reference](https://docs.rs/bashkit/latest/bashkit/struct.Execution.html)
for the full builder API.

## Errors and cancellation

`Bash::exec` returns a typed error without partial captured output on runtime
failure. To retain diagnostics, collect stdout and stderr through host-owned
sinks and keep the original error. Delivery still obeys the sandbox output
limits. Choose finite limits appropriate for your host's memory budget:

```rust
use bashkit::{Bash, Error, ExecutionLimits};

# #[tokio::main]
# async fn main() -> bashkit::Result<()> {
let mut limits = ExecutionLimits::new().max_commands(2);
limits.max_stdout_bytes = 4096;
limits.max_stderr_bytes = 4096;
let mut bash = Bash::builder().limits(limits).build();
let mut stdout = Vec::new();
let mut stderr = Vec::new();
let result = bash.execute("echo before; echo next; echo last")
    .stdout(&mut stdout).stderr(&mut stderr).await;
assert!(matches!(result, Err(Error::ResourceLimit(_))));
assert!(stdout.starts_with(b"before\n"));
// Return stdout, stderr, and the typed failure together to your caller.
# Ok(())
# }
```

`ExecOptions::streaming(callback)` also delivers output preceding a failure.
It retains output in a successful `ExecResult` as well: use one copy, rather
than concatenating the callback bytes and final result. Reset host collectors
between invocations. A syntax error reported as a nonzero shell result keeps
its output; errors rejected before execution cannot have preceding output.
The function-depth ceiling of 100 (16 on wasm) protects the host stack even
when a higher limit is configured. The default is 16.

Nonzero `exit_code` is an ordinary shell result. Sink failure, cancellation and
resource exhaustion return `Err`. A failed sink stops the engine, including
pending handlers. `stdout_truncated` and `stderr_truncated` report capture or
sandbox delivery truncation.

`.cancel_with(token)` accepts an external atomic cancellation flag. The session's
`cancellation_token()` also remains active; reset a session cancellation flag
before the next execution. Deadlines cover pending sinks as well as engine work.
Command I/O and filesystem handles expire when the execution ends.

Streaming builtin readers share the aggregate input budget. Record buffers
and whole-input collectors reserve intermediate memory before growth; even a
sink-only execution can reject an oversized record. Streaming `cat`, `grep`
and `tr` output follows descriptor routing without disabling live delivery.
Process substitutions preserve raw bytes but remain buffered; `$(...)` is
still a text boundary.

Use buffered execution when `after_tool` or `after_exec` must inspect or replace
whole output. Live execution rejects those hooks and `ExecOptions` output
observers; use async byte sinks for live delivery.

See the [public guide](https://bashkit.sh/docs/streaming/#capture-limits-and-flow-control)
for capture limits, memory ownership, routing and operations that still buffer.

## Seekable file inputs

Custom filesystems can implement [`FileSystem::open_read`](crate::FileSystem::open_read)
for regular files. Resolve permissions and select the file version once, then
return a [`ReadHandle`](crate::ReadHandle) that keeps that version alive. A
later rename or replacement must leave existing views readable. Return
`Ok(None)` for paths that need the ordinary buffered interface. Return an
error for a refused or failed open.

For example, a backend with immutable, validated text can share an existing
allocation with every reader.

```rust
use bashkit::{ReadHandle, Result, async_trait};
use std::sync::Arc;

struct Text(Arc<str>);

#[async_trait]
impl ReadHandle for Text {
    fn size(&self) -> u64 {
        self.0.len() as u64
    }

    fn is_text(&self) -> bool {
        // Only set this hint if the entire version is UTF-8 without NUL.
        !self.0.as_bytes().contains(&0)
    }

    async fn read_at(&mut self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if offset >= self.size() {
            return Ok(0);
        }
        let rest = &self.0.as_bytes()[offset as usize..];
        let n = dst.len().min(rest.len());
        dst[..n].copy_from_slice(&rest[..n]);
        Ok(n)
    }
}
```

For disk or remote storage, use a pinned file or object version and store
the text classification when writing it. Compute neither the size nor the
classification by scanning the file on open. A backend may return a short
read. Zero bytes before the advertised end signal a failed read.

- `tail -c 1 log` requests one byte. `tail -n 10 < log` reads backwards from
  EOF in blocks of at most 64 KiB. A pipe has no random access, so
  `cat log | tail` consumes the stream and keeps a rolling suffix.
- On guaranteed text, ordinary `rg` and `grep` searches handle complete
  records across block boundaries. Existence searches can finish early.
  Keep a content search provider disabled for paths it cannot index completely.
- `wc`, `cat`, `cut`, `uniq` and single-input non-editing `sed` can read
  incrementally. Buffered output and individual records still need to fit
  execution limits. Complex search modes such as multiline, context in `rg`,
  decoding and compressed input, along with `sort`, `diff` and general
  `jq` file inputs, can require the full input in memory.
- Execution limits still apply to cumulative bytes, work, live storage,
  time and output. A small suffix may fit when a full scan would exceed
  the input allowance. Set independent backend limits for storage I/O.
- Keep implementing `read_file` for other operations. Writes and append
  remain separate. Both `>>` and `tee -a` delegate to `append_file`.
