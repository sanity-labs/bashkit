//! Common cursor for seekable VFS operands. Only the open operation may
//! decline. A short read advances this same view, never reopens the path.
use crate::{ExecutionBudget, ReadHandle, Result, limits::BudgetedBytes};
use std::{io, path::Path};

pub(super) const BLOCK: usize = 64 * 1024;

/// Keep the two input paths under the same operand error handling. Only
/// an explicit decline permits a whole-file read, never a failed open.
pub(super) enum Operand {
    Seekable(Reader),
    Buffered(Vec<u8>),
}

impl Operand {
    pub(super) async fn open(ctx: &super::Context<'_>, path: &Path) -> Result<Self> {
        match Reader::open(ctx, path).await? {
            Some(reader) => Ok(Self::Seekable(reader)),
            None => ctx.fs.read_file(path).await.map(Self::Buffered),
        }
    }

    pub(super) async fn stream(self) -> Result<crate::StreamData> {
        match self {
            Self::Seekable(reader) => reader.stream().await,
            Self::Buffered(bytes) => Ok(bytes.into()),
        }
    }
}

/// Commands may continue with the next operand after a file error.
/// Cancellation and execution limits must still stop the entire command.
pub(super) fn operand_reason(err: crate::Error) -> Result<String> {
    match err {
        crate::Error::ResourceLimit(_) | crate::Error::Cancelled => Err(err),
        _ => Ok(crate::error::io_error_reason(&err)),
    }
}

pub(crate) struct Reader {
    handle: Box<dyn ReadHandle>,
    pub(super) budget: Option<ExecutionBudget>,
    pub(super) pos: u64,
    pub(super) size: u64,
    buf: Vec<u8>,
    storage: Option<crate::limits::ExecutionBudgetLease>,
    pub(super) work_stride: usize,
}

impl Reader {
    pub(crate) fn new(handle: Box<dyn ReadHandle>, budget: Option<ExecutionBudget>) -> Self {
        Self {
            size: handle.size(),
            handle,
            budget,
            pos: 0,
            buf: Vec::new(),
            storage: None,
            work_stride: 1024,
        }
    }

    pub(super) fn text(&self) -> bool {
        self.handle.is_text()
    }

    pub(super) async fn open(ctx: &super::Context<'_>, path: &Path) -> Result<Option<Self>> {
        let handle = ctx.fs.open_read(path).await?;
        Ok(handle.map(|h| Self::new(h, ctx.shell.as_ref().map(|s| s.execution_budget.clone()))))
    }

    /// Clamp before allocating or touching storage. A caller that needs
    /// another byte after spending the allowance poisons the request.
    pub(super) fn allowance(&self, want: u64) -> Result<usize> {
        let mut n = want.min(BLOCK as u64);
        if let Some(b) = &self.budget {
            b.check()?;
            let left = b.remaining_input();
            if n > 0 && left == 0 {
                b.consume_input(1)?;
            }
            n = n.min(left);
        }
        Ok(n as usize)
    }

    pub(super) async fn next(&mut self, max: usize) -> Result<&[u8]> {
        let n = self.allowance((self.size - self.pos).min(max as u64))?;
        if n == 0 {
            return Ok(&[]);
        }
        if self.buf.len() < n {
            self.buf = Vec::new();
            self.storage = None;
            self.storage = self.budget.as_ref().map(|b| b.lease_bytes(n)).transpose()?;
            self.buf.resize(n, 0);
        }
        let read = self.handle.read_at(self.pos, &mut self.buf[..n]);
        let got = match &self.budget {
            Some(b) => b.run(read).await??,
            None => read.await?,
        };
        if got == 0 || got > n {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "invalid segmented file read",
            )
            .into());
        }
        if let Some(b) = &self.budget {
            b.consume_input(got)?;
            b.consume_work(1 + got.div_ceil(self.work_stride) as u64)?;
        }
        self.pos += got as u64;
        Ok(&self.buf[..got])
    }

    pub(crate) async fn stream(self) -> Result<crate::StreamData> {
        let budget = self.budget.clone();
        let bytes = self.collect().await?;
        if let Some(b) = budget {
            let (data, storage) = crate::StreamData::from_budgeted_bytes(bytes, &b)?;
            Ok(data.with_storage(storage))
        } else {
            Ok(bytes.into_parts().0.into())
        }
    }

    /// Materialize a mode that needs global access, with admission before
    /// allocation. No switch to a second, potentially newer file version.
    pub(super) async fn collect(mut self) -> Result<BudgetedBytes> {
        if let Some(b) = &self.budget
            && self.size > b.remaining_input()
        {
            b.consume_input(usize::try_from(self.size).unwrap_or(usize::MAX))?;
        }
        let size =
            isize::try_from(self.size).map_err(|_| io::Error::other("file too large"))? as usize;
        let mut out = BudgetedBytes::try_with_capacity(self.budget.as_ref(), size)?;
        while self.pos < self.size {
            out.try_extend_from_slice(self.next(BLOCK).await?)?;
        }
        Ok(out)
    }
}

/// Keep buffered filter results bounded even when input is much larger.
pub(super) fn check_output(ctx: &super::Context<'_>, output: &[u8]) -> Result<()> {
    if output.len() > ctx.render_limit() {
        return Err(crate::limits::LimitExceeded::Memory("filter output too large".into()).into());
    }
    Ok(())
}
