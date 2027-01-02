// Copyright 2023 Lance Developers.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use futures::Future;
use pyo3::{
    exceptions::{PyRuntimeError, PyTimeoutError, PyValueError},
    PyResult, Python,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::Notify;

pub(crate) const QUERY_TIMEOUT_MESSAGE: &str = "Query timeout exceeded";
pub(crate) const QUERY_CANCELLED_MESSAGE: &str = "Query cancelled";

/// A forked child inherits the runtime but none of its worker threads, so a query there would
/// wait forever on work no thread runs.
pub(crate) const FORKED_MESSAGE: &str = "lance_csr ran in this process before it forked, so it \
    can't run in the child: start workers with the 'spawn' or 'forkserver' method, or create \
    engines only in the workers";

/// One absolute deadline shared by planning, execution and all streamed reads.
#[derive(Clone, Copy)]
pub(crate) struct QueryDeadline(Option<tokio::time::Instant>);

impl QueryDeadline {
    pub(crate) fn new(timeout: Option<f64>) -> PyResult<Self> {
        let Some(seconds) = timeout else {
            return Ok(Self(None));
        };
        let duration = Duration::try_from_secs_f64(seconds).map_err(|_| {
            PyValueError::new_err("timeout must be a finite nonnegative number of seconds")
        })?;
        let instant = tokio::time::Instant::now()
            .checked_add(duration)
            .ok_or_else(|| PyValueError::new_err("timeout exceeds the supported deadline range"))?;
        Ok(Self(Some(instant)))
    }

    pub(crate) fn instant(self) -> Option<tokio::time::Instant> {
        self.0
    }

    pub(crate) fn is_expired(self) -> bool {
        self.0
            .is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
    }

    pub(crate) fn check(self) -> PyResult<()> {
        if self.is_expired() {
            Err(PyTimeoutError::new_err(QUERY_TIMEOUT_MESSAGE))
        } else {
            Ok(())
        }
    }

    pub(crate) async fn expired(self) {
        match self.0 {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending::<()>().await,
        }
    }
}

struct CancelState {
    cancelled: AtomicBool,
    notify: Notify,
}

/// Thread-safe cooperative cancellation signal shared between a caller thread and a stream.
///
/// Calling [`cancel`](Self::cancel) only sets the flag and wakes pending waiters; it never
/// closes or touches the owning reader from another thread.
#[derive(Clone)]
pub(crate) struct CancelHandle(Arc<CancelState>);

impl CancelHandle {
    pub(crate) fn new() -> Self {
        Self(Arc::new(CancelState {
            cancelled: AtomicBool::new(false),
            notify: Notify::new(),
        }))
    }

    /// Signal cancellation. Safe to call repeatedly from any thread.
    pub(crate) fn cancel(&self) {
        if !self.0.cancelled.swap(true, Ordering::AcqRel) {
            self.0.notify.notify_waiters();
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.0.cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn check(&self) -> PyResult<()> {
        if self.is_cancelled() {
            Err(PyRuntimeError::new_err(QUERY_CANCELLED_MESSAGE))
        } else {
            Ok(())
        }
    }

    /// Wait until [`cancel`](Self::cancel) is called. Safe against missed wakeups.
    pub(crate) async fn cancelled(&self) {
        let notified = self.0.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}

pub(crate) async fn wait_cancelled(cancel: Option<&CancelHandle>) {
    match cancel {
        Some(handle) => handle.cancelled().await,
        None => std::future::pending::<()>().await,
    }
}

pub const SIGNAL_CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);

/// A wrapper around tokio runtime.
///
/// This is used to spawn tasks in the background and wait synchronously for them
/// to complete. This is important for cases where we want to avoid nested
/// block_on() calls.
///
/// The methods also make sure that the GIL is released before spawning the task.
pub struct BackgroundExecutor {
    pub runtime: tokio::runtime::Runtime,
    /// The process that built `runtime`.
    pid: u32,
}

impl BackgroundExecutor {
    /// Creates a tokio runtime and spawns a thread to run it.
    pub fn new() -> Self {
        // Create a new Runtime to run tasks
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("lance_background_thread")
            .build()
            .expect("Creating Tokio runtime");

        Self {
            runtime,
            pid: std::process::id(),
        }
    }

    /// Whether this is a forked child of the process that built the runtime.
    pub(crate) fn forked(&self) -> bool {
        std::process::id() != self.pid
    }

    /// Block on a future and wait for it to complete.
    ///
    /// This helper method also frees the GIL before blocking.
    ///
    /// This method is NOT safe to use with inputs that may reference a Rust async
    /// runtime. If the future references an async runtime, it will panic on an
    /// error: "Cannot start a runtime from within a runtime."
    pub fn block_on<F: Future + Send>(
        &self,
        py: Option<Python<'_>>,
        future: F,
    ) -> PyResult<F::Output>
    where
        F::Output: Send,
    {
        self.block_on_until(py, QueryDeadline(None), future)
    }

    /// Apply a query deadline without changing unrelated executor callers.
    pub(crate) fn block_on_until<F: Future + Send>(
        &self,
        py: Option<Python<'_>>,
        deadline: QueryDeadline,
        future: F,
    ) -> PyResult<F::Output>
    where
        F::Output: Send,
    {
        self.block_on_until_or_cancel(py, deadline, None, future)
    }

    /// Apply a query deadline and an optional cooperative cancellation handle.
    pub(crate) fn block_on_until_or_cancel<F: Future + Send>(
        &self,
        py: Option<Python<'_>>,
        deadline: QueryDeadline,
        cancel: Option<CancelHandle>,
        future: F,
    ) -> PyResult<F::Output>
    where
        F::Output: Send,
    {
        if self.forked() {
            return Err(PyRuntimeError::new_err(FORKED_MESSAGE));
        }
        deadline.check()?;
        if let Some(handle) = cancel.as_ref() {
            handle.check()?;
        }
        let future = lance_csr::query::with_execution_deadline(deadline.instant(), future);
        let future = Self::result_or_interrupt(future, deadline, cancel);
        if let Some(py) = py {
            py.detach(move || self.runtime.block_on(future))
        } else {
            // Python::attach is a no-op if the GIL is already held by the thread.
            Python::attach(|py| py.detach(|| self.runtime.block_on(future)))
        }
    }

    async fn result_or_interrupt<F>(
        future: F,
        deadline: QueryDeadline,
        cancel: Option<CancelHandle>,
    ) -> PyResult<F::Output>
    where
        F: Future + Send,
        F::Output: Send,
    {
        let interrupt_future = async {
            loop {
                // Check for keyboard interrupts
                match Python::attach(|py| py.check_signals()) {
                    Ok(_) => {
                        // Wait for 100ms before checking signals again
                        tokio::time::sleep(SIGNAL_CHECK_INTERVAL).await;
                    }
                    Err(err) => return Err(err),
                }
            }
        };

        tokio::select! {
            biased;
            _ = deadline.expired() => Err(PyTimeoutError::new_err(QUERY_TIMEOUT_MESSAGE)),
            _ = wait_cancelled(cancel.as_ref()) => Err(PyRuntimeError::new_err(QUERY_CANCELLED_MESSAGE)),
            result = future => {
                deadline.check()?;
                if let Some(handle) = cancel.as_ref() {
                    handle.check()?;
                }
                Ok(result)
            }
            err = interrupt_future => err,
        }
    }
}
