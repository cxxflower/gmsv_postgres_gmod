use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::value::Value;

#[derive(Clone, Debug)]
pub enum TaskStatus {
    Pending,
    Ok(Value),
    Err(Value),
    Cancelled,
}

pub struct TaskState {
    pub status: TaskStatus,
    pub callback: Option<i32>,
    pub progress: Vec<Value>,
    pub cancel: Arc<AtomicBool>,
}

type Job = Box<dyn FnOnce(TaskContext) -> Result<Value, Value> + Send + 'static>;

#[derive(Clone)]
pub struct TaskContext {
    pub cancelled: Arc<AtomicBool>,
    pub task_id: u64,
}

impl TaskContext {
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }
    pub fn check_cancelled(&self) -> Result<(), Value> {
        if self.is_cancelled() {
            Err(crate::value::err_map("cancelled", Some("task"), "task cancelled"))
        } else {
            Ok(())
        }
    }
    pub fn push_progress(&self, v: Value) {
        if let Some(rt) = RUNTIME.get() {
            let mut states = rt.states.lock().unwrap();
            if let Some(s) = states.get_mut(&self.task_id) {
                s.progress.push(v);
            }
        }
    }
}

struct RuntimeInner {
    next_id: AtomicU64,
    tokio: Mutex<Option<tokio::runtime::Runtime>>,
    states: Mutex<BTreeMap<u64, TaskState>>,
    completions: Mutex<Vec<(u64, Result<Value, Value>)>>,
    shutdown: AtomicBool,
}

static RUNTIME: OnceLock<Arc<RuntimeInner>> = OnceLock::new();

fn inner() -> Arc<RuntimeInner> {
    RUNTIME
        .get_or_init(|| {
            let tokio = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .thread_name("gmsv-postgres-worker")
                .build()
                .expect("build tokio runtime");
            Arc::new(RuntimeInner {
                next_id: AtomicU64::new(1),
                tokio: Mutex::new(Some(tokio)),
                states: Mutex::new(BTreeMap::new()),
                completions: Mutex::new(Vec::new()),
                shutdown: AtomicBool::new(false),
            })
        })
        .clone()
}

pub fn submit<F, Fut>(callback: Option<i32>, job: F) -> u64
where
    F: FnOnce(TaskContext) -> Fut + Send + 'static,
    Fut: Future<Output = Result<Value, Value>> + Send + 'static,
{
    let rt = inner();
    let id = rt.next_id.fetch_add(1, Ordering::Relaxed);
    let cancel = Arc::new(AtomicBool::new(false));

    if rt.shutdown.load(Ordering::Relaxed) {
        cancel.store(true, Ordering::Relaxed);
        rt.states.lock().unwrap().insert(
            id,
            TaskState {
                status: TaskStatus::Cancelled,
                callback,
                progress: Vec::new(),
                cancel,
            },
        );
        let error = crate::value::err_map("cancelled", Some("task"), "runtime is shut down");
        rt.completions.lock().unwrap().push((id, Err(error)));
        return id;
    }

    rt.states.lock().unwrap().insert(
        id,
        TaskState {
            status: TaskStatus::Pending,
            callback,
            progress: Vec::new(),
            cancel: cancel.clone(),
        },
    );

    let rt2 = rt.clone();
    let future = async move {
        let ctx = TaskContext {
            cancelled: cancel,
            task_id: id,
        };
        let res = job(ctx).await;
        rt2.completions.lock().unwrap().push((id, res));
    };
    if let Some(tokio) = rt.tokio.lock().unwrap().as_ref() {
        tokio.spawn(future);
    }
    id
}

pub fn poll(id: u64) -> Option<TaskStatus> {
    let rt = inner();
    rt.states.lock().unwrap().get(&id).map(|s| s.status.clone())
}

pub fn take(id: u64) -> Option<TaskStatus> {
    let rt = inner();
    let mut states = rt.states.lock().unwrap();
    let is_terminal = matches!(
        states.get(&id).map(|s| &s.status),
        Some(TaskStatus::Ok(_) | TaskStatus::Err(_) | TaskStatus::Cancelled)
    );
    if is_terminal {
        states.remove(&id).map(|s| s.status)
    } else {
        states.get(&id).map(|s| s.status.clone())
    }
}

pub fn take_progress(id: u64) -> Vec<Value> {
    let rt = inner();
    let mut states = rt.states.lock().unwrap();
    if let Some(s) = states.get_mut(&id) {
        std::mem::take(&mut s.progress)
    } else {
        Vec::new()
    }
}

pub fn cancel(id: u64) -> bool {
    let rt = inner();
    let mut states = rt.states.lock().unwrap();
    if let Some(s) = states.get_mut(&id) {
        if matches!(s.status, TaskStatus::Pending) {
            s.cancel.store(true, Ordering::Relaxed);
            s.status = TaskStatus::Cancelled;
            crate::conn::cancel_task_query(id);
            return true;
        }
    }
    false
}

pub fn drain_completions() -> Vec<(u64, Result<Value, Value>, Option<i32>)> {
    let rt = inner();
    let completed: Vec<(u64, Result<Value, Value>)> = {
        let mut c = rt.completions.lock().unwrap();
        std::mem::take(&mut *c)
    };
    let mut out = Vec::new();
    let mut states = rt.states.lock().unwrap();
    for (id, res) in completed {
        let Some(state) = states.get_mut(&id) else {
            continue;
        };
        if matches!(state.status, TaskStatus::Cancelled) {
            let cb = state.callback.take();
            let cancelled = Err(crate::value::err_map("cancelled", Some("task"), "task cancelled"));
            if cb.is_some() {
                states.remove(&id);
            }
            out.push((id, cancelled, cb));
            continue;
        }
        state.status = match &res {
            Ok(v) => TaskStatus::Ok(v.clone()),
            Err(e) => TaskStatus::Err(e.clone()),
        };
        let cb = state.callback.take();
        if cb.is_some() {
            states.remove(&id);
        }
        out.push((id, res, cb));
    }
    out
}

pub fn remove_task(id: u64) -> Option<i32> {
    let rt = inner();
    rt.states.lock().unwrap().remove(&id).and_then(|s| s.callback)
}

pub fn spawn<Fut>(fut: Fut)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let rt = inner();
    if let Some(tokio) = rt.tokio.lock().unwrap().as_ref() {
        tokio.spawn(fut);
    }
}

pub fn shutdown() {
    let rt = inner();
    rt.shutdown.store(true, Ordering::Relaxed);

    let mut pending_ids = Vec::new();
    if let Ok(mut states) = rt.states.lock() {
        for (id, state) in states.iter_mut() {
            if matches!(state.status, TaskStatus::Pending) {
                state.cancel.store(true, Ordering::Relaxed);
                state.status = TaskStatus::Cancelled;
                pending_ids.push(*id);
            }
        }
    }

    for id in pending_ids {
        crate::conn::cancel_task_query(id);
    }

    let tokio = match rt.tokio.lock() {
        Ok(mut slot) => slot.take(),
        Err(_) => None,
    };
    if let Some(tokio) = tokio {
        tokio.shutdown_timeout(std::time::Duration::from_secs(5));
    }
    crate::conn::clear_task_cancels();

    // Results, progress, completions, and Lua callback refs are handed to
    // `drain_pending_callbacks_for_shutdown()` by the caller.
}

pub fn drain_pending_callbacks_for_shutdown() -> Vec<i32> {
    let Some(rt) = RUNTIME.get() else { return Vec::new(); };
    let mut refs = Vec::new();
    if let Ok(mut completions) = rt.completions.lock() {
        completions.clear();
    }
    if let Ok(mut states) = rt.states.lock() {
        for (_, state) in std::mem::take(&mut *states) {
            if let Some(cb) = state.callback {
                refs.push(cb);
            }
        }
    }
    refs
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    static TEST_LOCK: Mutex<()> = Mutex::new(());

    fn test_lock() -> std::sync::MutexGuard<'static, ()> {
        TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn wait_for_terminal(id: u64) {
        for _ in 0..400 {
            let _ = drain_completions();
            if !matches!(poll(id), Some(TaskStatus::Pending)) {
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        panic!("task {id} did not complete in time");
    }

    #[test]
    fn submit_and_take_removes_terminal_state() {
        let _guard = test_lock();
        let id = submit(None, |_ctx| async move { Ok(Value::Bool(true)) });
        wait_for_terminal(id);

        let first = take(id);
        assert!(matches!(first, Some(TaskStatus::Ok(Value::Bool(true)))));

        let second = take(id);
        assert!(matches!(second, None));
    }

    #[test]
    fn callback_task_state_is_removed_after_drain() {
        let _guard = test_lock();
        let id = submit(Some(123), |_ctx| async move { Ok(Value::Integer(7)) });

        let mut item = None;
        for _ in 0..400 {
            let mut drained = drain_completions();
            if let Some(pos) = drained.iter().position(|(task_id, _, _)| *task_id == id) {
                item = Some(drained.swap_remove(pos));
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }

        let item = item.expect("completion for task");
        match item {
            (_, Ok(Value::Integer(7)), Some(cb)) => assert_eq!(cb, 123),
            other => panic!("unexpected drained item: {other:?}"),
        }

        assert!(matches!(poll(id), None));
    }

    #[test]
    fn cancelled_task_is_taken_once() {
        let _guard = test_lock();
        let id = submit(None, |ctx| async move {
            while !ctx.is_cancelled() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            ctx.check_cancelled()?;
            Ok(Value::Nil)
        });

        assert!(cancel(id));
        let first = take(id);
        assert!(matches!(first, Some(TaskStatus::Cancelled)));
        let second = take(id);
        assert!(matches!(second, None));
    }

    #[test]
    fn progress_is_drained() {
        let _guard = test_lock();
        let id = submit(None, |ctx| async move {
            ctx.push_progress(Value::String("step".into()));
            Ok(Value::Bool(true))
        });
        wait_for_terminal(id);

        let progress = take_progress(id);
        assert!(matches!(progress.as_slice(), [Value::String(s)] if s == "step"));

        let progress2 = take_progress(id);
        assert!(progress2.is_empty());

        let _ = take(id);
    }
}
