//! Single-threaded polling of the kit's tasks. (Requests that need no kit
//! messages run on `artemis_test::block_on` instead.)

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};

use crate::execute::Execution;

struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

enum TaskState {
    Active {
        future: Pin<Box<dyn Future<Output = ()>>>,
        woken: Arc<Flag>,
    },
    Completed,
}

pub(crate) struct Task {
    exec: Arc<Execution>,
    state: TaskState,
}

impl Task {
    pub(crate) fn new(exec: Arc<Execution>, future: Pin<Box<dyn Future<Output = ()>>>) -> Self {
        Self {
            exec,
            state: TaskState::Active {
                future,
                woken: Arc::new(Flag(AtomicBool::new(true))),
            },
        }
    }

    pub(crate) fn exec(&self) -> &Arc<Execution> {
        &self.exec
    }
}

pub(crate) type Tasks = BTreeMap<String, Task>;

/// Poll every woken task until none is: each unfinished execution is then
/// parked on a channel only the kit can complete.
pub(crate) fn run_until_stalled(tasks: &mut Tasks) {
    loop {
        let mut progressed = false;
        for task in tasks.values_mut() {
            let ready = match &mut task.state {
                TaskState::Active { future, woken } => {
                    if !woken.0.swap(false, Ordering::SeqCst) {
                        continue;
                    }
                    progressed = true;
                    let waker = Waker::from(Arc::clone(woken));
                    future
                        .as_mut()
                        .poll(&mut Context::from_waker(&waker))
                        .is_ready()
                }
                TaskState::Completed => continue,
            };
            if ready {
                task.state = TaskState::Completed;
            }
        }
        if !progressed {
            return;
        }
    }
}
