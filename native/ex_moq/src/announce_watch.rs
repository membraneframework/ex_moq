use hang::moq_net::announce::Kind;
use rustler::{LocalPid, OwnedEnv};
use tokio::task::AbortHandle;

use crate::messages::{self, PidDead, Token};
use crate::runtime;

/// A task that reports the announces of a session's subscribe origin to a pid.
pub(crate) struct Handle {
    task: AbortHandle,
}

impl Handle {
    pub(crate) fn close(&self) {
        self.task.abort();
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Watches every broadcast announced to the session, relative to its connect path.
///
/// The cursor replays the live routes first. It ends when the session's
/// subscribe origin goes away or when `pid` is dead.
pub(crate) fn spawn(session: &crate::session::Handle, token: Token, pid: LocalPid) -> Handle {
    let origin = session.subscribe.consume();

    let task = runtime().spawn(async move {
        let mut env = OwnedEnv::new();
        let mut announced = origin.announced();

        while let Some(update) = announced.next().await {
            if report(&mut env, pid, token, update.kind, update.prefix.as_ref()).is_err() {
                return;
            }
        }
    });

    Handle {
        task: task.abort_handle(),
    }
}

fn report(
    env: &mut OwnedEnv,
    pid: LocalPid,
    token: Token,
    kind: Kind,
    path: &str,
) -> Result<(), PidDead> {
    match kind {
        Kind::Announced => messages::send_announced(env, pid, token, path),
        Kind::Retracted => messages::send_unannounced(env, pid, token, path),
        Kind::Updated => Ok(()),
    }
}
