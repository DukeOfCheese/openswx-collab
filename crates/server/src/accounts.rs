//! Account administration: disabling and enabling an account, shared by the route
//! (`PUT /api/admin/users/{id}/disabled`) and the command line (`disable-account`,
//! `enable-account`).

use crate::directory::events::DirectoryEvent;
use crate::directory::tail::DISABLED_REASON;
use crate::room::close::SIGN_IN;
use crate::store::AccountTx;

/// Why an account could not be disabled or enabled.
#[derive(Debug, thiserror::Error)]
pub enum AccountRefusal {
    /// There is no such account (or it was deleted).
    #[error("no such account")]
    NoSuchAccount,
    /// An admin may not disable their own account.
    #[error("you cannot disable your own account")]
    Yourself,
    /// The account is the only active server admin.
    #[error("the last server admin cannot be disabled")]
    LastAdmin,
}

/// Disables (`disabled`) or enables the account `user` inside `tx`, which the caller commits.
/// `by` is the account that asks (`None` on the command line).
///
/// Locks in the order of [`crate::store`]: the accounts, then the user. Disabling refuses
/// `by == Some(user)` and the last active server admin, and ends every session of the account.
/// Answers whether anything changed (an account that already was as asked is left alone).
///
/// **It tells no region of a split server.** The sessions it ends are deleted and not returned,
/// so their open connections to the other regions stay until the sessions' next check. The
/// server's own route and command use a form that returns them and write the directory's events.
///
/// # Errors
///
/// The outer error is the database's; the inner one is the refusal.
pub async fn set_disabled(
    tx: &mut dyn AccountTx,
    user: &str,
    disabled: bool,
    by: Option<&str>,
) -> anyhow::Result<Result<bool, AccountRefusal>> {
    let done = set_disabled_ending(tx, user, disabled, by).await?;
    Ok(done.map(|done| done.changed))
}

/// What a split server's regions are told of [`set_disabled_ending`]: the sessions that ended,
/// and that the account changed (also when it was already disabled: asked again, its connections
/// close again).
pub(crate) fn disabling_events(
    user: &str,
    disabled: bool,
    done: &Disabling,
) -> Vec<DirectoryEvent> {
    let mut events = DirectoryEvent::sessions_ended(&done.ended, SIGN_IN, DISABLED_REASON);
    if disabled || done.changed {
        events.push(DirectoryEvent::UserChanged {
            user: user.to_owned(),
        });
    }
    events
}

/// What [`set_disabled_ending`] did.
pub(crate) struct Disabling {
    pub(crate) changed: bool,
    /// The token hashes of the sessions it ended.
    pub(crate) ended: Vec<String>,
}

/// [`set_disabled`], saying which sessions it ended.
pub(crate) async fn set_disabled_ending(
    tx: &mut dyn AccountTx,
    user: &str,
    disabled: bool,
    by: Option<&str>,
) -> anyhow::Result<Result<Disabling, AccountRefusal>> {
    if disabled && by == Some(user) {
        return Ok(Err(AccountRefusal::Yourself));
    }
    tx.lock_accounts().await?;
    if !tx.lock_user(user).await? {
        return Ok(Err(AccountRefusal::NoSuchAccount));
    }
    let Some(account) = tx
        .user_by_id(user)
        .await?
        .filter(|u| u.deleted_at.is_none())
    else {
        return Ok(Err(AccountRefusal::NoSuchAccount));
    };
    if disabled
        && !account.disabled
        && account.is_server_admin
        && tx.active_admin_count().await? <= 1
    {
        return Ok(Err(AccountRefusal::LastAdmin));
    }
    let changed = account.disabled != disabled;
    if changed {
        tx.set_user_disabled(user, disabled).await?;
    }
    let ended = if disabled {
        tx.delete_user_sessions(user).await?
    } else {
        Vec::new()
    };
    Ok(Ok(Disabling { changed, ended }))
}
