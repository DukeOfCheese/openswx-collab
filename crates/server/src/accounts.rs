//! Account administration: disabling and enabling an account, shared by the route
//! (`PUT /api/admin/users/{id}/disabled`) and the command line (`disable-account`,
//! `enable-account`).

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
/// # Errors
///
/// The outer error is the database's; the inner one is the refusal.
pub async fn set_disabled(
    tx: &mut dyn AccountTx,
    user: &str,
    disabled: bool,
    by: Option<&str>,
) -> anyhow::Result<Result<bool, AccountRefusal>> {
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
    if disabled {
        tx.delete_user_sessions(user).await?;
    }
    Ok(Ok(changed))
}
