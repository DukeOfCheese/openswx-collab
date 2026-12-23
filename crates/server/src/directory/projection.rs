//! A region's copies of accounts: `users` rows of those who gained something there, which its
//! foreign keys refer to and its lists take names and addresses from. A copy holds no password,
//! and says nothing of being a server admin or of the address being confirmed.

use crate::directory::index::{IndexChange, index};
use crate::state::AppState;
use crate::store::{Tx, User};

/// Copies `account`, as just read from the directory, into the region in `tx` and records that the
/// region keeps a copy of it ([`IndexChange::AccountRegion`]); nothing with one database. A copy
/// that has been emptied stays so.
///
/// Call it before anything in `tx` asks whether the account is there
/// (`still_there` in [`crate::routes`]).
///
/// # Errors
///
/// The database's.
pub async fn project(state: &AppState, tx: &mut dyn Tx, account: &User) -> anyhow::Result<()> {
    if state.directory.is_none() {
        return Ok(());
    }
    // The address may still be on the copy of an account that was deleted since, which the
    // region has not emptied yet; an address is on one account of the directory at a time.
    tx.free_address_of_other_copies(&account.id, &account.email)
        .await?;
    tx.put_user_copy(account).await?;
    let copied = IndexChange::AccountRegion {
        user: account.id.clone(),
    };
    index(state, tx, &copied).await
}
