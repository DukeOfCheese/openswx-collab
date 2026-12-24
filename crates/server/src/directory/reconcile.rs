//! Organisations whose making stopped half way: the directory has them, marked `creating`, and
//! their region may not. The job `directory.reconcile` looks at its region's own.

use std::time::Duration;

use crate::jobs::JobLease;
use crate::state::AppState;

/// The job.
pub const JOB: &str = "directory.reconcile";
/// How often it runs.
pub(crate) const EVERY: Duration = Duration::from_secs(60);
/// How long an organisation may stay `creating`, in seconds, before it is looked at: far longer
/// than the request that makes it can run.
pub const CREATING_MAX_AGE: f64 = 600.0;
/// How many are read at a time.
const BATCH: i64 = 100;

/// Removes from the directory each organisation of this region that has been `creating` for over
/// [`CREATING_MAX_AGE`] and that the region does not have, and marks `active` each it has.
/// Answers how many it settled. Nothing with one database.
///
/// Its writes are the directory's, which a region's job lease cannot fence; each takes effect only
/// while the organisation is still `creating`, so two runs at once do what one does.
///
/// # Errors
///
/// Either database's.
pub async fn reconcile(state: &AppState, _lease: &JobLease) -> anyhow::Result<u64> {
    let Some(directory) = &state.directory else {
        return Ok(0);
    };
    let before = state.clock.now() - CREATING_MAX_AGE;
    let mut after = String::new();
    let mut settled = 0;
    loop {
        let orgs = state
            .accounts
            .creating_orgs(directory.region(), before, &after, BATCH)
            .await?;
        for org in &orgs {
            let made = state.store.org_by_id(org).await?.is_some();
            let mut tx = state.accounts.begin_accounts().await?;
            if made {
                tx.activate_org(org).await?;
            } else {
                tx.forget_creating_org(org).await?;
                tracing::info!(org = %org, "an organisation whose making had stopped was removed");
            }
            tx.commit().await?;
            settled += 1;
        }
        match orgs.last() {
            Some(last) if i64::try_from(orgs.len())? == BATCH => after.clone_from(last),
            _ => return Ok(settled),
        }
    }
}
