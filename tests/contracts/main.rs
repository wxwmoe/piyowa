mod captures;
mod endpoints;
mod forwarding;
mod inbox;
mod moderation;
mod peer;
mod public;
mod support;
mod upgrade;

use anyhow::Result;
use piyowa::model::Backend;
use support::with_database;

#[tokio::test]
async fn discovery_and_content_negotiation() -> Result<()> {
    with_database(Backend::Sqlite, public::discovery).await
}

#[tokio::test]
async fn outbox_pages_with_tied_timestamps() -> Result<()> {
    with_database(Backend::Sqlite, public::pagination).await
}

#[tokio::test]
async fn signed_replay_after_group_withdrawal() -> Result<()> {
    with_database(Backend::Sqlite, inbox::withdrawal).await
}

#[tokio::test]
async fn edit_order_and_private_quota_notice() -> Result<()> {
    with_database(Backend::Sqlite, inbox::edits_and_notices).await
}

#[tokio::test]
async fn submissions_from_four_servers() -> Result<()> {
    with_database(Backend::Sqlite, captures::submissions).await
}

#[tokio::test]
async fn group_bans_and_csv_round_trip() -> Result<()> {
    with_database(Backend::Sqlite, moderation::group_bans).await
}

#[tokio::test]
async fn stopped_inbox_keeps_local_announces() -> Result<()> {
    with_database(Backend::Sqlite, inbox::stopped_delivery).await
}
#[tokio::test]
async fn deleted_posts_stay_deleted_across_delivery_order() -> Result<()> {
    with_database(Backend::Sqlite, inbox::out_of_order_delete).await
}
#[tokio::test]
async fn forwarded_delete_can_resolve_an_uncached_author() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::first_delete).await
}
#[tokio::test]
async fn relay_cache_cleanup_preserves_a_verified_forwarded_delete() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::relay_cleanup).await
}
#[tokio::test]
async fn author_cache_cleanup_retries_a_submission_or_follow() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::author_cleanup).await
}
#[tokio::test]
async fn signed_account_closure_recovers_after_key_rotation() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::closing_keys).await
}
#[tokio::test]
async fn banned_authors_can_rotate_keys_and_retract_existing_posts() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::banned_rotation).await
}
#[tokio::test]
async fn concurrent_profile_fetch_preserves_verified_key_rotation() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::concurrent_rotation).await
}
#[tokio::test]
async fn republished_signing_keys_require_fresh_owner_evidence() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::returning_key).await
}
#[tokio::test]
async fn signed_closure_after_cache_eviction_fences_an_active_lookup() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::evicted_close).await
}
#[tokio::test]
async fn undo_reaches_an_inbox_with_an_announce_in_flight() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::in_flight).await
}
#[tokio::test]
async fn account_removal_retracts_all_group_announces() -> Result<()> {
    with_database(Backend::Sqlite, inbox::account_removal).await
}
#[tokio::test]
async fn late_profile_response_cannot_restore_a_closed_account() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::late_refresh).await
}
#[tokio::test]
async fn closing_an_account_fences_its_pending_first_lookups() -> Result<()> {
    with_database(Backend::Sqlite, forwarding::overlapping_discovery).await
}
#[tokio::test]
async fn mixed_group_submission_preserves_announces_and_notices() -> Result<()> {
    with_database(Backend::Sqlite, inbox::mixed_recipients).await
}
#[tokio::test]
async fn user_cleanup_keeps_a_newly_referenced_author() -> Result<()> {
    with_database(Backend::Sqlite, moderation::cleanup_during_submission).await
}
#[tokio::test]
async fn expired_notices_revoke_each_authors_private_copy() -> Result<()> {
    with_database(Backend::Sqlite, inbox::notice_expiry).await
}
#[tokio::test]
async fn follow_and_ban_share_a_consistent_scope() -> Result<()> {
    with_database(Backend::Sqlite, moderation::follow_during_ban).await
}
#[tokio::test]
async fn equivalent_inboxes_share_delivery_state() -> Result<()> {
    with_database(Backend::Sqlite, endpoints::endpoint_identity).await
}

async fn backend_contracts(backend: Backend) -> Result<()> {
    with_database(backend, public::discovery).await?;
    with_database(backend, public::pagination).await?;
    with_database(backend, inbox::withdrawal).await?;
    with_database(backend, inbox::edits_and_notices).await?;
    with_database(backend, moderation::group_bans).await?;
    with_database(backend, moderation::follow_during_ban).await?;
    with_database(backend, inbox::stopped_delivery).await?;
    with_database(backend, inbox::out_of_order_delete).await?;
    with_database(backend, forwarding::first_delete).await?;
    with_database(backend, forwarding::relay_cleanup).await?;
    with_database(backend, forwarding::author_cleanup).await?;
    with_database(backend, forwarding::closing_keys).await?;
    with_database(backend, forwarding::banned_rotation).await?;
    with_database(backend, forwarding::concurrent_rotation).await?;
    with_database(backend, forwarding::returning_key).await?;
    with_database(backend, forwarding::evicted_close).await?;
    with_database(backend, forwarding::in_flight).await?;
    with_database(backend, inbox::account_removal).await?;
    with_database(backend, forwarding::late_refresh).await?;
    with_database(backend, forwarding::overlapping_discovery).await?;
    with_database(backend, inbox::mixed_recipients).await?;
    with_database(backend, moderation::cleanup_during_submission).await?;
    with_database(backend, inbox::notice_expiry).await?;
    with_database(backend, endpoints::endpoint_identity).await?;
    with_database(backend, captures::submissions).await
}

#[tokio::test]
#[ignore = "requires PIYOWA_TEST_POSTGRES_CONFIG"]
async fn postgres_contracts() -> Result<()> {
    backend_contracts(Backend::Postgres).await
}

#[tokio::test]
#[ignore = "requires PIYOWA_TEST_MYSQL_CONFIG"]
async fn mysql_contracts() -> Result<()> {
    backend_contracts(Backend::Mysql).await?;
    with_database(Backend::Mysql, endpoints::relay_storage).await
}

#[tokio::test]
#[ignore = "requires PIYOWA_TEST_MYSQL_CONFIG"]
async fn mysql_wxwclub_upgrade() -> Result<()> {
    for interrupted in [false, true] {
        with_database(Backend::Mysql, move |site| {
            upgrade::legacy_activity(site, interrupted)
        })
        .await?;
    }
    with_database(Backend::Mysql, upgrade::invalid_activity_columns).await?;
    for version in [7, 8] {
        for populated in [false, true] {
            with_database(Backend::Mysql, move |site| {
                upgrade::takeover(site, version, populated)
            })
            .await?;
        }
    }
    with_database(Backend::Mysql, upgrade::resume).await
}
