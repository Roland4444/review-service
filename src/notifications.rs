//! Notification membership is durable and independent of cabinet access.
//! Only a newly registered review creates notification jobs.
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

/// Run before the AMQP consumer or notification worker starts. Retain the
/// original cutoff for unchanged users; reset it only on a fresh activation.
/// On the first migration all configured users start at the migration cutoff.
pub async fn sync_users(db: &PgPool, ids: &[i64]) -> Result<(), sqlx::Error> {
    let mut tx = db.begin().await?;
    sqlx::query("LOCK TABLE review_notification_users IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *tx).await?;
    sqlx::query("UPDATE review_notification_users SET active=false WHERE active AND NOT (user_id=ANY($1::bigint[]))")
        .bind(ids).execute(&mut *tx).await?;
    sqlx::query(
        "INSERT INTO review_notification_users(user_id,active,active_since)
         SELECT u.uid,true,clock_timestamp() FROM unnest($1::bigint[]) AS u(uid)
         ON CONFLICT(user_id) DO UPDATE SET active=true,active_since=EXCLUDED.active_since
         WHERE NOT review_notification_users.active")
        .bind(ids).execute(&mut *tx).await?;
    tx.commit().await
}

/// Called in the same transaction as the first successful INSERT of a review.
/// Never call this for a redelivered request or to backfill existing documents.
pub async fn enqueue_new_review(
    tx: &mut Transaction<'_, Postgres>,
    review_id: Uuid,
    ids: &[i64],
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO review_notifications(review_id,user_id)
         SELECT r.id,u.user_id FROM reviews r
         JOIN review_notification_users u ON u.active AND r.created_at>=u.active_since
         WHERE r.id=$1 AND r.state='OPEN' AND u.user_id=ANY($2::bigint[])
         ON CONFLICT(review_id,user_id) DO NOTHING")
        .bind(review_id).bind(ids).execute(&mut **tx).await?;
    Ok(())
}

/// Old pending rows remain in history but are excluded by the current
/// activation timestamp. This also suppresses stale jobs on reactivation.
pub async fn pending(db: &PgPool, ids: &[i64]) -> Result<Vec<(Uuid,i64)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT n.review_id,n.user_id FROM review_notifications n
         JOIN reviews r ON r.id=n.review_id
         JOIN review_notification_users u ON u.user_id=n.user_id AND u.active
         WHERE n.state='PENDING' AND n.next_at<=now() AND r.state='OPEN'
           AND r.created_at>=u.active_since AND n.user_id=ANY($1::bigint[])
         ORDER BY n.next_at,n.review_id,n.user_id LIMIT 20")
        .bind(ids).fetch_all(db).await
}
