//! Notification membership is durable and independent of cabinet access.
//! Only a newly registered review creates notification jobs.
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

/// Silent mode is distinct from pausing the delivery worker. During silence
/// there are no notification recipients, but cabinet access is unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Enabled,
    Paused,
    Silent,
}

impl Mode {
    // Missing option preserves the previous NOTIFY_ENABLED behavior.
    // Reject a mistyped explicit option rather than silently sending messages.
    pub fn from_flags(enabled: bool, silent: Option<&str>) -> anyhow::Result<Self> {
        match silent.map(str::trim) {
            Some("YES") => Ok(Self::Silent),
            None | Some("NO") => Ok(if enabled { Self::Enabled } else { Self::Paused }),
            Some(_) => anyhow::bail!("NOTIFY_SILENT_MODE must be YES or NO"),
        }
    }

    pub fn sends(self) -> bool { self == Self::Enabled }

    pub fn label(self) -> &'static str {
        match self {
            Self::Enabled => "ENABLED",
            Self::Paused => "PAUSED",
            Self::Silent => "SILENT",
        }
    }

    fn recipients<'a>(self, access_ids: &'a [i64]) -> &'a [i64] {
        if self == Self::Silent { &[] } else { access_ids }
    }
}

/// Run at startup, before starting the broker or delivery worker. Silent
/// mode deactivates the notification roster durably, not the access list.
/// On leaving silence, sync_users creates fresh activation cutoffs. Historical
/// PENDING rows remain auditable but never become eligible again.
pub async fn sync_mode(db: &PgPool, access_ids: &[i64], mode: Mode) -> Result<(), sqlx::Error> {
    sync_users(db, mode.recipients(access_ids)).await
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notification_silent_mode_flags() {
        let ids = [296, 336];
        for enabled in [false, true] {
            let silent = Mode::from_flags(enabled, Some("YES")).unwrap();
            assert_eq!(silent, Mode::Silent);
            assert!(!silent.sends());
            assert!(silent.recipients(&ids).is_empty());
        }
        for (enabled, expected) in [(true, Mode::Enabled), (false, Mode::Paused)] {
            for setting in [None, Some("NO")] {
                let mode = Mode::from_flags(enabled, setting).unwrap();
                assert_eq!(mode, expected);
                assert_eq!(mode.sends(), enabled);
                assert_eq!(mode.recipients(&ids), &ids);
            }
        }
        for typo in ["", "YSE", "true", "1"] {
            assert!(Mode::from_flags(true, Some(typo)).is_err());
        }
        // The helper never edits the list used for authorization.
        assert_eq!(ids, [296, 336]);
    }
}
