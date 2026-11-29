//! The bounded wait for writers that race on one row: started together, observed blocked on the server, joined with a
//! deadline.

/// Bound and observe all competing tasks, including cleanup after a failure.
pub(crate) async fn finish_writers<T: Send + 'static>(tasks: &mut tokio::task::JoinSet<T>) -> Vec<T> {
    let result = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let mut results = Vec::new();
        while let Some(result) = tasks.join_next().await {
            results.push(result?);
        }
        Ok::<_, tokio::task::JoinError>(results)
    })
    .await;
    match result {
        Ok(Ok(results)) => results,
        other => {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
            match other {
                Ok(Err(error)) => panic!("writer failed: {error}"),
                _ => panic!("writers exceeded their deadline"),
            }
        }
    }
}

pub(crate) async fn wait_for_writers<T: Send + 'static>(
    pool: &sqlx::PgPool,
    fragment: &str,
    count: i64,
    tasks: &mut tokio::task::JoinSet<T>,
) {
    use futures::FutureExt;
    let result = std::panic::AssertUnwindSafe(super::support::wait_for_blocked_queries(pool, fragment, count))
        .catch_unwind()
        .await;
    if let Err(panic) = result {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
        std::panic::resume_unwind(panic);
    }
}
