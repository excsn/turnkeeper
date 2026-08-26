//! tests/history_archive_drops_exec_fn.rs
//! Archiving a job must release its `exec_fn`; history retains metadata only.

mod common;

use crate::common::{build_scheduler, setup_tracing};
use chrono::{Duration as ChronoDuration, Utc};
use std::sync::{
  Arc,
  atomic::{AtomicBool, Ordering},
};
use std::time::Duration as StdDuration;
use turnkeeper::{job::TKJobRequest, scheduler::PriorityQueueType};

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
  fn drop(&mut self) {
    self.0.store(true, Ordering::SeqCst);
  }
}

#[tokio::test]
async fn completed_job_archive_releases_captured_state() {
  setup_tracing();
  let scheduler = build_scheduler(1, PriorityQueueType::BinaryHeap).unwrap();

  let dropped = Arc::new(AtomicBool::new(false));
  let executed = Arc::new(AtomicBool::new(false));

  let captured = DropFlag(dropped.clone());
  let exec_flag = executed.clone();
  let exec_fn = move || {
    let _held = &captured;
    let flag = exec_flag.clone();
    Box::pin(async move {
      flag.store(true, Ordering::SeqCst);
      true
    }) as std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>
  };

  let run_time = Utc::now() + ChronoDuration::milliseconds(100);
  let job_id = scheduler
    .add_job_async(TKJobRequest::from_once("Archive Drop", run_time, 0), exec_fn)
    .await
    .expect("Failed to add job");

  tokio::time::sleep(StdDuration::from_millis(800)).await;
  assert!(executed.load(Ordering::SeqCst), "Job should have executed");

  let details = scheduler
    .get_job_details(job_id)
    .await
    .expect("Archived job should still be queryable");
  assert_eq!(details.id, job_id);

  assert!(
    dropped.load(Ordering::SeqCst),
    "Archiving a completed job must drop the exec_fn and everything it captured"
  );

  scheduler.shutdown_graceful(None).await.unwrap();
}

#[tokio::test]
async fn deleted_job_archive_releases_captured_state() {
  setup_tracing();
  let scheduler = build_scheduler(1, PriorityQueueType::HandleBased).unwrap();

  let dropped = Arc::new(AtomicBool::new(false));
  let captured = DropFlag(dropped.clone());
  let exec_fn = move || {
    let _held = &captured;
    Box::pin(async { true }) as std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>
  };

  let request = TKJobRequest::from_interval("Delete Drop", StdDuration::from_secs(3600), 0);
  let job_id = scheduler
    .add_job_async(request, exec_fn)
    .await
    .expect("Failed to add job");

  tokio::time::sleep(StdDuration::from_millis(200)).await;
  assert!(
    !dropped.load(Ordering::SeqCst),
    "Active job must keep its exec_fn"
  );

  scheduler.delete_job(job_id).await.expect("Delete failed");
  tokio::time::sleep(StdDuration::from_millis(300)).await;

  let details = scheduler
    .get_job_details(job_id)
    .await
    .expect("Deleted job should still be queryable in history");
  assert_eq!(details.id, job_id);

  assert!(
    dropped.load(Ordering::SeqCst),
    "delete_job must drop the exec_fn and everything it captured"
  );

  scheduler.shutdown_graceful(None).await.unwrap();
}
