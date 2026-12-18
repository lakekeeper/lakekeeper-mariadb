//! Task schedules through the catalog store, on every backend.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::Arc,
};

use chrono::{SubsecRound, Utc};
use lakekeeper::{
    ProjectId, WarehouseId,
    service::{
        ArcProjectId, CatalogStore, CatalogTaskOps, Transaction,
        tasks::{
            DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT, EnqueueOutcome, FailedAttempt, FailureKind,
            MaterializedTick, ProjectTaskScheduleState, RetryDecision, ScheduleTaskMetadata,
            TaskEntity, TaskId, TaskInput, TaskIntermediateStatus, TaskQueueName, TaskSchedule,
            TaskScheduleCondition, TaskScheduleFilter, TaskScheduleId,
            TaskScheduleIntervalOutOfRangeError, TaskScheduleKeyLengthError,
            TaskScheduleScopeNotFoundError, TaskScheduleUpsert, TriggerTaskScheduleError,
            UpsertTaskScheduleError, WarehouseTaskEntityId, default_retry_backoff,
        },
    },
};
use lakekeeper_integration_tests::{
    Backend, Conn, TestPool, advance_schedules, all_schedule_ids, assert_check_violation,
    assert_foreign_key_violation, delay_all_tasks_but, delete_task_schedule,
    delete_warehouse_task_schedules, derived_schedule_ids, failed_attempts,
    insert_schedule_row_error, insert_task_config, list_project_task_schedule_states,
    list_task_schedules, make_due_now, materialize_due_task_schedules, migrate, pick_task,
    record_failure, record_success, retry_delay, schedule_interval_seconds, scheduled_for,
    set_running, set_schedule_spec_version, setup_two_warehouses, setup_warehouse,
    task_ids_of_entity, tasks_parents_and_data, test_state, trigger_task_schedule,
    upsert_task_schedule, wait_for_a_lock_wait,
};
use uuid::Uuid;

fn queue() -> TaskQueueName {
    TaskQueueName::from(format!("test-schedule-{}", Uuid::now_v7()))
}

/// Start from no schedules: project creation in the test setup adds a cleanup schedule.
async fn clear_schedules(pool: &TestPool) {
    sqlx::query("DELETE FROM task_schedule")
        .execute(pool)
        .await
        .unwrap();
}

/// Moves every schedule one step closer to its ticks, as if `seconds` passed.
async fn advance(pool: &TestPool, seconds: i64) {
    advance_schedules(pool, seconds).await;
}

async fn upsert(
    pool: &TestPool,
    project_id: &ArcProjectId,
    warehouse_id: Option<WarehouseId>,
    queue_name: &TaskQueueName,
    key: &str,
    interval: chrono::Duration,
) -> TaskSchedule {
    let mut t = Conn::begin(pool).await;
    let schedule = upsert_task_schedule(
        &mut t,
        TaskScheduleUpsert::builder()
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .queue_name(queue_name.clone())
            .schedule_key(key)
            .interval(interval)
            .build(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    schedule
}

async fn materialize_ticks(pool: &TestPool) -> Vec<MaterializedTick> {
    let mut t = Conn::begin(pool).await;
    let ticks = materialize_due_task_schedules(&mut t, 1000).await.unwrap();
    t.commit().await.unwrap();
    ticks
}

async fn materialize(pool: &TestPool) -> BTreeMap<TaskScheduleId, TaskId> {
    materialize_ticks(pool)
        .await
        .into_iter()
        .map(|t| (t.schedule_id, t.task_id))
        .collect()
}

async fn get(pool: &TestPool, schedule: &TaskSchedule) -> TaskSchedule {
    let mut conn = Conn::new(pool);
    let mut found = list_task_schedules(
        &mut conn,
        &TaskScheduleFilter::builder()
            .project_id(schedule.project_id.clone())
            .warehouse_id(schedule.warehouse_id)
            .queue_name(Some(schedule.queue_name.clone()))
            .schedule_key(schedule.schedule_key.clone())
            .build(),
    )
    .await
    .unwrap();
    assert_eq!(found.len(), 1);
    found.pop().unwrap()
}

async fn active_task_ids(pool: &TestPool, schedule_id: TaskScheduleId) -> Vec<TaskId> {
    task_ids_of_entity(pool, *schedule_id)
        .await
        .into_iter()
        .map(TaskId::from)
        .collect()
}

async fn complete(pool: &TestPool, queue_name: &TaskQueueName, expected: TaskId) {
    let task = pick_task(pool, queue_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_id(), expected);
    record_success(&task, &mut Conn::new(pool), None)
        .await
        .unwrap();
}

/// Pick and complete `n` tasks of the queue; returns their ids.
async fn complete_all(pool: &TestPool, queue_name: &TaskQueueName, n: usize) -> HashSet<TaskId> {
    let mut done = HashSet::new();
    for _ in 0..n {
        let task = pick_task(pool, queue_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .unwrap();
        record_success(&task, &mut Conn::new(pool), None)
            .await
            .unwrap();
        done.insert(task.task_id());
    }
    done
}

#[sqlx::test]
async fn test_schedule_tasks_are_warehouse_scoped_and_name_their_schedule(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let schedule = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "a",
        chrono::Duration::minutes(1),
    )
    .await;
    let ticks = materialize(&pool).await;
    let task_id = ticks[&schedule.schedule_id];

    let task = pick_task(&pool, &q, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_id(), task_id);
    assert_eq!(
        task.task_metadata.entity,
        TaskEntity::Warehouse { warehouse_id }
    );
    assert_eq!(task.task_metadata.schedule_id, Some(schedule.schedule_id));
    assert_eq!(task.task_metadata.parent_task_id, None);
    assert_eq!(task.data, serde_json::json!({}));

    // The warehouse entity filter lists it.
    let state = test_state(&pool);
    let mut t = <Backend as CatalogStore>::Transaction::begin_read(state)
        .await
        .unwrap();
    let listed = Backend::list_tasks(
        &lakekeeper::service::tasks::TaskFilter::WarehouseId {
            warehouse_id,
            project_id,
        },
        &lakekeeper::api::management::v1::tasks::ListTasksRequest::builder()
            .entities(Some(vec![
                lakekeeper::api::management::v1::tasks::WarehouseTaskEntityFilter::Warehouse,
            ]))
            .queue_name(Some(vec![q]))
            .build(),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert_eq!(
        listed
            .tasks
            .iter()
            .map(|task| (task.task_id(), task.task_metadata.schedule_id))
            .collect::<Vec<_>>(),
        vec![(task_id, Some(schedule.schedule_id))]
    );
}

#[sqlx::test]
async fn test_two_schedules_on_one_queue_in_one_warehouse_run_at_their_own_intervals(
    pool: TestPool,
) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let every_minute = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "every-minute",
        chrono::Duration::minutes(1),
    )
    .await;
    let every_two = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "every-two-minutes",
        chrono::Duration::minutes(2),
    )
    .await;

    // t = 0: both are due.
    let ticks = materialize(&pool).await;
    assert_eq!(
        ticks.keys().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from([every_minute.schedule_id, every_two.schedule_id])
    );
    let a0 = ticks[&every_minute.schedule_id];
    let b0 = ticks[&every_two.schedule_id];
    assert_ne!(a0, b0);
    assert_eq!(
        active_task_ids(&pool, every_minute.schedule_id).await,
        vec![a0]
    );
    assert_eq!(
        active_task_ids(&pool, every_two.schedule_id).await,
        vec![b0]
    );
    assert_eq!(complete_all(&pool, &q, 2).await, HashSet::from([a0, b0]));
    // Within the same minute nothing more is due.
    assert_eq!(materialize(&pool).await, BTreeMap::new());

    // t = 1 min: only the one-minute schedule is due.
    advance(&pool, 60).await;
    let ticks = materialize(&pool).await;
    assert_eq!(
        ticks.keys().copied().collect::<Vec<_>>(),
        vec![every_minute.schedule_id]
    );
    let a1 = ticks[&every_minute.schedule_id];
    assert_eq!(
        active_task_ids(&pool, every_minute.schedule_id).await,
        vec![a1]
    );
    assert_eq!(active_task_ids(&pool, every_two.schedule_id).await, vec![]);
    complete(&pool, &q, a1).await;

    // t = 2 min: both again.
    advance(&pool, 60).await;
    let ticks = materialize(&pool).await;
    assert_eq!(
        ticks.keys().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from([every_minute.schedule_id, every_two.schedule_id])
    );
    assert_eq!(
        active_task_ids(&pool, every_minute.schedule_id).await,
        vec![ticks[&every_minute.schedule_id]]
    );
    assert_eq!(
        active_task_ids(&pool, every_two.schedule_id).await,
        vec![ticks[&every_two.schedule_id]]
    );
}

/// An active instance holds back only its own schedule, not another schedule of the same queue
/// and warehouse.
#[sqlx::test]
async fn test_an_active_instance_blocks_only_its_own_schedule(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let held = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "held",
        chrono::Duration::minutes(1),
    )
    .await;
    let held_task = materialize(&pool).await[&held.schedule_id];
    let picked = pick_task(&pool, &q, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(picked.task_id(), held_task);

    let finished = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "finished",
        chrono::Duration::minutes(1),
    )
    .await;
    let ticks = materialize(&pool).await;
    assert_eq!(
        ticks.keys().copied().collect::<Vec<_>>(),
        vec![finished.schedule_id]
    );
    complete(&pool, &q, ticks[&finished.schedule_id]).await;

    advance(&pool, 60).await;
    let ticks = materialize_ticks(&pool).await;
    assert_eq!(ticks.len(), 1);
    assert_eq!(ticks[0].schedule_id, finished.schedule_id);
    assert_eq!(
        active_task_ids(&pool, held.schedule_id).await,
        vec![held_task]
    );
}

/// A filter with neither a queue name nor a schedule key matches every schedule of its project.
#[sqlx::test]
async fn test_listing_schedules_without_a_queue_or_key_finds_all(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let first = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &queue(),
        "first",
        chrono::Duration::minutes(1),
    )
    .await;
    let second = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &queue(),
        "second",
        chrono::Duration::minutes(2),
    )
    .await;

    let mut conn = Conn::new(&pool);
    let found = list_task_schedules(
        &mut conn,
        &TaskScheduleFilter::builder().project_id(project_id).build(),
    )
    .await
    .unwrap();
    let mut found_ids: Vec<_> = found.iter().map(|schedule| schedule.schedule_id).collect();
    found_ids.sort_unstable();
    let mut expected = vec![first.schedule_id, second.schedule_id];
    expected.sort_unstable();
    assert_eq!(found_ids, expected);
}

#[sqlx::test]
async fn exact_identity_schedule_keys_preserve_trailing_spaces(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let queue_name = queue();
    let first = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &queue_name,
        "daily",
        chrono::Duration::minutes(1),
    )
    .await;
    let second = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &queue_name,
        "daily ",
        chrono::Duration::minutes(2),
    )
    .await;
    assert_ne!(first.schedule_id, second.schedule_id);
    assert_eq!(get(&pool, &first).await.schedule_id, first.schedule_id);
    assert_eq!(get(&pool, &second).await.schedule_id, second.schedule_id);
}

#[sqlx::test]
async fn test_interval_below_one_minute_is_refused(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let mut t = <Backend as CatalogStore>::Transaction::begin_write(test_state(&pool))
        .await
        .unwrap();
    let err = Backend::upsert_task_schedule(
        TaskScheduleUpsert::builder()
            .project_id(project_id.clone())
            .warehouse_id(Some(warehouse_id))
            .queue_name(queue())
            .schedule_key("out-of-range")
            .interval(chrono::Duration::seconds(59))
            .build(),
        t.transaction(),
    )
    .await
    .unwrap_err();
    let UpsertTaskScheduleError::TaskScheduleIntervalOutOfRangeError(
        TaskScheduleIntervalOutOfRangeError {
            interval_seconds,
            minimum_seconds,
            maximum_seconds,
            ..
        },
    ) = err
    else {
        panic!("expected TaskScheduleIntervalOutOfRangeError, got {err:?}");
    };
    assert_eq!(
        (interval_seconds, minimum_seconds, maximum_seconds),
        (59, 60, 3_153_600_000)
    );
}

#[sqlx::test]
async fn test_key_outside_1_to_512_characters_is_refused(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let mut t = <Backend as CatalogStore>::Transaction::begin_write(test_state(&pool))
        .await
        .unwrap();
    let spec = |key: String| {
        TaskScheduleUpsert::builder()
            .project_id(project_id.clone())
            .warehouse_id(Some(warehouse_id))
            .queue_name(queue())
            .schedule_key(key)
            .interval(chrono::Duration::minutes(1))
            .build()
    };
    for (key, length) in [(String::new(), 0), ("a".repeat(513), 513)] {
        let err = Backend::upsert_task_schedule(spec(key), t.transaction())
            .await
            .unwrap_err();
        let UpsertTaskScheduleError::TaskScheduleKeyLengthError(TaskScheduleKeyLengthError {
            length: refused,
            maximum,
            ..
        }) = err
        else {
            panic!("expected TaskScheduleKeyLengthError, got {err:?}");
        };
        assert_eq!((refused, maximum), (length, 512));
    }
    // Counted in characters, as the column's check does.
    let schedule = Backend::upsert_task_schedule(spec("é".repeat(512)), t.transaction())
        .await
        .unwrap();
    assert_eq!(schedule.schedule_key.chars().count(), 512);
}

#[sqlx::test]
async fn test_new_schedule_without_its_project_or_warehouse_is_scope_not_found(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    sqlx::query("INSERT INTO project (project_id, project_name) VALUES ('other', 'other')")
        .execute(&pool)
        .await
        .unwrap();
    let other = ArcProjectId::new(ProjectId::from_db_unchecked("other".to_string()));
    let missing = ArcProjectId::new(ProjectId::from_db_unchecked("missing".to_string()));
    let q = queue();
    let spec = |project_id: &ArcProjectId, warehouse_id| {
        TaskScheduleUpsert::builder()
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .queue_name(q.clone())
            .schedule_key("scoped")
            .interval(chrono::Duration::minutes(1))
            .build()
    };
    let mut t = Conn::begin(&pool).await;
    for (project_id, warehouse_id) in [
        (missing.clone(), None),
        (missing, Some(warehouse_id)),
        (other, Some(warehouse_id)),
    ] {
        let err = upsert_task_schedule(&mut t, spec(&project_id, warehouse_id))
            .await
            .unwrap_err();
        let UpsertTaskScheduleError::TaskScheduleScopeNotFoundError(
            TaskScheduleScopeNotFoundError {
                project_id: refused_project_id,
                warehouse_id: refused_warehouse_id,
                ..
            },
        ) = err
        else {
            panic!("expected TaskScheduleScopeNotFoundError, got {err:?}");
        };
        assert_eq!(
            (refused_project_id, refused_warehouse_id),
            (project_id, warehouse_id)
        );
    }
    // The transaction is still usable.
    let created = upsert_task_schedule(&mut t, spec(&project_id, Some(warehouse_id)))
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_eq!(get(&pool, &created).await, created);
}

#[sqlx::test]
async fn test_materializer_skips_schedules_another_one_holds(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let mut schedule_ids = BTreeSet::new();
    for key in ["a", "b", "c"] {
        let schedule = upsert(
            &pool,
            &project_id,
            Some(warehouse_id),
            &q,
            key,
            chrono::Duration::minutes(1),
        )
        .await;
        schedule_ids.insert(schedule.schedule_id);
    }

    let mut first = Conn::begin(&pool).await;
    let claimed = materialize_due_task_schedules(&mut first, 1000)
        .await
        .unwrap();
    assert_eq!(
        claimed
            .iter()
            .map(|t| t.schedule_id)
            .collect::<BTreeSet<_>>(),
        schedule_ids
    );
    // Locked by the first materializer: skipped, not waited for.
    assert_eq!(materialize_ticks(&pool).await, Vec::new());
    first.commit().await.unwrap();
    // Their instances are active now.
    assert_eq!(materialize_ticks(&pool).await, Vec::new());
    for tick in &claimed {
        assert_eq!(
            active_task_ids(&pool, tick.schedule_id).await,
            vec![tick.task_id]
        );
    }
}

#[sqlx::test]
async fn test_concurrent_materializers_create_one_task_per_tick(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let mut schedule_ids = BTreeSet::new();
    for key in 0..50 {
        let schedule = upsert(
            &pool,
            &project_id,
            Some(warehouse_id),
            &q,
            &key.to_string(),
            chrono::Duration::minutes(1),
        )
        .await;
        schedule_ids.insert(schedule.schedule_id);
    }

    let materializers = (0..8)
        .map(|_| {
            let pool = pool.clone();
            tokio::spawn(async move {
                let mut t = Conn::begin(&pool).await;
                let ticks = materialize_due_task_schedules(&mut t, 10).await.unwrap();
                t.commit().await.unwrap();
                ticks
            })
        })
        .collect::<Vec<_>>();
    let mut ticks = Vec::new();
    for materializer in materializers {
        ticks.extend(materializer.await.unwrap());
    }
    // Up to 8 * 10 claims for 50 schedules; what one pass left is picked up by the next.
    ticks.extend(materialize_ticks(&pool).await);

    let materialized = ticks.iter().map(|t| t.schedule_id).collect::<Vec<_>>();
    assert_eq!(materialized.len(), 50);
    assert_eq!(
        materialized.into_iter().collect::<BTreeSet<_>>(),
        schedule_ids
    );
    for tick in &ticks {
        assert_eq!(
            active_task_ids(&pool, tick.schedule_id).await,
            vec![tick.task_id]
        );
    }
}

#[sqlx::test]
async fn test_concurrent_first_upserts_create_one_schedule(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = queue();
    let spec = |minutes| {
        TaskScheduleUpsert::builder()
            .project_id(project_id.clone())
            .warehouse_id(Some(warehouse_id))
            .queue_name(q.clone())
            .schedule_key("concurrent")
            .interval(chrono::Duration::minutes(minutes))
            .build()
    };
    let mut first = Conn::begin(&pool).await;
    let created = upsert_task_schedule(&mut first, spec(5)).await.unwrap();

    // The second create waits on the first one's uncommitted row.
    let second = tokio::spawn({
        let pool = pool.clone();
        let spec = spec(10);
        async move {
            let mut t = Conn::begin(&pool).await;
            let schedule = upsert_task_schedule(&mut t, spec).await.unwrap();
            t.commit().await.unwrap();
            schedule
        }
    });
    wait_for_a_lock_wait(&pool).await;
    first.commit().await.unwrap();

    // It finds the committed row and updates it.
    let updated = second.await.unwrap();
    assert_eq!(
        (updated.schedule_id, updated.interval, updated.created_at),
        (
            created.schedule_id,
            chrono::Duration::minutes(10),
            created.created_at
        )
    );
    assert_eq!(get(&pool, &created).await, updated);
}

#[sqlx::test]
async fn test_interval_check_refuses_rows_over_100_years(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let err = insert_schedule_row_error(
        &pool,
        None,
        project_id.as_str(),
        *warehouse_id,
        3_153_600_001,
    )
    .await;
    assert_check_violation(&err, "task_schedule_interval_check");
}

#[sqlx::test]
async fn test_id_check_refuses_an_id_not_derived_from_the_scope(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let err = insert_schedule_row_error(
        &pool,
        Some(Uuid::now_v7()),
        project_id.as_str(),
        *warehouse_id,
        60,
    )
    .await;
    assert_check_violation(&err, "task_schedule_id_check");
}

#[sqlx::test]
async fn test_warehouse_schedule_must_belong_to_its_warehouses_project(pool: TestPool) {
    let (warehouse_id, _) = setup_warehouse(pool.clone()).await;
    sqlx::query("INSERT INTO project (project_id, project_name) VALUES ('other', 'other')")
        .execute(&pool)
        .await
        .unwrap();
    let err = insert_schedule_row_error(&pool, None, "other", *warehouse_id, 60).await;
    assert_foreign_key_violation(&err, "task_schedule_warehouse_fk");
}

#[sqlx::test]
async fn test_upsert_writes_only_when_its_condition_holds(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = queue();
    let write = |interval: chrono::Duration, condition| {
        TaskScheduleUpsert::builder()
            .project_id(project_id.clone())
            .warehouse_id(Some(warehouse_id))
            .queue_name(q.clone())
            .schedule_key("k")
            .interval(interval)
            .condition(Some(condition))
            .build()
    };
    let hours = chrono::Duration::hours;
    let mut t = Conn::begin(&pool).await;
    let err = upsert_task_schedule(
        &mut t,
        write(hours(1), TaskScheduleCondition::Interval(hours(1))),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            err,
            UpsertTaskScheduleError::TaskScheduleConditionFailedError(_)
        ),
        "{err:?}"
    );
    let created = upsert_task_schedule(&mut t, write(hours(1), TaskScheduleCondition::Absent))
        .await
        .unwrap();
    assert_eq!(created.interval, hours(1));
    for refused in [
        write(hours(2), TaskScheduleCondition::Absent),
        write(hours(2), TaskScheduleCondition::Interval(hours(3))),
    ] {
        let err = upsert_task_schedule(&mut t, refused).await.unwrap_err();
        let UpsertTaskScheduleError::TaskScheduleConditionFailedError(err) = err else {
            panic!("expected TaskScheduleConditionFailedError, got {err:?}");
        };
        assert_eq!(
            (err.queue_name, err.schedule_key.as_str()),
            (q.clone(), "k")
        );
    }
    let updated = upsert_task_schedule(
        &mut t,
        write(hours(2), TaskScheduleCondition::Interval(hours(1))),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert_eq!(updated.interval, hours(2));
    assert_eq!(get(&pool, &created).await.interval, hours(2));
}

#[sqlx::test]
async fn test_project_schedule_states_list_every_project_once(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = queue();
    upsert(
        &pool,
        &project_id,
        None,
        &q,
        "k",
        chrono::Duration::hours(2),
    )
    .await;
    // A warehouse schedule with the same queue and key is not the project's.
    upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "k",
        chrono::Duration::hours(3),
    )
    .await;
    insert_task_config(&pool, project_id.as_str(), None, q.as_str(), r#"{"a": 1}"#).await;
    // Neither is a warehouse's config of the queue.
    insert_task_config(
        &pool,
        project_id.as_str(),
        Some(*warehouse_id),
        q.as_str(),
        r#"{"a": 2}"#,
    )
    .await;
    sqlx::query("INSERT INTO project (project_id, project_name) VALUES ('zzz', 'zzz')")
        .execute(&pool)
        .await
        .unwrap();

    let mut conn = Conn::new(&pool);
    let states = list_project_task_schedule_states(&mut conn, &q, "k")
        .await
        .unwrap();
    // Ordered by project id; `zzz` sorts after every UUID.
    assert_eq!(
        states,
        vec![
            ProjectTaskScheduleState {
                project_id: project_id.clone(),
                interval: Some(chrono::Duration::hours(2)),
                queue_config: Some(serde_json::json!({"a": 1})),
            },
            ProjectTaskScheduleState {
                project_id: Arc::new(ProjectId::from_db_unchecked("zzz".to_string())),
                interval: None,
                queue_config: None,
            },
        ]
    );
}

#[sqlx::test]
async fn test_deleting_a_warehouses_schedules_includes_newer_versions(pool: TestPool) {
    let (project_id, warehouse_id, other_warehouse_id) = setup_two_warehouses(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let project_schedule = upsert(
        &pool,
        &project_id,
        None,
        &q,
        "k",
        chrono::Duration::hours(1),
    )
    .await;
    upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "k",
        chrono::Duration::hours(1),
    )
    .await;
    upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "newer",
        chrono::Duration::hours(1),
    )
    .await;
    sqlx::query("UPDATE task_schedule SET spec_version = 99 WHERE schedule_key = 'newer'")
        .execute(&pool)
        .await
        .unwrap();
    let other_schedule = upsert(
        &pool,
        &project_id,
        Some(other_warehouse_id),
        &q,
        "k",
        chrono::Duration::hours(1),
    )
    .await;

    let mut conn = Conn::new(&pool);
    delete_warehouse_task_schedules(&mut conn, warehouse_id)
        .await
        .unwrap();
    let left: BTreeSet<Uuid> = all_schedule_ids(&pool).await.into_iter().collect();
    assert_eq!(
        left,
        BTreeSet::from([*project_schedule.schedule_id, *other_schedule.schedule_id])
    );
}

#[sqlx::test]
async fn test_schedule_ids_keep_their_encoding(pool: TestPool) {
    migrate(&pool).await;
    let ids = derived_schedule_ids(&pool).await;
    assert_eq!(
        ids,
        (
            Uuid::parse_str("71bd68a1-86d8-57be-8be6-530692575c1f").unwrap(),
            Uuid::parse_str("e3482f16-8729-5c58-98a3-5d221c807be7").unwrap(),
        )
    );
}

#[sqlx::test]
async fn test_tick_while_instance_active_waits_and_its_run_covers_the_missed_ticks(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let schedule = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "slow",
        chrono::Duration::minutes(1),
    )
    .await;
    let first = materialize(&pool).await[&schedule.schedule_id];
    let before = get(&pool, &schedule).await;

    // The first instance is still pending when the next tick comes: the tick stays due.
    advance(&pool, 60).await;
    assert_eq!(materialize(&pool).await, BTreeMap::new());
    let waiting = get(&pool, &schedule).await;
    assert_eq!(
        waiting.next_run_at,
        before.next_run_at - chrono::Duration::minutes(1)
    );
    assert_eq!(waiting.missed_runs, 0);

    // A second tick falls due before the instance finishes.
    advance(&pool, 60).await;
    complete(&pool, &q, first).await;

    // One run for both ticks, scheduled for the later one.
    let ticks = materialize_ticks(&pool).await;
    assert_eq!(ticks.len(), 1);
    let tick = ticks[0];
    assert_eq!(tick.schedule_id, schedule.schedule_id);
    assert_ne!(tick.task_id, first);
    assert_eq!(tick.missed_runs, 1);
    assert_eq!(tick.tick, before.next_run_at - chrono::Duration::minutes(1));
    assert_eq!(tick.next_run_at, before.next_run_at);
    let after = get(&pool, &schedule).await;
    assert_eq!(after.missed_runs, 1);
    assert_eq!(after.next_run_at, before.next_run_at);
    let scheduled_for = scheduled_for(&pool, tick.task_id).await;
    assert_eq!(scheduled_for, tick.tick);
}

#[sqlx::test]
async fn test_recreated_schedule_keeps_its_id_and_waits_for_its_active_instance(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let schedule = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "group-1",
        chrono::Duration::minutes(1),
    )
    .await;
    let first = materialize(&pool).await[&schedule.schedule_id];

    let mut conn = Conn::new(&pool);
    assert!(
        delete_task_schedule(&mut conn, schedule.schedule_id)
            .await
            .unwrap()
    );
    let recreated = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "group-1",
        chrono::Duration::minutes(1),
    )
    .await;
    assert_eq!(recreated.schedule_id, schedule.schedule_id);

    // Due at once, but the instance of the deleted schedule is still active.
    assert_eq!(materialize(&pool).await, BTreeMap::new());
    assert_eq!(
        active_task_ids(&pool, schedule.schedule_id).await,
        vec![first]
    );
    complete(&pool, &q, first).await;
    let second = materialize(&pool).await[&schedule.schedule_id];
    assert_ne!(second, first);
}

#[sqlx::test]
async fn test_enabling_a_disabled_schedule_moves_its_next_run_to_its_next_tick(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let anchor = Utc::now().trunc_subsecs(6) + chrono::Duration::minutes(30);
    let mut conn = Conn::new(&pool);
    let input = TaskScheduleUpsert::builder()
        .project_id(project_id.clone())
        .warehouse_id(Some(warehouse_id))
        .queue_name(q.clone())
        .schedule_key("hourly")
        .interval(chrono::Duration::hours(1))
        .anchor(Some(anchor))
        .build();
    let mut disable = input.clone();
    disable.enabled = Some(false);
    let disabled = upsert_task_schedule(&mut conn, disable).await.unwrap();
    assert_eq!((disabled.enabled, disabled.next_run_at), (false, anchor));

    // Two ticks pass while it is disabled.
    advance(&pool, 2 * 3600).await;
    assert_eq!(materialize(&pool).await, BTreeMap::new());
    let stored = get(&pool, &disabled).await;
    assert_eq!(stored.next_run_at, anchor - chrono::Duration::hours(2));

    // Enabling it skips the ticks that passed. The anchor is the one `advance` moved.
    let mut enable = input.clone();
    enable.anchor = None;
    enable.enabled = Some(true);
    let enabled = upsert_task_schedule(&mut conn, enable.clone())
        .await
        .unwrap();
    assert!(enabled.enabled);
    assert_eq!(enabled.anchor, anchor - chrono::Duration::hours(2));
    assert_eq!(enabled.next_run_at, anchor);
    assert_eq!(materialize(&pool).await, BTreeMap::new());

    // Enabling an enabled schedule keeps its next run.
    advance(&pool, 3600).await;
    let again = upsert_task_schedule(&mut conn, enable).await.unwrap();
    assert_eq!(again.next_run_at, anchor - chrono::Duration::hours(1));
    assert_eq!(
        materialize(&pool).await.keys().copied().collect::<Vec<_>>(),
        vec![disabled.schedule_id]
    );
}

#[sqlx::test]
async fn test_schedule_of_a_newer_spec_version_is_left_alone(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let schedule = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "calendar",
        chrono::Duration::minutes(1),
    )
    .await;
    set_schedule_spec_version(&pool, *schedule.schedule_id, 2).await;

    assert_eq!(materialize(&pool).await, BTreeMap::new());
    let mut conn = Conn::new(&pool);
    assert_eq!(
        list_task_schedules(
            &mut conn,
            &TaskScheduleFilter::builder()
                .project_id(project_id.clone())
                .build(),
        )
        .await
        .unwrap(),
        vec![]
    );
    let err = upsert_task_schedule(
        &mut conn,
        TaskScheduleUpsert::builder()
            .project_id(project_id.clone())
            .warehouse_id(Some(warehouse_id))
            .queue_name(q.clone())
            .schedule_key("calendar")
            .interval(chrono::Duration::hours(1))
            .build(),
    )
    .await
    .unwrap_err();
    let UpsertTaskScheduleError::TaskScheduleSpecVersionUnsupportedError(e) = err else {
        panic!("expected TaskScheduleSpecVersionUnsupportedError, got {err:?}");
    };
    assert_eq!(
        (e.queue_name, e.schedule_key.as_str()),
        (q.clone(), "calendar")
    );
    let interval = schedule_interval_seconds(&pool, *schedule.schedule_id).await;
    assert_eq!(interval, 60);
}

#[sqlx::test]
async fn test_trigger_adds_a_run_and_leaves_next_run_untouched(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let mut conn = Conn::new(&pool);
    // Due at once.
    let schedule = upsert_task_schedule(
        &mut conn,
        TaskScheduleUpsert::builder()
            .project_id(project_id.clone())
            .warehouse_id(Some(warehouse_id))
            .queue_name(q.clone())
            .schedule_key("hourly")
            .interval(chrono::Duration::hours(1))
            .payload(Some(serde_json::json!({"group": "g1"})))
            .build(),
    )
    .await
    .unwrap();
    assert_eq!(schedule.next_run_at, schedule.anchor);

    let outcome = trigger_task_schedule(&mut conn, schedule.schedule_id)
        .await
        .unwrap();
    let EnqueueOutcome::Inserted(task_id) = outcome else {
        panic!("expected Inserted, got {outcome:?}");
    };
    assert_eq!(get(&pool, &schedule).await, schedule);
    // The triggered run holds the due tick back.
    assert_eq!(materialize(&pool).await, BTreeMap::new());

    // A second trigger while the first run is pending reports it.
    assert_eq!(
        trigger_task_schedule(&mut conn, schedule.schedule_id)
            .await
            .unwrap(),
        EnqueueOutcome::Existing {
            task_id,
            status: TaskIntermediateStatus::Scheduled,
        }
    );

    let task = pick_task(&pool, &q, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_id(), task_id);
    assert_eq!(task.data, serde_json::json!({"group": "g1"}));
    assert_eq!(
        trigger_task_schedule(&mut conn, schedule.schedule_id)
            .await
            .unwrap(),
        EnqueueOutcome::Existing {
            task_id,
            status: TaskIntermediateStatus::Running,
        }
    );
    assert_eq!(get(&pool, &schedule).await, schedule);

    let missing = TaskScheduleId::from(Uuid::now_v7());
    let err = trigger_task_schedule(&mut conn, missing).await.unwrap_err();
    let TriggerTaskScheduleError::TaskScheduleNotFoundError(e) = err else {
        panic!("expected TaskScheduleNotFoundError, got {err:?}");
    };
    assert_eq!(e.schedule_id, missing);
}

#[sqlx::test]
async fn test_upsert_keeps_next_run_unless_timing_changes(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let anchor = Utc::now().trunc_subsecs(6) + chrono::Duration::hours(1);
    let mut conn = Conn::new(&pool);
    let input = TaskScheduleUpsert::builder()
        .project_id(project_id.clone())
        .warehouse_id(Some(warehouse_id))
        .queue_name(q.clone())
        .schedule_key("k")
        .interval(chrono::Duration::hours(1))
        .anchor(Some(anchor))
        .build();
    let created = upsert_task_schedule(&mut conn, input.clone())
        .await
        .unwrap();

    // Same timing, new payload, no anchor: the next run stays where it is, two hours back,
    // although re-timing would move it ahead.
    advance(&pool, 2 * 3600).await;
    let mut changed_payload = input.clone();
    changed_payload.anchor = None;
    changed_payload.payload = Some(serde_json::json!({"v": 2}));
    let updated = upsert_task_schedule(&mut conn, changed_payload)
        .await
        .unwrap();
    let moved = anchor - chrono::Duration::hours(2);
    assert_eq!(
        (
            updated.schedule_id,
            updated.anchor,
            updated.next_run_at,
            updated.payload
        ),
        (
            created.schedule_id,
            moved,
            moved,
            serde_json::json!({"v": 2})
        )
    );

    // A new anchor re-times the schedule.
    let mut new_anchor = input.clone();
    new_anchor.anchor = Some(anchor + chrono::Duration::minutes(30));
    let retimed = upsert_task_schedule(&mut conn, new_anchor).await.unwrap();
    assert_eq!(retimed.schedule_id, created.schedule_id);
    assert_eq!(retimed.next_run_at, anchor + chrono::Duration::minutes(30));

    // A new interval re-times it from the stored anchor, which now lies about an hour back.
    advance(&pool, 150 * 60).await;
    let mut new_interval = input.clone();
    new_interval.anchor = None;
    new_interval.interval = chrono::Duration::hours(2);
    let retimed = upsert_task_schedule(&mut conn, new_interval).await.unwrap();
    let stored_anchor = anchor - chrono::Duration::hours(2);
    assert_eq!(
        (retimed.anchor, retimed.next_run_at),
        (stored_anchor, stored_anchor + chrono::Duration::hours(2))
    );

    // Delete finds the schedule once.
    assert_eq!(
        (
            delete_task_schedule(&mut conn, created.schedule_id)
                .await
                .unwrap(),
            delete_task_schedule(&mut conn, created.schedule_id)
                .await
                .unwrap()
        ),
        (true, false)
    );
}

#[sqlx::test]
async fn test_failed_attempts_back_off_then_go_terminal_without_stopping_the_schedule(
    pool: TestPool,
) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    clear_schedules(&pool).await;
    let q = queue();
    let schedule = upsert(
        &pool,
        &project_id,
        Some(warehouse_id),
        &q,
        "flaky",
        chrono::Duration::minutes(1),
    )
    .await;
    let task_id = materialize(&pool).await[&schedule.schedule_id];
    let max_retries = 5;

    for attempt in 1..=max_retries {
        let task = pick_task(&pool, &q, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((task.task_id(), task.attempt()), (task_id, attempt));
        let backoff = default_retry_backoff(&FailedAttempt {
            task_id,
            attempt,
            schedule_id: Some(schedule.schedule_id),
            kind: FailureKind::Error,
            error: "boom",
            resource_demand: None,
            execution_details: None,
        });
        record_failure(
            &task,
            max_retries,
            &RetryDecision::retry(backoff),
            "boom",
            &mut Conn::new(&pool),
        )
        .await
        .unwrap();
        if attempt == max_retries {
            break;
        }
        // The retry is due exactly `backoff` after the failure was logged, and not before.
        assert_eq!(
            retry_delay(&pool, task_id, attempt).await,
            backoff,
            "attempt {attempt}"
        );
        assert!(
            pick_task(&pool, &q, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
                .await
                .unwrap()
                .is_none(),
            "attempt {attempt} must not be retried before its backoff"
        );
        make_due_now(&pool, task_id).await;
    }

    // Terminal: gone from `task`, five failed attempts in the log.
    assert_eq!(active_task_ids(&pool, schedule.schedule_id).await, vec![]);
    let failed = failed_attempts(&pool, task_id).await;
    assert_eq!(failed, 5);

    // The schedule carries on.
    advance(&pool, 60).await;
    let next = materialize(&pool).await[&schedule.schedule_id];
    assert_ne!(next, task_id);
    assert_eq!(get(&pool, &schedule).await.missed_runs, 0);
}

#[sqlx::test]
async fn test_enqueue_reports_inserted_then_existing(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q: &'static TaskQueueName = Box::leak(Box::new(queue()));
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let input = TaskInput {
        task_metadata: ScheduleTaskMetadata {
            resource_demand: None,
            project_id: project_id.clone(),
            parent_task_id: None,
            scheduled_for: None,
            entity: TaskEntity::EntityInWarehouse {
                warehouse_id,
                entity_id,
                entity_name: vec!["t".to_string()],
            },
        },
        payload: serde_json::json!({}),
    };
    let state = test_state(&pool);
    let mut t = <Backend as CatalogStore>::Transaction::begin_write(state.clone())
        .await
        .unwrap();
    let first = Backend::enqueue_task(q, input.clone(), t.transaction())
        .await
        .unwrap();
    let EnqueueOutcome::Inserted(task_id) = first else {
        panic!("expected Inserted, got {first:?}");
    };
    let second = Backend::enqueue_task(q, input.clone(), t.transaction())
        .await
        .unwrap();
    assert_eq!(
        second,
        EnqueueOutcome::Existing {
            task_id,
            status: TaskIntermediateStatus::Scheduled,
        }
    );
    t.commit().await.unwrap();

    // A project-scoped task without an entity id has the same semantics.
    let project_input = TaskInput {
        task_metadata: ScheduleTaskMetadata {
            resource_demand: None,
            project_id: project_id.clone(),
            parent_task_id: None,
            scheduled_for: None,
            entity: TaskEntity::Project,
        },
        payload: serde_json::json!({}),
    };
    let mut t = <Backend as CatalogStore>::Transaction::begin_write(state.clone())
        .await
        .unwrap();
    let first = Backend::enqueue_task(q, project_input.clone(), t.transaction())
        .await
        .unwrap();
    let EnqueueOutcome::Inserted(project_task_id) = first else {
        panic!("expected Inserted, got {first:?}");
    };
    assert_eq!(
        Backend::enqueue_task(q, project_input, t.transaction())
            .await
            .unwrap(),
        EnqueueOutcome::Existing {
            task_id: project_task_id,
            status: TaskIntermediateStatus::Scheduled,
        }
    );
    t.commit().await.unwrap();

    // So does a warehouse-scoped task without an entity id.
    let warehouse_input = TaskInput {
        task_metadata: ScheduleTaskMetadata {
            resource_demand: None,
            project_id,
            parent_task_id: None,
            scheduled_for: None,
            entity: TaskEntity::Warehouse { warehouse_id },
        },
        payload: serde_json::json!({}),
    };
    let mut t = <Backend as CatalogStore>::Transaction::begin_write(state)
        .await
        .unwrap();
    let first = Backend::enqueue_task(q, warehouse_input.clone(), t.transaction())
        .await
        .unwrap();
    let EnqueueOutcome::Inserted(warehouse_task_id) = first else {
        panic!("expected Inserted, got {first:?}");
    };
    assert_eq!(
        Backend::enqueue_task(q, warehouse_input, t.transaction())
            .await
            .unwrap(),
        EnqueueOutcome::Existing {
            task_id: warehouse_task_id,
            status: TaskIntermediateStatus::Scheduled,
        }
    );
    t.commit().await.unwrap();
}

#[sqlx::test]
async fn test_reparent_moves_pending_task_and_payload_together(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q: &'static TaskQueueName = Box::leak(Box::new(queue()));
    let state = test_state(&pool);
    let old_parent = TaskId::from(Uuid::now_v7());
    let new_parent = TaskId::from(Uuid::now_v7());
    let enqueue_child = |payload: serde_json::Value| TaskInput {
        task_metadata: ScheduleTaskMetadata {
            resource_demand: None,
            project_id: project_id.clone(),
            parent_task_id: Some(old_parent),
            scheduled_for: None,
            entity: TaskEntity::EntityInWarehouse {
                warehouse_id,
                entity_id: WarehouseTaskEntityId::Table {
                    table_id: Uuid::now_v7().into(),
                },
                entity_name: vec!["t".to_string()],
            },
        },
        payload,
    };
    let mut t = <Backend as CatalogStore>::Transaction::begin_write(state.clone())
        .await
        .unwrap();
    let pending = Backend::enqueue_task(
        q,
        enqueue_child(serde_json::json!({"run": 1})),
        t.transaction(),
    )
    .await
    .unwrap()
    .inserted()
    .unwrap();
    let running = Backend::enqueue_task(
        q,
        enqueue_child(serde_json::json!({"run": 1})),
        t.transaction(),
    )
    .await
    .unwrap()
    .inserted()
    .unwrap();
    t.commit().await.unwrap();
    // Make `running` the one a worker holds.
    set_running(&pool, running).await;

    let mut t = <Backend as CatalogStore>::Transaction::begin_write(state.clone())
        .await
        .unwrap();
    assert!(
        !Backend::reparent_pending_task(
            &TaskQueueName::from("another-queue"),
            &[],
            pending,
            new_parent,
            serde_json::json!({"run": 2}),
            t.transaction(),
        )
        .await
        .unwrap()
    );
    // The queue's legacy names count as its own.
    let renamed: &'static TaskQueueName = Box::leak(Box::new(queue()));
    assert!(
        Backend::reparent_pending_task(
            renamed,
            &[q],
            pending,
            new_parent,
            serde_json::json!({"run": 2}),
            t.transaction(),
        )
        .await
        .unwrap()
    );
    assert!(
        !Backend::reparent_pending_task(
            q,
            &[],
            running,
            new_parent,
            serde_json::json!({"run": 2}),
            t.transaction(),
        )
        .await
        .unwrap()
    );
    t.commit().await.unwrap();

    let rows = tasks_parents_and_data(&pool, &[pending, running]).await;
    let mut expected = vec![
        (*pending, Some(*new_parent), serde_json::json!({"run": 2})),
        (*running, Some(*old_parent), serde_json::json!({"run": 1})),
    ];
    expected.sort_by_key(|r| r.0);
    assert_eq!(rows, expected);
}

fn child_input(
    project_id: &ArcProjectId,
    warehouse_id: WarehouseId,
    parent: Option<TaskId>,
) -> TaskInput {
    TaskInput {
        task_metadata: ScheduleTaskMetadata {
            resource_demand: None,
            project_id: project_id.clone(),
            parent_task_id: parent,
            scheduled_for: None,
            entity: TaskEntity::EntityInWarehouse {
                warehouse_id,
                entity_id: WarehouseTaskEntityId::Table {
                    table_id: Uuid::now_v7().into(),
                },
                entity_name: vec!["t".to_string()],
            },
        },
        payload: serde_json::json!({}),
    }
}

#[sqlx::test]
async fn test_list_tasks_by_parent_spans_task_and_task_log(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q: &'static TaskQueueName = Box::leak(Box::new(queue()));
    let state = test_state(&pool);
    let mut t = <Backend as CatalogStore>::Transaction::begin_write(state.clone())
        .await
        .unwrap();
    let mut enqueue = async |parent| {
        Backend::enqueue_task(
            q,
            child_input(&project_id, warehouse_id, parent),
            t.transaction(),
        )
        .await
        .unwrap()
        .inserted()
        .unwrap()
    };
    let parent = enqueue(None).await;
    let other_parent = enqueue(None).await;
    let child_1 = enqueue(Some(parent)).await;
    let child_2 = enqueue(Some(parent)).await;
    let _foreign_child = enqueue(Some(other_parent)).await;
    t.commit().await.unwrap();

    // Finish `child_1`, so it lives in `task_log` only.
    delay_all_tasks_but(&pool, child_1).await;
    complete(&pool, q, child_1).await;

    let mut t = <Backend as CatalogStore>::Transaction::begin_read(state)
        .await
        .unwrap();
    let listed = Backend::list_tasks(
        &lakekeeper::service::tasks::TaskFilter::WarehouseId {
            warehouse_id,
            project_id: project_id.clone(),
        },
        &lakekeeper::api::management::v1::tasks::ListTasksRequest::builder()
            .parent_task_id(Some(parent))
            .build(),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    let listed = listed
        .tasks
        .iter()
        .map(|task| (task.task_id(), task.parent_task_id()))
        .collect::<HashSet<_>>();
    assert_eq!(
        listed,
        HashSet::from([(child_1, Some(parent)), (child_2, Some(parent))])
    );
}
