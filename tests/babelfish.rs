//! Babelfish for PostgreSQL through this plugin (SpelaionDB's SDB-313): SQL Server's protocol in
//! front of PostgreSQL. Against the image SpelaionDB builds in `testing/docker/babelfish`, with
//! `SPELAION_TEST_BABELFISH=127.0.0.1:11434`; without it the tests are skipped, which does not
//! count as tested. What it does not support, the server says: plans (`DBCC USEROPTIONS`) and
//! `WAITFOR` among them.

use std::time::Duration;

use futures_util::TryStreamExt;
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, LogicalType, Secret,
    TlsMode, TransactionState, Value,
};
use spelaion_driver_sqlserver::SqlServerDriver;

fn params(database: &str) -> Option<ConnectParams> {
    let Ok(address) = std::env::var("SPELAION_TEST_BABELFISH") else {
        eprintln!("SPELAION_TEST_BABELFISH not set: Babelfish not tested");
        return None;
    };
    let (host, port) = address.rsplit_once(':').unwrap();
    Some(ConnectParams {
        host: host.into(),
        port: port.parse().unwrap(),
        user: "babelfish_user".into(),
        password: Some(Secret::new("Spelaion-test-1")),
        database: database.into(),
        tls: TlsMode::Require,
        ..Default::default()
    })
}

/// The first value of each row of every result of `sql`, as text, read by its column's type.
async fn values(conn: &dyn Connection, sql: &str) -> Result<Vec<String>, DriverError> {
    let events: Vec<ExecEvent> = conn
        .execute(sql, &ExecOptions::default())
        .await?
        .try_collect()
        .await?;
    let mut out = Vec::new();
    let mut logical = LogicalType::Text;
    for event in events {
        if let ExecEvent::Columns(schema) = &event {
            logical = schema.columns[0].logical;
        }
        if let ExecEvent::Batch(batch) = event {
            for row in 0..batch.num_rows() {
                out.push(
                    Value::from_array(batch.column(0), row, logical)
                        .map(|v| v.to_string())
                        .unwrap_or_default(),
                );
            }
        }
    }
    Ok(out)
}

async fn ok(conn: &dyn Connection, sql: &str) -> Vec<String> {
    values(conn, sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

#[tokio::test]
async fn babelfish_logs_in_runs_batches_and_answers_the_catalog() {
    let Some(params) = params("master") else {
        return;
    };
    // The login is encrypted (`require`): the image has a certificate of its own.
    let conn = SqlServerDriver
        .connect(&params)
        .await
        .unwrap_or_else(|e| panic!("login: {e}"));
    let version = ok(&*conn, "SELECT @@VERSION").await;
    assert!(
        version[0].starts_with("Babelfish for PostgreSQL"),
        "{version:?}"
    );
    ok(
        &*conn,
        "IF DB_ID('spelaion') IS NULL CREATE DATABASE spelaion",
    )
    .await;
    ok(&*conn, "USE spelaion").await;
    assert_eq!(
        conn.current_database().await.unwrap().as_deref(),
        Some("spelaion")
    );
    ok(
        &*conn,
        "IF OBJECT_ID('dbo.bf_t') IS NOT NULL DROP TABLE dbo.bf_t; \
         CREATE TABLE dbo.bf_t (id int PRIMARY KEY, name nvarchar(50) NULL, amount decimal(10, 2)); \
         INSERT INTO dbo.bf_t VALUES (1, N'ñandú', 1.50), (2, NULL, 2.00)",
    )
    .await;
    // A batch with two results, and a rolled-back transaction that leaves nothing.
    assert_eq!(ok(&*conn, "SELECT 1 AS a; SELECT 2 AS b").await, ["1", "2"]);
    assert_eq!(
        ok(
            &*conn,
            "BEGIN TRANSACTION; INSERT INTO dbo.bf_t VALUES (3, N'x', 0); ROLLBACK; \
             SELECT COUNT(*) FROM dbo.bf_t"
        )
        .await,
        ["2"]
    );
    assert_eq!(
        conn.transaction_state().await.unwrap(),
        TransactionState::Idle
    );
    // Babelfish sends no transaction descriptor: the state comes from the server.
    ok(&*conn, "BEGIN TRANSACTION").await;
    assert_eq!(
        conn.transaction_state().await.unwrap(),
        TransactionState::Open
    );
    assert_eq!(
        conn.keep_alive().await.unwrap(),
        spelaion_driver_api::KeepAlive::InTransaction
    );
    ok(&*conn, "ROLLBACK").await;
    assert_eq!(
        conn.transaction_state().await.unwrap(),
        TransactionState::Idle
    );

    // The catalog, as Babelfish emulates SQL Server's.
    assert!(conn.list_databases().await.unwrap().len() >= 4);
    assert!(
        conn.list_schemas()
            .await
            .unwrap()
            .iter()
            .any(|s| s.name == "dbo")
    );
    assert!(
        conn.list_objects("dbo")
            .await
            .unwrap()
            .iter()
            .any(|o| o.name == "bf_t")
    );
    let table = conn.describe_table("dbo", "bf_t").await.unwrap();
    let columns: Vec<String> = table
        .columns
        .iter()
        .map(|c| format!("{} {}", c.name, c.native_type))
        .collect();
    assert_eq!(
        columns,
        ["id int", "name nvarchar(50)", "amount decimal(10,2)"]
    );
    let all = conn.describe_tables("dbo").await.unwrap();
    let all = all.expect("every table at once");
    assert!(all.contains(&table), "{all:?}");
    assert!(conn.list_server_objects().await.is_ok());

    // Bound values, as the data search sends them.
    let events: Vec<ExecEvent> = conn
        .execute_bound(
            "SELECT name FROM dbo.bf_t WHERE id = @P1",
            vec!["1".into()],
            &ExecOptions::default(),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(
        events
            .iter()
            .any(|e| matches!(e, ExecEvent::Batch(b) if b.num_rows() == 1))
    );

    // An import's rows, through the TDS bulk load (a value with a tab, and a NULL).
    let target = spelaion_driver_api::InsertTarget {
        schema: "dbo".into(),
        table: "bf_t".into(),
        columns: vec!["id".into(), "name".into(), "amount".into()],
    };
    let mut rows = spelaion_driver_api::TextRows::builder(3);
    rows.push([Some("10"), Some("tab\there"), Some("3.25")].into_iter())
        .unwrap();
    rows.push([Some("11"), None, Some("0")].into_iter())
        .unwrap();
    let inserted = conn.insert_rows(&target, rows.finish()).await;
    eprintln!("Babelfish bulk load: {inserted:?}");
    assert_eq!(inserted.unwrap(), 2);
    assert_eq!(
        ok(&*conn, "SELECT name FROM dbo.bf_t WHERE id = 10").await,
        ["tab\there"]
    );

    // No plans: the plugin says so, and the server would refuse them anyway.
    assert!(!conn.capabilities().explain);
    let plan = match conn
        .execute_plan(
            "SELECT * FROM dbo.bf_t",
            spelaion_driver_api::PlanMode::Estimated,
        )
        .await
    {
        Ok(stream) => stream.try_collect::<Vec<_>>().await.map(|_| ()),
        Err(e) => Err(e),
    };
    assert!(
        plan.as_ref().is_err_and(|e| e
            .to_string()
            .contains("not currently supported in Babelfish")),
        "{plan:?}"
    );
    assert_eq!(ok(&*conn, "SELECT 42").await, ["42"]);
}

#[tokio::test]
async fn a_cancel_stops_a_babelfish_query_and_keeps_the_session() {
    let Some(params) = params("master") else {
        return;
    };
    let conn = SqlServerDriver.connect(&params).await.unwrap();
    // No `WAITFOR` here: a query that takes long enough instead.
    let running = conn
        .execute(
            "SELECT COUNT_BIG(*) FROM sys.all_objects a CROSS JOIN sys.all_objects b \
             CROSS JOIN sys.all_objects c",
            &ExecOptions::default(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let started = std::time::Instant::now();
    conn.cancel_handle().cancel().await.unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(15), running.try_collect::<Vec<_>>())
        .await
        .expect("the cancel stopped the statement");
    eprintln!("Babelfish cancel: {ended:?} in {:?}", started.elapsed());
    match ended {
        // The login may signal its own backends: the statement alone stopped.
        Err(DriverError::Cancelled) => assert_eq!(ok(&*conn, "SELECT 7").await, ["7"]),
        // It may not (the test login may not): its session was ended, saying so, and nothing
        // more runs on it; a new one works.
        Err(DriverError::Connection(message)) => {
            assert!(message.contains("session was ended"), "{message}");
            assert!(conn.is_closed());
            let again = SqlServerDriver.connect(&params).await.unwrap();
            assert_eq!(ok(&*again, "SELECT 7").await, ["7"]);
        }
        other => panic!("{other:?}"),
    }
    // Nothing of it keeps running on the server.
    let other = SqlServerDriver.connect(&params).await.unwrap();
    let running = ok(
        &*other,
        "SELECT CAST(COUNT(*) AS int) FROM pg_catalog.pg_stat_activity \
         WHERE state = 'active' AND query LIKE 'SELECT COUNT_BIG(*) FROM sys.all_objects%'",
    )
    .await;
    assert_eq!(running, ["0"]);
}

/// A relation's details (SpelaionDB's SDB-393): Babelfish tells the partitions, the keys and the
/// triggers, and keeps `sys.sql_expression_dependencies` empty, so views and routines are said
/// untracked rather than shown as nothing.
#[tokio::test]
async fn babelfish_tells_the_details_it_records() {
    use spelaion_driver_api::DependencyKind;
    let Some(params) = params("master") else {
        return;
    };
    let conn = SqlServerDriver.connect(&params).await.unwrap();
    for sql in [
        "DROP VIEW IF EXISTS dbo.bf_det_view",
        "DROP TABLE IF EXISTS dbo.bf_det_child",
        "DROP TABLE IF EXISTS dbo.bf_det_parent",
        "DROP TABLE IF EXISTS dbo.bf_det_sales",
        "IF EXISTS (SELECT 1 FROM sys.partition_schemes WHERE name = 'bf_det_ps') DROP PARTITION SCHEME bf_det_ps",
        "IF EXISTS (SELECT 1 FROM sys.partition_functions WHERE name = 'bf_det_pf') DROP PARTITION FUNCTION bf_det_pf",
        "CREATE TABLE dbo.bf_det_parent (id int PRIMARY KEY)",
        "CREATE TABLE dbo.bf_det_child (id int PRIMARY KEY, parent int CONSTRAINT bf_det_fk REFERENCES dbo.bf_det_parent (id))",
        "CREATE VIEW dbo.bf_det_view AS SELECT id FROM dbo.bf_det_parent",
        "CREATE TRIGGER dbo.bf_det_tr ON dbo.bf_det_parent AFTER INSERT AS BEGIN SELECT 1 END",
        "CREATE PARTITION FUNCTION bf_det_pf (int) AS RANGE RIGHT FOR VALUES (2025, 2026)",
        "CREATE PARTITION SCHEME bf_det_ps AS PARTITION bf_det_pf ALL TO ([PRIMARY])",
        "CREATE TABLE dbo.bf_det_sales (y int) ON bf_det_ps (y)",
    ] {
        ok(&*conn, sql).await;
    }

    let properties = conn.object_properties("dbo", "bf_det_parent").await;
    let properties = properties.unwrap();
    for name in ["owner", "created"] {
        assert!(properties.iter().any(|p| p.name == name), "{properties:?}");
    }
    let plain = conn.table_partitions("dbo", "bf_det_parent").await;
    assert_eq!(plain.unwrap(), None);
    let sales = conn.table_partitions("dbo", "bf_det_sales").await.unwrap();
    let sales = sales.expect("partitioned");
    assert_eq!((&*sales.method, &*sales.key), ("range right", "y"));
    let bounds: Vec<_> = sales
        .partitions
        .iter()
        .map(|p| p.bound.as_deref())
        .collect();
    assert_eq!(
        bounds,
        [Some("< 2025"), Some(">= 2025 and < 2026"), Some(">= 2026")]
    );

    let parent = conn.object_dependencies("dbo", "bf_det_parent").await;
    let parent = parent.unwrap().expect("told");
    let used_by: Vec<_> = parent.used_by.iter().map(|d| (d.kind, &*d.name)).collect();
    assert_eq!(
        used_by,
        [
            (DependencyKind::ForeignKey, "bf_det_child"),
            (DependencyKind::Trigger, "bf_det_tr"),
        ]
    );
    assert!(parent.untracked.contains(&DependencyKind::View));
    assert!(!parent.untracked.contains(&DependencyKind::Table));
    let view = conn.object_dependencies("dbo", "bf_det_view").await;
    let view = view.unwrap().expect("told");
    assert!(view.uses.is_empty() && view.untracked.contains(&DependencyKind::Table));

    for sql in [
        "DROP VIEW dbo.bf_det_view",
        "DROP TABLE dbo.bf_det_child",
        "DROP TABLE dbo.bf_det_parent",
        "DROP TABLE dbo.bf_det_sales",
        "DROP PARTITION SCHEME bf_det_ps",
        "DROP PARTITION FUNCTION bf_det_pf",
    ] {
        ok(&*conn, sql).await;
    }
}
