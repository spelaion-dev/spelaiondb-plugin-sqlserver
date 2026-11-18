//! SQL Server driver tests against a real server (testing/docker). Without
//! `SPELAION_TEST_MSSQL=127.0.0.1:11433` they are skipped, which does not count as tested.

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::TryStreamExt;
use spelaion_driver_api::PlanMode;
use spelaion_driver_api::{
    ConnectParams, Connection, ConstraintKind, Driver, DriverError, ExecEvent, ExecOptions,
    LogicalType, ObjectKind, SchemaObjectKind, Secret, ServerObjectKind, TlsMode, Value,
};
use spelaion_driver_sqlserver::SqlServerDriver;

const PASSWORD: &str = "Spelaion-test-1";

#[tokio::test]
async fn sqlserver_plan_cancellation_abandonment_and_preexisting_options() {
    let Some(params) = params("master") else {
        return;
    };
    let conn = SqlServerDriver.connect(&params).await.unwrap();
    let observer = SqlServerDriver.connect(&params).await.unwrap();
    let spid: u32 = tables(&*conn, "SELECT @@SPID").await[0].1[0][0]
        .parse()
        .unwrap();
    // Each test uses this private session; no test database or prior fixtures are assumed.
    run(&*conn, "set showplan_xml on").await.unwrap();
    let result = conn
        .execute_plan("SELECT 1", PlanMode::Estimated)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await;
    assert!(result.unwrap_err().to_string().contains("SHOWPLAN"));
    assert!(
        tables(&*conn, "SELECT 1").await[0].0[0]
            .0
            .contains("Showplan")
    );
    run(&*conn, "set showplan_xml off").await.unwrap();
    run(&*conn, "set statistics xml on").await.unwrap();
    let result = conn
        .execute_plan("SELECT 1", PlanMode::Estimated)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await;
    assert!(result.unwrap_err().to_string().contains("STATISTICS XML"));
    run(&*conn, "set statistics xml off").await.unwrap();

    // Cancel while a plan is queued behind a real, observed WAITFOR: that plan has not
    // started, and must not send an Attention for a nonexistent plan request.
    let running = conn
        .execute("WAITFOR DELAY '00:00:30'", &ExecOptions::default())
        .await
        .unwrap();
    wait_for_waitfor(&*observer, spid).await;
    let queued = conn
        .execute_plan("SELECT name FROM sys.objects", PlanMode::Estimated)
        .await
        .unwrap();
    conn.cancel_handle().cancel().await.unwrap();
    assert!(matches!(
        running.try_collect::<Vec<_>>().await.unwrap_err(),
        DriverError::Cancelled
    ));
    assert!(matches!(
        queued.try_collect::<Vec<_>>().await.unwrap_err(),
        DriverError::Cancelled
    ));
    assert_eq!(tables(&*conn, "SELECT 42").await[0].1[0][0], "42");

    for abandon in [false, true] {
        let stream = conn
            .execute_plan(
                "WAITFOR DELAY '00:00:30'; SELECT name FROM sys.objects",
                PlanMode::Analyze { query_result: true },
            )
            .await
            .unwrap();
        wait_for_waitfor(&*observer, spid).await;
        if abandon {
            drop(stream);
        } else {
            conn.cancel_handle().cancel().await.unwrap();
            let error =
                tokio::time::timeout(Duration::from_secs(5), stream.try_collect::<Vec<_>>())
                    .await
                    .unwrap()
                    .unwrap_err();
            assert!(matches!(error, DriverError::Cancelled), "{error:?}");
        }
        let result = tokio::time::timeout(Duration::from_secs(5), tables(&*conn, "SELECT 42"))
            .await
            .unwrap();
        assert_eq!(result[0].1[0][0], "42");
    }
}

#[tokio::test]
async fn sqlserver_plan_failed_cleanup_closes_the_dedicated_session() {
    let Some(params) = params("master") else {
        return;
    };
    let victim = SqlServerDriver.connect(&params).await.unwrap();
    let killer = SqlServerDriver.connect(&params).await.unwrap();
    let spid: u32 = tables(&*victim, "SELECT @@SPID").await[0].1[0][0]
        .parse()
        .unwrap();
    let stream = victim
        .execute_plan(
            "WAITFOR DELAY '00:00:30'; SELECT name FROM sys.objects",
            PlanMode::Analyze { query_result: true },
        )
        .await
        .unwrap();
    wait_for_waitfor(&*killer, spid).await;
    // Only the SPID just obtained from this test's dedicated connection can be terminated.
    run(&*killer, &format!("KILL {spid}")).await.unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), stream.try_collect::<Vec<_>>())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, DriverError::Connection(_)), "{error:?}");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !victim.is_closed() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(run(&*victim, "SELECT 42").await.is_err());
}

#[tokio::test]
async fn sqlserver_plan_rejects_trigger_results_that_impersonate_showplan() {
    let Some(params) = params("master") else {
        return;
    };
    let conn = SqlServerDriver.connect(&params).await.unwrap();
    run(&*conn, "USE tempdb").await.unwrap();
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let table = format!("spelaion_plan48_{}_{}", std::process::id(), nonce);
    let trigger = format!("{table}_trigger");
    run(
        &*conn,
        &format!("CREATE TABLE dbo.[{table}] (id int PRIMARY KEY)"),
    )
    .await
    .unwrap();
    let create = format!(
        "CREATE TRIGGER dbo.[{trigger}] ON dbo.[{table}] AFTER INSERT AS SELECT CAST('<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><StmtSimple StatementType=\"FAKE\"/></ShowPlanXML>' AS xml) AS [Microsoft SQL Server 2005 XML Showplan]"
    );
    run(&*conn, &create).await.unwrap();
    let outcome = conn
        .execute_plan(
            &format!("INSERT dbo.[{table}] VALUES (1)"),
            PlanMode::Analyze {
                query_result: false,
            },
        )
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await;
    let normal = run(&*conn, "SELECT 42").await;
    let cleanup = run(&*conn, &format!("DROP TABLE dbo.[{table}]")).await;
    cleanup.unwrap();
    let error = outcome.unwrap_err().to_string();
    assert!(
        error.contains("unexpected number of result sets")
            && error.contains("ANALYZE may have executed"),
        "{error}"
    );
    let events = normal.unwrap();
    let batch = events
        .iter()
        .find_map(|event| match event {
            ExecEvent::Batch(batch) => Some(batch),
            ExecEvent::Columns(_) | ExecEvent::Notice(_) | ExecEvent::Done { .. } => None,
        })
        .unwrap();
    assert_eq!(
        Value::from_array(batch.column(0).as_ref(), 0, LogicalType::Int)
            .unwrap()
            .to_string(),
        "42"
    );
}

async fn wait_for_waitfor(observer: &dyn Connection, spid: u32) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rows = tables(observer, &format!("SELECT COUNT(*) FROM sys.dm_exec_requests WHERE session_id = {spid} AND command = 'WAITFOR'")).await;
            if rows[0].1[0][0] == "1" { break; }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.expect("the dedicated session never entered WAITFOR");
}

fn params(database: &str) -> Option<ConnectParams> {
    let Ok(addr) = std::env::var("SPELAION_TEST_MSSQL") else {
        eprintln!("SPELAION_TEST_MSSQL not set: test skipped");
        return None;
    };
    let (host, port) = addr.rsplit_once(':').unwrap();
    Some(ConnectParams {
        host: host.into(),
        port: port.parse().unwrap(),
        user: "sa".into(),
        password: Some(Secret::new(PASSWORD)),
        database: database.into(),
        tls: TlsMode::Require,
        ..Default::default()
    })
}

/// A connection to the `spelaion` database, created the first time.
async fn connect() -> Option<Box<dyn Connection>> {
    let master = SqlServerDriver
        .connect(&params("master")?)
        .await
        .expect("connecting to master");
    // Tests run in parallel: a database another test just created is fine (error 1801).
    match run(
        &*master,
        "if db_id('spelaion') is null create database spelaion",
    )
    .await
    {
        Ok(_) => {}
        Err(DriverError::Database { code, .. }) if code.as_deref() == Some("1801") => {}
        Err(e) => panic!("{e:?}"),
    }
    Some(
        SqlServerDriver
            .connect(&params("spelaion")?)
            .await
            .expect("connecting to spelaion"),
    )
}

async fn run(conn: &dyn Connection, sql: &str) -> Result<Vec<ExecEvent>, DriverError> {
    conn.execute(
        sql,
        &ExecOptions {
            batch_size: 10_000,
            ..Default::default()
        },
    )
    .await?
    .try_collect()
    .await
}

/// A result set: its header (name, logical type, native type) and its rows as text.
type Table = (Vec<(String, LogicalType, String)>, Vec<Vec<String>>);

/// Every result set of a statement: its header and rows as text.
async fn tables(conn: &dyn Connection, sql: &str) -> Vec<Table> {
    let events = run(conn, sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let mut out: Vec<Table> = Vec::new();
    for event in events {
        match event {
            ExecEvent::Columns(schema) => out.push((
                schema
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.logical, c.native_type.clone()))
                    .collect(),
                Vec::new(),
            )),
            ExecEvent::Batch(batch) => {
                let (header, rows) = out.last_mut().unwrap();
                for r in 0..batch.num_rows() {
                    rows.push(
                        header
                            .iter()
                            .enumerate()
                            .map(|(i, (_, logical, _))| {
                                Value::from_array(batch.column(i).as_ref(), r, *logical)
                                    .unwrap()
                                    .to_string()
                            })
                            .collect(),
                    );
                }
            }
            ExecEvent::Notice(_) | ExecEvent::Done { .. } => {}
        }
    }
    out
}

async fn exec_all(conn: &dyn Connection, script: &str) {
    for stmt in script.split(";\n").map(str::trim).filter(|s| !s.is_empty()) {
        run(conn, stmt)
            .await
            .unwrap_or_else(|e| panic!("{stmt}: {e:?}"));
    }
}

/// Every common type through the driver: its logical type, SQL Server's name and its text.
#[tokio::test]
async fn type_zoo() {
    let Some(conn) = connect().await else { return };
    let zoo: &[(&str, LogicalType, &str, &str)] = &[
        ("cast(1 as bit)", LogicalType::Bool, "bit", "true"),
        ("cast(255 as tinyint)", LogicalType::Int, "tinyint", "255"),
        (
            "cast(-32768 as smallint)",
            LogicalType::Int,
            "smallint",
            "-32768",
        ),
        (
            "cast(2147483647 as int)",
            LogicalType::Int,
            "int",
            "2147483647",
        ),
        (
            "cast(-9223372036854775808 as bigint)",
            LogicalType::Int,
            "bigint",
            "-9223372036854775808",
        ),
        ("cast(0.1 as real)", LogicalType::Float, "real", "0.1"),
        ("cast(1.25 as float)", LogicalType::Float, "float", "1.25"),
        (
            "cast(12.50 as decimal(10,2))",
            LogicalType::Decimal,
            "decimal",
            "12.50",
        ),
        (
            "cast(-0.5 as numeric(5,1))",
            LogicalType::Decimal,
            "numeric",
            "-0.5",
        ),
        (
            "cast(12 as decimal(10,0))",
            LogicalType::Decimal,
            "decimal",
            "12",
        ),
        (
            "cast(12345678901234567890.123456789 as decimal(38,9))",
            LogicalType::Decimal,
            "decimal",
            "12345678901234567890.123456789",
        ),
        (
            "cast(1234.56 as money)",
            LogicalType::Decimal,
            "money",
            "1234.5600",
        ),
        // A nullable smallmoney travels as the same TDS type as money.
        (
            "cast(-12.3456 as smallmoney)",
            LogicalType::Decimal,
            "money",
            "-12.3456",
        ),
        (
            "cast('6F9619FF-8B86-D011-B42D-00C04FC964FF' as uniqueidentifier)",
            LogicalType::Uuid,
            "uniqueidentifier",
            "6F9619FF-8B86-D011-B42D-00C04FC964FF",
        ),
        ("N'hola ñandú'", LogicalType::Text, "nvarchar", "hola ñandú"),
        (
            "cast('abc' as varchar(10))",
            LogicalType::Text,
            "varchar",
            "abc",
        ),
        ("cast('a' as char(3))", LogicalType::Text, "char", "a  "),
        (
            "cast(N'x' as nvarchar(max))",
            LogicalType::Text,
            "nvarchar",
            "x",
        ),
        (
            "cast('<a>1</a>' as xml)",
            LogicalType::Text,
            "xml",
            "<a>1</a>",
        ),
        (
            "cast(0x00ff as varbinary(4))",
            LogicalType::Bytes,
            "varbinary",
            "\\x00ff",
        ),
        (
            "cast(0xab as binary(2))",
            LogicalType::Bytes,
            "binary",
            "\\xab00",
        ),
        (
            "cast('2024-02-29' as date)",
            LogicalType::Date,
            "date",
            "2024-02-29",
        ),
        (
            "cast('0001-01-01' as date)",
            LogicalType::Date,
            "date",
            "0001-01-01",
        ),
        (
            "cast('23:59:59.1234567' as time(7))",
            LogicalType::Text,
            "time",
            "23:59:59.1234567",
        ),
        (
            "cast('10:11:12.5' as time(3))",
            LogicalType::Text,
            "time",
            "10:11:12.500",
        ),
        (
            "cast('10:11:12' as time(0))",
            LogicalType::Text,
            "time",
            "10:11:12",
        ),
        (
            "cast('2024-01-01 10:00:00.003' as datetime)",
            LogicalType::Timestamp,
            "datetime",
            "2024-01-01 10:00:00.003",
        ),
        (
            "cast('2024-01-01 10:00:00.007' as datetime)",
            LogicalType::Timestamp,
            "datetime",
            "2024-01-01 10:00:00.007",
        ),
        // A nullable smalldatetime travels as the same TDS type as datetime.
        (
            "cast('2024-01-01 10:00:29' as smalldatetime)",
            LogicalType::Timestamp,
            "datetime",
            "2024-01-01 10:00:00",
        ),
        // datetime2 and datetimeoffset are the server's text (SDB-265): every digit of their
        // scale, and a datetimeoffset's own offset.
        (
            "cast('2024-01-01 10:00:00.5' as datetime2(3))",
            LogicalType::Text,
            "datetime2",
            "2024-01-01 10:00:00.500",
        ),
        (
            "cast('9999-12-31 23:59:59.9999999' as datetime2(7))",
            LogicalType::Text,
            "datetime2",
            "9999-12-31 23:59:59.9999999",
        ),
        (
            "cast('0001-01-01 00:00:00' as datetime2(0))",
            LogicalType::Text,
            "datetime2",
            "0001-01-01 00:00:00",
        ),
        (
            "cast('2024-01-01 10:00:00 +02:00' as datetimeoffset)",
            LogicalType::Text,
            "datetimeoffset",
            "2024-01-01 10:00:00.0000000 +02:00",
        ),
        (
            "cast('2024-01-01 01:30:00.1234567 -05:30' as datetimeoffset(7))",
            LogicalType::Text,
            "datetimeoffset",
            "2024-01-01 01:30:00.1234567 -05:30",
        ),
        (
            "cast('9999-12-31 23:59:59.99 +14:00' as datetimeoffset(2))",
            LogicalType::Text,
            "datetimeoffset",
            "9999-12-31 23:59:59.99 +14:00",
        ),
        (
            "cast(42 as sql_variant)",
            LogicalType::Native,
            "sql_variant",
            "42",
        ),
        ("cast(null as int)", LogicalType::Int, "int", "NULL"),
        (
            "cast(null as nvarchar(10))",
            LogicalType::Text,
            "nvarchar",
            "NULL",
        ),
    ];
    for (expr, logical, native, text) in zoo {
        let result = tables(&*conn, &format!("select {expr} as v")).await;
        let (header, rows) = &result[0];
        assert_eq!(
            (header[0].1, header[0].2.as_str()),
            (*logical, *native),
            "{expr}"
        );
        assert_eq!(rows[0][0], *text, "{expr}");
        // The server's own text, exactly.
        if matches!(*native, "datetime2" | "datetimeoffset" | "time") {
            let server = tables(&*conn, &format!("select convert(varchar(40), {expr}) as v")).await;
            assert_eq!(rows[0][0], server[0].1[0][0], "{expr}");
        }
    }
}

/// A column of a CLR type is named by its type (SDB-213): SpelaionDB's map reads geography's
/// latitude first and geometry's x first, from the same serialization.
#[tokio::test]
async fn clr_type_columns_are_named_by_their_type() {
    let Some(conn) = connect().await else { return };
    let results = tables(
        &*conn,
        "select geometry::Point(1, 2, 0) as m, geography::Point(2, 1, 4326) as g, \
         hierarchyid::GetRoot() as h, cast(0x01 as varbinary(10)) as b",
    )
    .await;
    let natives: Vec<(&str, LogicalType, &str)> = results[0]
        .0
        .iter()
        .map(|(name, logical, native)| (name.as_str(), *logical, native.as_str()))
        .collect();
    assert_eq!(
        natives,
        [
            ("m", LogicalType::Bytes, "geometry"),
            ("g", LogicalType::Bytes, "geography"),
            ("h", LogicalType::Bytes, "hierarchyid"),
            ("b", LogicalType::Bytes, "varbinary"),
        ]
    );
}

#[tokio::test]
async fn a_batch_returns_every_result_set() {
    let Some(conn) = connect().await else { return };
    let results = tables(
        &*conn,
        "select 1 as a; select 'x' as b, 2 as c union all select 'y', 3",
    )
    .await;
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].1, [["1"]]);
    assert_eq!(
        results[1]
            .0
            .iter()
            .map(|c| c.0.as_str())
            .collect::<Vec<_>>(),
        ["b", "c"]
    );
    assert_eq!(results[1].1, [["x", "2"], ["y", "3"]]);
}

#[tokio::test]
async fn rows_affected_only_where_it_makes_sense() {
    let Some(conn) = connect().await else { return };
    let done = |events: Vec<ExecEvent>| match events.last() {
        Some(ExecEvent::Done { rows_affected }) => *rows_affected,
        other => panic!("{other:?}"),
    };
    exec_all(&*conn, "drop table if exists smoke_counts").await;
    assert_eq!(
        done(
            run(
                &*conn,
                "create table smoke_counts (a int primary key, b nvarchar(10))"
            )
            .await
            .unwrap()
        ),
        None
    );
    assert_eq!(
        done(
            run(
                &*conn,
                "insert into smoke_counts values (1, 'x'), (2, 'y'), (3, 'z')"
            )
            .await
            .unwrap()
        ),
        Some(3)
    );
    assert_eq!(
        done(
            run(&*conn, "update smoke_counts set b = 'w' where a > 1")
                .await
                .unwrap()
        ),
        Some(2)
    );
    assert_eq!(
        done(
            run(&*conn, "delete from smoke_counts where a = 99")
                .await
                .unwrap()
        ),
        Some(0)
    );
    assert_eq!(
        done(run(&*conn, "select * from smoke_counts").await.unwrap()),
        Some(3)
    );
    // A transaction spans statements: the session keeps it.
    exec_all(&*conn, "begin tran;\ndelete from smoke_counts;\nrollback").await;
    assert_eq!(
        tables(&*conn, "select count(*) as n from smoke_counts").await[0].1,
        [["3"]]
    );
    exec_all(&*conn, "drop table smoke_counts").await;
}

#[tokio::test]
async fn errors_point_at_their_line_and_the_session_survives() {
    let Some(conn) = connect().await else { return };
    let sql = "select 1 as a\nselect * from missing_table";
    match run(&*conn, sql).await {
        Err(DriverError::Database {
            code,
            message,
            position,
            ..
        }) => {
            assert_eq!(code.as_deref(), Some("208"), "{message}");
            assert!(message.contains("missing_table"), "{message}");
            assert_eq!(position, Some(15), "the start of line 2");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(tables(&*conn, "select 1 as one").await[0].1, [["1"]]);
}

/// How long a cancelled batch may take to stop: a lost cancel fails the test here instead of
/// waiting for the batch to end on its own.
const CANCEL_LIMIT: Duration = Duration::from_secs(10);

/// Collects a batch's events, failing if it does not end within [`CANCEL_LIMIT`].
async fn finish(
    events: spelaion_driver_api::EventStream,
    what: &str,
) -> Result<Vec<ExecEvent>, DriverError> {
    tokio::time::timeout(CANCEL_LIMIT, events.try_collect())
        .await
        .unwrap_or_else(|_| panic!("{what}: the cancel was lost, the batch still runs"))
}

#[tokio::test]
async fn cancel_stops_the_batch_and_keeps_the_session() {
    let Some(conn) = connect().await else { return };
    let conn: Arc<dyn Connection> = Arc::from(conn);
    exec_all(&*conn, "set lock_timeout 1000").await;
    let cancel = conn.cancel_handle();
    let started = Instant::now();
    let events = conn
        .execute("waitfor delay '00:00:30'", &ExecOptions::default())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    cancel.cancel().await.unwrap();
    let result = finish(events, "during").await;
    assert!(matches!(result, Err(DriverError::Cancelled)), "{result:?}");
    assert!(started.elapsed() < Duration::from_secs(10));
    // Same session: its settings are still there.
    assert_eq!(
        tables(&*conn, "select @@lock_timeout as t").await[0].1,
        [["1000"]]
    );
    // A cancel with nothing running does not touch the next statement.
    conn.cancel_handle().cancel().await.unwrap();
    assert_eq!(tables(&*conn, "select 2 as two").await[0].1, [["2"]]);
}

/// A cancel that arrives while a batch still waits behind another request, or before the
/// connection's task picked it up, stops it too: it never reaches the server.
#[tokio::test]
async fn cancel_before_the_batch_starts_stops_it() {
    let Some(conn) = connect().await else { return };
    exec_all(&*conn, "create table #ran (n int)").await;
    for round in 0..5 {
        let events = conn
            .execute(
                "insert into #ran values (1); waitfor delay '00:00:30'",
                &ExecOptions::default(),
            )
            .await
            .unwrap();
        conn.cancel_handle().cancel().await.unwrap();
        let result = finish(events, &format!("before, round {round}")).await;
        assert!(matches!(result, Err(DriverError::Cancelled)), "{result:?}");
    }
    // Queued behind a running batch: both stop, and the queued one never ran.
    let running = conn
        .execute("waitfor delay '00:00:30'", &ExecOptions::default())
        .await
        .unwrap();
    let queued = conn
        .execute(
            "insert into #ran values (100); waitfor delay '00:00:30'",
            &ExecOptions::default(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    conn.cancel_handle().cancel().await.unwrap();
    for (events, what) in [(running, "running"), (queued, "queued")] {
        let result = finish(events, what).await;
        assert!(
            matches!(result, Err(DriverError::Cancelled)),
            "{what}: {result:?}"
        );
    }
    // The session goes on, and the queued batch's insert never ran.
    let ran = tables(&*conn, "select count(*) as n from #ran where n = 100").await;
    assert_eq!(ran[0].1, [["0"]]);
    // Sent right after a cancel, the next batch is not touched by it.
    assert_eq!(tables(&*conn, "select 3 as three").await[0].1, [["3"]]);
}

/// A cancel while rows stream (the response is dropped in the middle of a packet) also
/// leaves the session in step: the next statements get their own results.
#[tokio::test]
async fn cancel_while_rows_stream() {
    let Some(conn) = connect().await else { return };
    let mut events = conn
        .execute(
            "select a.object_id, a.name, b.name as other from sys.all_objects a cross join sys.all_objects b",
            &ExecOptions { batch_size: 500, ..Default::default() },
        )
        .await
        .unwrap();
    // Two batches in, while the server is still sending.
    let mut batches = 0;
    while let Some(event) = events.try_next().await.unwrap() {
        if matches!(event, ExecEvent::Batch(_)) {
            batches += 1;
            if batches == 2 {
                break;
            }
        }
    }
    conn.cancel_handle().cancel().await.unwrap();
    let rest = finish(events, "while rows stream").await;
    assert!(
        matches!(rest, Err(DriverError::Cancelled)),
        "{:?}",
        rest.map(|e| e.len())
    );
    for n in 1..=3 {
        assert_eq!(
            tables(&*conn, &format!("select {n} as n")).await[0].1,
            [[n.to_string()]]
        );
    }
}

#[tokio::test]
async fn tls_modes_and_login_errors() {
    let Some(base) = params("master") else { return };
    for tls in [TlsMode::Disable, TlsMode::Prefer, TlsMode::Require] {
        let conn = SqlServerDriver
            .connect(&ConnectParams {
                tls,
                ..base.clone()
            })
            .await
            .unwrap_or_else(|e| panic!("{tls:?}: {e:?}"));
        let encrypted = tables(
            &*conn,
            "select encrypt_option from sys.dm_exec_connections where session_id = @@spid",
        )
        .await;
        let expected = if tls == TlsMode::Disable {
            "FALSE"
        } else {
            "TRUE"
        };
        assert_eq!(encrypted[0].1[0][0], expected, "{tls:?}");
    }
    // The server's certificate is self-signed: verifying it fails, with the reason.
    match SqlServerDriver
        .connect(&ConnectParams {
            tls: TlsMode::VerifyFull,
            ..base.clone()
        })
        .await
    {
        Err(DriverError::Connection(message)) => {
            assert!(message.to_lowercase().contains("certificate"), "{message}")
        }
        other => panic!("{:?}", other.err()),
    }
    match SqlServerDriver
        .connect(&ConnectParams {
            password: Some(Secret::new("wrong")),
            ..base
        })
        .await
    {
        Err(DriverError::Database { code, .. }) => assert_eq!(code.as_deref(), Some("18456")),
        other => panic!("{:?}", other.err()),
    }
}

/// The database is per session, a script's `USE` moves it too, and a name never runs as SQL.
#[tokio::test]
async fn database_selection_is_per_session_and_tracks_use() {
    let Some(first) = connect().await else { return };
    let second = connect().await.unwrap();
    let databases = first.list_databases().await.unwrap();
    assert!(
        databases.contains(&"spelaion".to_string()) && databases.contains(&"master".to_string()),
        "{databases:?}"
    );
    assert_eq!(
        first.current_database().await.unwrap().as_deref(),
        Some("spelaion")
    );
    first.select_database("master").await.unwrap();
    assert_eq!(
        first.current_database().await.unwrap().as_deref(),
        Some("master")
    );
    assert_eq!(
        second.current_database().await.unwrap().as_deref(),
        Some("spelaion")
    );
    // Statements now run there.
    assert_eq!(
        tables(&*first, "select db_name() as d").await[0].1,
        [["master"]]
    );
    run(&*first, "use spelaion").await.unwrap();
    assert_eq!(
        first.current_database().await.unwrap().as_deref(),
        Some("spelaion")
    );
    assert!(
        first
            .select_database("missing]; use master; --")
            .await
            .is_err()
    );
    assert_eq!(
        first.current_database().await.unwrap().as_deref(),
        Some("spelaion")
    );
}

#[tokio::test]
async fn introspection_describes_tables() {
    let Some(conn) = connect().await else { return };
    exec_all(
        &*conn,
        "drop view if exists zoo.big_orders;
         drop table if exists zoo.orders;
         drop table if exists zoo.customer;
         if schema_id('zoo') is null exec('create schema zoo');
         create table zoo.customer (id int constraint customer_pk primary key, name nvarchar(80) not null default N'x' constraint customer_name unique, constraint customer_id_positive check (id > 0));
         create table zoo.orders (id int, line int, customer_id int references zoo.customer (id),
                                  total decimal(12, 2), note varchar(max), primary key (id, line));
         create index orders_total on zoo.orders (total desc);
         exec('create view zoo.big_orders as select * from zoo.orders where total > 100');
         exec sp_addextendedproperty 'MS_Description', N'Every order', 'schema', 'zoo', 'table', 'orders'",
    )
    .await;
    let schemas = conn.list_schemas().await.unwrap();
    let user: Vec<_> = schemas
        .iter()
        .filter(|s| !s.system)
        .map(|s| s.name.as_str())
        .collect();
    assert!(user.contains(&"dbo") && user.contains(&"zoo"), "{user:?}");
    assert!(schemas.iter().any(|s| s.name == "sys" && s.system));

    let objects = conn.list_objects("zoo").await.unwrap();
    let listed: Vec<_> = objects.iter().map(|o| (o.name.as_str(), o.kind)).collect();
    assert_eq!(
        listed,
        [
            ("big_orders", ObjectKind::View),
            ("customer", ObjectKind::Table),
            ("orders", ObjectKind::Table)
        ]
    );
    let customer = conn.describe_table("zoo", "customer").await.unwrap();
    assert_eq!(
        constraints(&customer),
        [
            (
                Some("customer_pk"),
                ConstraintKind::PrimaryKey,
                vec!["id"],
                "PRIMARY KEY ([id])"
            ),
            (
                Some("customer_name"),
                ConstraintKind::Unique,
                vec!["name"],
                "UNIQUE ([name])"
            ),
            (
                Some("customer_id_positive"),
                ConstraintKind::Check,
                vec![],
                "CHECK ([id]>(0))"
            ),
        ]
    );
    let orders = conn.describe_table("zoo", "orders").await.unwrap();
    assert_eq!(orders.object.comment.as_deref(), Some("Every order"));
    assert_eq!(orders.primary_key, ["id", "line"]);
    let columns: Vec<_> = orders
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.native_type.as_str(), c.nullable))
        .collect();
    assert_eq!(
        columns,
        [
            ("id", "int", false),
            ("line", "int", false),
            ("customer_id", "int", true),
            ("total", "decimal(12,2)", true),
            ("note", "varchar(max)", true)
        ]
    );
    let fk = &orders.foreign_keys[0];
    assert_eq!(
        (
            fk.columns.as_slice(),
            fk.referenced_schema.as_str(),
            fk.referenced_table.as_str()
        ),
        (&["customer_id".to_string()][..], "zoo", "customer")
    );
    let index = orders
        .indexes
        .iter()
        .find(|i| i.name == "orders_total")
        .unwrap();
    assert_eq!(
        index.definition,
        "CREATE NONCLUSTERED INDEX [orders_total] ON [zoo].[orders] ([total] DESC)"
    );
    assert!(orders.indexes.iter().any(|i| i.primary));
    let customer = conn.describe_table("zoo", "customer").await.unwrap();
    assert_eq!(customer.columns[1].default.as_deref(), Some("(N'x')"));
    assert_eq!(customer.columns[1].native_type, "nvarchar(80)");
    assert!(conn.describe_table("zoo", "missing").await.is_err());
    let version = conn.server_version().await.unwrap();
    assert!(version.starts_with("16."), "{version}");
}

/// Every table of a schema in one table's catalog queries (SpelaionDB's SDB-220) is each table
/// exactly as `describe_table` describes it: composite and
/// self-referencing keys, a key into another schema, index names that several tables share,
/// unique, check, included columns, defaults, comments, a table with no keys and names that need
/// quoting. Views are not tables.
#[tokio::test]
async fn describe_tables_is_describe_table_for_every_table() {
    let Some(conn) = connect().await else { return };
    exec_all(
        &*conn,
        "drop view if exists batched.big;
         drop table if exists batched.[the ]]lines'];
         drop table if exists batched.lonely;
         drop table if exists batched.customer;
         drop table if exists batched_other.region;
         if schema_id('batched') is null exec('create schema batched');
         if schema_id('batched_other') is null exec('create schema batched_other');
         create table batched_other.region (code char(2) constraint region_pk primary key);
         create table batched.customer (
             id int constraint batched_customer_pk primary key,
             email nvarchar(80) not null default N'x' constraint batched_email unique,
             referrer int constraint batched_referrer references batched.customer (id),
             region char(2) constraint batched_region references batched_other.region (code),
             constraint batched_positive check (id > 0));
         create index shared on batched.customer (region desc, email);
         create table batched.[the ]]lines'] (
             n int, order_id int, [the customer] int, total decimal(12, 2),
             constraint batched_lines_pk primary key (order_id, n),
             constraint batched_lines_uk unique ([the customer], n),
             constraint batched_lines_fk foreign key ([the customer])
                 references batched.customer (id),
             constraint batched_total check (total >= 0));
         create index shared on batched.[the ]]lines'] (total) include ([the customer]);
         create table batched.lonely (note varchar(max));
         exec('create view batched.big as select * from batched.customer');
         exec sp_addextendedproperty 'MS_Description', N'Every customer', 'schema', 'batched', 'table', 'customer';
         exec sp_addextendedproperty 'MS_Description', N'Where we write', 'schema', 'batched', 'table', 'customer', 'column', 'email'",
    )
    .await;
    let all = conn.describe_tables("batched").await.unwrap();
    let all = all.expect("every table at once");
    let names: Vec<_> = all.iter().map(|t| t.object.name.as_str()).collect();
    assert_eq!(names, ["customer", "lonely", "the ]lines'"]);
    for table in &all {
        let one = conn.describe_table("batched", &table.object.name).await;
        assert_eq!(*table, one.unwrap());
    }
    let (customer, lonely, lines) = (&all[0], &all[1], &all[2]);
    assert_eq!(customer.object.comment.as_deref(), Some("Every customer"));
    assert_eq!(
        customer.columns[1].comment.as_deref(),
        Some("Where we write")
    );
    let targets: Vec<_> = customer
        .foreign_keys
        .iter()
        .map(|k| (k.referenced_schema.as_str(), k.referenced_table.as_str()))
        .collect();
    assert_eq!(
        targets,
        [("batched", "customer"), ("batched_other", "region")]
    );
    // In the key's order, not the columns'.
    assert_eq!(lines.primary_key, ["order_id", "n"]);
    assert_eq!(lines.constraints[0].columns, ["order_id", "n"]);
    assert_eq!(lines.foreign_keys[0].columns, ["the customer"]);
    assert_eq!((lines.constraints.len(), lines.indexes.len()), (3, 3));
    assert!(lonely.primary_key.is_empty() && lonely.constraints.is_empty());
    // A schema that is not there has no tables, which is not "no batched read".
    assert_eq!(conn.describe_tables("missing").await.unwrap(), Some(vec![]));
}

/// Runs `body`, then `cleanup` even when the body panicked: the test servers are shared, and
/// what a failed run leaves behind breaks other tests (SpelaionDB's `tests/support`'s
/// `cleaning_up`). The cleanup is best effort; the body's own failure is the one reported.
async fn cleaning_up<T, C>(
    body: impl std::future::Future<Output = T>,
    cleanup: impl FnOnce() -> C,
) -> T
where
    C: std::future::Future<Output = ()>,
{
    use futures_util::FutureExt;
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    cleanup().await;
    match outcome {
        Ok(value) => value,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// A relation's properties, partitions and dependencies (SpelaionDB's SDB-393), read from the
/// catalog views.
#[tokio::test]
async fn object_details_are_read_from_the_catalog() {
    let Some(conn) = connect().await else { return };
    cleaning_up(details_on(&*conn), || async {
        for drop in [
            "drop view if exists det.elsewhere",
            "drop view if exists det.customer_names",
            "drop table if exists det.child",
            "drop table if exists det.orders",
            "drop table if exists det.customer",
            "if exists (select 1 from sys.partition_schemes where name = 'det_years') drop partition scheme det_years",
            "if exists (select 1 from sys.partition_functions where name = 'det_years_fn') drop partition function det_years_fn",
            "if schema_id('det') is not null drop schema det",
        ] {
            let _ = run(&*conn, drop).await;
        }
    })
    .await;
}

async fn details_on(conn: &dyn Connection) {
    exec_all(
        conn,
        "drop view if exists det.elsewhere;
         drop view if exists det.customer_names;
         drop table if exists det.child;
         drop table if exists det.orders;
         drop table if exists det.customer;
         if exists (select 1 from sys.partition_schemes where name = 'det_years') drop partition scheme det_years;
         if exists (select 1 from sys.partition_functions where name = 'det_years_fn') drop partition function det_years_fn;
         if schema_id('det') is null exec('create schema det');
         create partition function det_years_fn (int) as range right for values (2025, 2026);
         create partition scheme det_years as partition det_years_fn all to ([PRIMARY]);
         create table det.customer (id int primary key, name nvarchar(80));
         create table det.orders (id int not null, yr int not null, primary key (id, yr)) on det_years (yr);
         create table det.child (id int primary key, customer int references det.customer (id));
         exec('create view det.customer_names as select name from det.customer');
         exec('create view det.elsewhere as select n.name, o.name other from det.customer_names n cross join msdb.dbo.sysjobs o');
         exec('create trigger det.customer_touch on det.customer after update as set nocount on')",
    )
    .await;

    let properties: Vec<String> = conn
        .object_properties("det", "customer")
        .await
        .unwrap()
        .into_iter()
        .map(|p| {
            format!(
                "{}={}",
                p.name,
                if p.name == "created" || p.name == "updated" {
                    "…".into()
                } else {
                    p.value
                }
            )
        })
        .collect();
    assert_eq!(
        properties,
        ["owner=dbo", "created=…", "updated=…", "filegroup=PRIMARY"]
    );
    let partitioned: Vec<String> = conn
        .object_properties("det", "orders")
        .await
        .unwrap()
        .into_iter()
        .filter(|p| p.name == "partition_scheme")
        .map(|p| p.value)
        .collect();
    assert_eq!(partitioned, ["det_years"]);
    assert!(conn.object_properties("det", "nope").await.is_err());

    let partitioning = conn
        .table_partitions("det", "orders")
        .await
        .unwrap()
        .expect("partitioned");
    assert_eq!(
        (partitioning.method.as_str(), partitioning.key.as_str()),
        ("range right", "yr")
    );
    let bounds: Vec<(String, Option<String>)> = partitioning
        .partitions
        .iter()
        .map(|p| (p.name.clone(), p.bound.clone()))
        .collect();
    assert_eq!(
        bounds,
        [
            ("1".to_string(), Some("< 2025".to_string())),
            ("2".to_string(), Some(">= 2025 and < 2026".to_string())),
            ("3".to_string(), Some(">= 2026".to_string())),
        ]
    );
    assert_eq!(
        conn.table_partitions("det", "customer").await.unwrap(),
        None
    );

    let line = |d: &spelaion_driver_api::DependencyInfo| format!("{:?} {}", d.kind, d.name);
    let customer = conn
        .object_dependencies("det", "customer")
        .await
        .unwrap()
        .expect("SQL Server records them");
    assert_eq!(
        customer.used_by.iter().map(line).collect::<Vec<_>>(),
        [
            "View customer_names",
            "ForeignKey child",
            "Trigger customer_touch"
        ]
    );
    let view = conn
        .object_dependencies("det", "customer_names")
        .await
        .unwrap()
        .expect("told");
    assert_eq!(
        view.uses.iter().map(line).collect::<Vec<_>>(),
        ["Table customer"]
    );
    assert_eq!(
        view.used_by.iter().map(line).collect::<Vec<_>>(),
        ["View elsewhere"]
    );
    // An object of another database has no id here: it is told by its name, not left out.
    let elsewhere = conn
        .object_dependencies("det", "elsewhere")
        .await
        .unwrap()
        .expect("told");
    assert_eq!(
        elsewhere.uses.iter().map(line).collect::<Vec<_>>(),
        ["View customer_names", "Other sysjobs"]
    );
    assert_eq!(elsewhere.uses[1].detail.as_deref(), Some("in msdb"));
    let child = conn
        .object_dependencies("det", "child")
        .await
        .unwrap()
        .expect("told");
    assert_eq!(
        child.uses.iter().map(line).collect::<Vec<_>>(),
        ["Table customer"]
    );
    assert!(conn.object_dependencies("det", "nope").await.is_err());
}

#[tokio::test]
async fn explorer_lists_routines_sequences_triggers_synonyms_and_types() {
    let Some(conn) = connect().await else { return };
    let cleanup = [
        "drop synonym if exists explorer.syn",
        "drop table if exists explorer.t",
        "drop function if exists explorer.add1",
        "drop function if exists explorer.rows",
        "drop procedure if exists explorer.noop",
        "drop sequence if exists explorer.seq1",
        "drop type if exists explorer.posint",
        "drop type if exists explorer.pairs",
    ];
    for sql in cleanup {
        run(&*conn, sql).await.unwrap();
    }
    for sql in [
        "if schema_id('explorer') is null exec('create schema explorer')",
        "create function explorer.add1(@a int) returns int as begin return @a + 1 end",
        "exec sp_addextendedproperty 'MS_Description', 'adds one', 'SCHEMA', 'explorer', 'FUNCTION', 'add1'",
        "create function explorer.rows() returns table as return select 1 as x",
        "create procedure explorer.noop as select 1",
        "create sequence explorer.seq1 as bigint start with 5 increment by 2",
        "create table explorer.t (id int)",
        "create trigger explorer.t_ins on explorer.t after insert as select 1",
        "create synonym explorer.syn for explorer.t",
        "create type explorer.posint from int not null",
        "create type explorer.pairs as table (id int not null, name nvarchar(50))",
    ] {
        run(&*conn, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }

    let objects = conn.list_schema_objects("explorer").await.unwrap();
    let listed: Vec<_> = objects
        .iter()
        .map(|o| (o.name.as_str(), o.kind, o.detail.as_deref()))
        .collect();
    assert_eq!(
        listed,
        [
            ("add1", SchemaObjectKind::Function, None),
            ("noop", SchemaObjectKind::Procedure, None),
            ("pairs", SchemaObjectKind::Type, Some("TABLE")),
            ("posint", SchemaObjectKind::Type, Some("int")),
            ("rows", SchemaObjectKind::Function, None),
            ("seq1", SchemaObjectKind::Sequence, None),
            ("syn", SchemaObjectKind::Synonym, Some("[explorer].[t]")),
            ("t_ins", SchemaObjectKind::Trigger, Some("t")),
        ]
    );
    assert_eq!(objects[0].comment.as_deref(), Some("adds one"));

    let definition = |i: usize| conn.object_definition(&objects[i]);
    assert_eq!(
        definition(0).await.unwrap(),
        "create function explorer.add1(@a int) returns int as begin return @a + 1 end;"
    );
    assert_eq!(
        definition(1).await.unwrap(),
        "create procedure explorer.noop as select 1;"
    );
    assert_eq!(
        definition(2).await.unwrap(),
        "CREATE TYPE explorer.pairs AS TABLE (\n    id int NOT NULL,\n    name nvarchar(50) NULL\n);"
    );
    assert_eq!(
        definition(3).await.unwrap(),
        "CREATE TYPE explorer.posint FROM int NOT NULL;"
    );
    assert_eq!(
        definition(5).await.unwrap(),
        "CREATE SEQUENCE [explorer].[seq1] AS bigint START WITH 5 INCREMENT BY 2 \
         MINVALUE -9223372036854775808 MAXVALUE 9223372036854775807 NO CYCLE;"
    );
    assert_eq!(
        definition(6).await.unwrap(),
        "CREATE SYNONYM [explorer].[syn] FOR [explorer].[t];"
    );
    assert_eq!(
        definition(7).await.unwrap(),
        "create trigger explorer.t_ins on explorer.t after insert as select 1;"
    );
    let mut missing = objects[0].clone();
    missing.name = "nope".into();
    assert!(conn.object_definition(&missing).await.is_err());

    let server = conn.list_server_objects().await.unwrap();
    let has = |name: &str, kind| server.iter().any(|o| o.name == name && o.kind == kind);
    assert!(has("sa", ServerObjectKind::Login), "{server:?}");
    assert!(has("dbo", ServerObjectKind::User), "{server:?}");
    // The fixed roles, built-in users and internal logins are marked as system objects.
    let system = |name: &str| server.iter().find(|o| o.name == name).map(|o| o.system);
    assert_eq!(system("db_owner"), Some(true), "{server:?}");
    assert_eq!(system("guest"), Some(true), "{server:?}");
    assert_eq!(system("dbo"), Some(false), "{server:?}");
    assert_eq!(system("sa"), Some(false), "{server:?}");
    assert!(
        server
            .iter()
            .filter(|o| o.name.starts_with("##"))
            .all(|o| o.system)
    );

    for sql in cleanup {
        run(&*conn, sql).await.unwrap();
    }
}

/// (name, kind, columns, definition) of each constraint, to compare in one go.
fn constraints(
    table: &spelaion_driver_api::TableInfo,
) -> Vec<(Option<&str>, ConstraintKind, Vec<&str>, &str)> {
    table
        .constraints
        .iter()
        .map(|c| {
            (
                c.name.as_deref(),
                c.kind,
                c.columns.iter().map(String::as_str).collect(),
                c.definition.as_str(),
            )
        })
        .collect()
}

#[tokio::test]
async fn server_side_filters_keep_what_the_filter_keeps() {
    let Some(conn) = connect().await else { return };
    let quote = |name: &str| format!("[{}]", name.replace(']', "]]"));
    let schema = "like_probe";
    let drop = || async {
        for name in TRICKY_NAMES {
            run(
                &*conn,
                &format!("drop table if exists {schema}.{}", quote(name)),
            )
            .await
            .unwrap();
            run(
                &*conn,
                &format!(
                    "drop sequence if exists {schema}.{}",
                    quote(&format!("{name}_seq"))
                ),
            )
            .await
            .unwrap();
        }
    };
    drop().await;
    run(
        &*conn,
        &format!("if schema_id('{schema}') is null exec('create schema {schema}')"),
    )
    .await
    .unwrap();
    for name in TRICKY_NAMES {
        run(
            &*conn,
            &format!("create table {schema}.{} (id int)", quote(name)),
        )
        .await
        .unwrap();
        run(
            &*conn,
            &format!("create sequence {schema}.{}", quote(&format!("{name}_seq"))),
        )
        .await
        .unwrap();
    }
    server_side_keeps_what_rust_keeps(&*conn, schema).await;
    let got: Vec<String> = conn
        .list_schemas_matching(&spelaion_driver_api::NameFilter {
            include: vec!["LIKE_*".into(), "DB?".into()],
            exclude: vec![],
        })
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert_eq!(got, ["dbo", schema]);
    drop().await;
}

/// Filters whose patterns are hard to send to a server (ADR-025): a literal `_` and `%`, the
/// escape character, a non-ASCII letter whose case differs, `?` and an exclude-only filter.
fn tricky_filters() -> Vec<spelaion_driver_api::NameFilter> {
    let filter = |include: &[&str], exclude: &[&str]| spelaion_driver_api::NameFilter {
        include: include.iter().map(|p| p.to_string()).collect(),
        exclude: exclude.iter().map(|p| p.to_string()).collect(),
    };
    vec![
        filter(&["tenant_*"], &[]),
        filter(&["tenant\\%*"], &[]),
        filter(&["ñame*"], &[]),
        filter(&["t?nant*"], &[]),
        filter(&["wow!*"], &[]),
        filter(&[], &["*_a", "wow!*"]),
        filter(&["*"], &["ñ*"]),
        filter(&["nothing_matches_this"], &[]),
    ]
}

/// The names created by each test for [`tricky_filters`].
const TRICKY_NAMES: [&str; 6] = [
    "Tenant_A", "tenantXb", "tenant%c", "ÑAME_1", "plain", "wow!x",
];

/// Narrowed on the server or only in Rust, the same names come back.
async fn server_side_keeps_what_rust_keeps(conn: &dyn Connection, schema: &str) {
    let all_objects = conn.list_objects(schema).await.unwrap();
    let all_others = conn.list_schema_objects(schema).await.unwrap();
    for filter in tricky_filters() {
        let names = |items: Vec<String>| {
            let mut items = items;
            items.sort();
            items
        };
        let expected = names(
            all_objects
                .iter()
                .filter(|o| filter.matches(&o.name))
                .map(|o| o.name.clone())
                .collect(),
        );
        let got = names(
            conn.list_objects_matching(schema, &filter)
                .await
                .unwrap_or_else(|e| panic!("{filter:?}: {e}"))
                .into_iter()
                .map(|o| o.name)
                .collect(),
        );
        assert_eq!(got, expected, "objects, {filter:?}");
        let expected = names(
            all_others
                .iter()
                .filter(|o| filter.matches(&o.name))
                .map(|o| o.name.clone())
                .collect(),
        );
        let got = names(
            conn.list_schema_objects_matching(schema, &filter)
                .await
                .unwrap_or_else(|e| panic!("{filter:?}: {e}"))
                .into_iter()
                .map(|o| o.name)
                .collect(),
        );
        assert_eq!(got, expected, "schema objects, {filter:?}");
    }
    // The filters do something: each name is found by the one meant for it.
    let only = |pattern: &str| spelaion_driver_api::NameFilter {
        include: vec![pattern.into()],
        exclude: vec![],
    };
    for (pattern, name) in [
        ("tenant_*", "Tenant_A"),
        ("tenant\\%*", "tenant%c"),
        ("ñame*", "ÑAME_1"),
        ("wow!*", "wow!x"),
    ] {
        let got: Vec<String> = conn
            .list_objects_matching(schema, &only(pattern))
            .await
            .unwrap()
            .into_iter()
            .map(|o| o.name)
            .collect();
        assert_eq!(got, [name], "{pattern}");
    }
}

#[tokio::test]
async fn generated_ddl_recreates_tables_and_views() {
    let Some(conn) = connect().await else { return };
    let cleanup = [
        "drop view if exists ddl.big",
        "drop table if exists ddl.lines",
        "drop table if exists ddl.customer",
    ];
    for sql in cleanup {
        run(&*conn, sql).await.unwrap();
    }
    for sql in [
        "if schema_id('ddl') is null exec('create schema ddl')",
        "create table ddl.customer (id int constraint customer_pk primary key, email nvarchar(80) not null constraint customer_email unique)",
        "create table ddl.lines (
             id bigint identity(10, 5) constraint lines_pk primary key,
             customer_id int not null,
             qty int not null constraint lines_qty_default default 1,
             price decimal(12, 2),
             total as (qty * price) persisted,
             note varchar(max),
             constraint lines_qty_positive check (qty > 0),
             constraint lines_customer foreign key (customer_id) references ddl.customer (id) on delete cascade
         )",
        "create index lines_qty on ddl.lines (qty desc) include (note) where qty > 1",
        "exec sp_addextendedproperty 'MS_Description', N'it''s the lines', 'schema', 'ddl', 'table', 'lines'",
        "exec sp_addextendedproperty 'MS_Description', N'how many', 'schema', 'ddl', 'table', 'lines', 'column', 'qty'",
        "create view ddl.big as select id, qty from ddl.lines where qty > 10",
    ] {
        run(&*conn, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    let dialect = spelaion_driver_sqlserver::SqlServerDialect;
    let big = conn.relation_definition("ddl", "big").await.unwrap();
    assert_eq!(
        big,
        "create view ddl.big as select id, qty from ddl.lines where qty > 10;"
    );
    run(&*conn, "drop view ddl.big").await.unwrap();
    let lines = ddl_round_trip(&*conn, &dialect, "ddl", "lines", "drop table ddl.lines").await;
    for expected in [
        "IDENTITY(10, 5) NOT NULL",
        "AS ([qty]*[price]) PERSISTED",
        "CONSTRAINT lines_qty_default DEFAULT ((1)) NOT NULL",
        "ON DELETE CASCADE",
        "INCLUDE (note) WHERE ([qty]>(1));",
        "@value = N'it''s the lines'",
    ] {
        assert!(lines.contains(expected), "{expected}\n{lines}");
    }
    run(&*conn, "drop table ddl.lines").await.unwrap();
    ddl_round_trip(
        &*conn,
        &dialect,
        "ddl",
        "customer",
        "drop table ddl.customer",
    )
    .await;
    for sql in cleanup {
        run(&*conn, sql).await.unwrap();
    }
}

/// "Generate DDL" round trip: the DDL of `table`, run after `drop`, creates the same table
/// (columns, keys, constraints, foreign keys, indexes and comment). Returns the DDL.
async fn ddl_round_trip(
    conn: &dyn Connection,
    dialect: &dyn spelaion_driver_api::Dialect,
    schema: &str,
    table: &str,
    drop: &str,
) -> String {
    let before = conn.describe_table(schema, table).await.unwrap();
    let ddl = conn
        .relation_definition(schema, table)
        .await
        .unwrap_or_else(|e| panic!("{table}: {e}"));
    assert!(ddl.ends_with(';'), "{ddl}");
    run(conn, drop)
        .await
        .unwrap_or_else(|e| panic!("{drop}: {e:?}"));
    for span in dialect.split_statements(&ddl) {
        let statement = span.text(&ddl);
        run(conn, statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}\n→ {e:?}\n\n{ddl}"));
    }
    let after = conn.describe_table(schema, table).await.unwrap();
    assert_eq!(after.columns, before.columns, "{ddl}");
    assert_eq!(after.primary_key, before.primary_key, "{ddl}");
    assert_eq!(after.constraints, before.constraints, "{ddl}");
    assert_eq!(after.foreign_keys, before.foreign_keys, "{ddl}");
    assert_eq!(after.indexes, before.indexes, "{ddl}");
    assert_eq!(after.object.comment, before.object.comment, "{ddl}");
    assert_eq!(after.object.kind, before.object.kind, "{ddl}");
    ddl
}

#[tokio::test]
async fn procedure_calls_pass_inputs_and_collect_outputs() {
    let Some(conn) = connect().await else { return };
    for sql in [
        "drop procedure if exists call_probe.calc",
        "drop procedure if exists call_probe.nothing",
        "if schema_id('call_probe') is null exec('create schema call_probe')",
        "create procedure call_probe.calc @a int, @b int output, @c varchar(10) output \
         as begin set @b = @b + @a; set @c = concat('x', @a) end",
        "create procedure call_probe.nothing as select 1 as one",
    ] {
        run(&*conn, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    let objects = conn.list_schema_objects("call_probe").await.unwrap();
    let find = |name: &str| objects.iter().find(|o| o.name == name).unwrap().clone();
    let call = conn.procedure_call(&find("calc")).await.unwrap();
    assert_eq!(
        call,
        "DECLARE @b int = :b\nDECLARE @c varchar(10) = :c\n\
         EXEC call_probe.calc @a = :a, @b = @b OUTPUT, @c = @c OUTPUT\nSELECT @b AS b, @c AS c"
    );
    let filled = call
        .replace(":a", "1")
        .replace(":b", "2")
        .replace(":c", "NULL");
    // One batch: the editor's splitter keeps it whole (no semicolons).
    let dialect = spelaion_driver_sqlserver::SqlServerDialect;
    assert_eq!(
        spelaion_driver_api::Dialect::split_statements(&dialect, &filled).len(),
        1
    );
    let results = tables(&*conn, &filled).await;
    assert_eq!(results.last().unwrap().1, [["3", "x1"]]);
    assert_eq!(
        conn.procedure_call(&find("nothing")).await.unwrap(),
        "EXEC call_probe.nothing"
    );
    run(&*conn, "drop procedure call_probe.calc").await.unwrap();
    run(&*conn, "drop procedure call_probe.nothing")
        .await
        .unwrap();
}

#[tokio::test]
async fn keep_alives_answer_and_say_when_a_transaction_is_open() {
    use spelaion_driver_api::KeepAlive;
    let Some(conn) = connect().await else { return };
    assert_eq!(conn.keep_alive().await.unwrap(), KeepAlive::Alive);
    run(&*conn, "begin transaction").await.unwrap();
    assert_eq!(conn.keep_alive().await.unwrap(), KeepAlive::InTransaction);
    run(&*conn, "rollback").await.unwrap();
    assert_eq!(conn.keep_alive().await.unwrap(), KeepAlive::Alive);
}

#[tokio::test]
async fn keep_alive_pauses_after_a_dropped_batch_with_a_transaction() {
    use spelaion_driver_api::KeepAlive;
    let Some(conn) = connect().await else { return };
    let events = conn.execute(
        "begin transaction; select top (1000) a.object_id from sys.all_objects a cross join sys.all_objects b",
        &ExecOptions { batch_size: 1, ..Default::default() },
    ).await.unwrap();
    drop(events);
    assert_eq!(conn.keep_alive().await.unwrap(), KeepAlive::InTransaction);
    run(&*conn, "rollback").await.unwrap();
}

/// A cancelled batch that began or ended a transaction before it was stopped (SDB-458): the
/// response the cancel drops carries the transaction's ENVCHANGE. The session must not keep
/// the old TDS transaction descriptor, which SQL Server refuses with error 3989 on every
/// request: the next query runs with the transaction state reported as the server has it.
#[tokio::test]
async fn a_cancel_after_begin_or_commit_keeps_the_transaction_descriptor() {
    use spelaion_driver_api::{KeepAlive, TransactionState};
    let Some(conn) = connect().await else { return };
    let Some(observer) = connect().await else {
        return;
    };
    let spid: u32 = tables(&*conn, "select @@spid").await[0].1[0][0]
        .parse()
        .unwrap();

    // Begun before the wait: the transaction stays open after the cancel.
    let events = conn
        .execute(
            "begin transaction; waitfor delay '00:00:05'",
            &ExecOptions::default(),
        )
        .await
        .unwrap();
    wait_for_waitfor(&*observer, spid).await;
    conn.cancel_handle().cancel().await.unwrap();
    let result = finish(events, "begin, then wait").await;
    assert!(matches!(result, Err(DriverError::Cancelled)), "{result:?}");
    assert_eq!(
        tables(&*conn, "select @@trancount as n").await[0].1,
        [["1"]]
    );
    assert_eq!(
        conn.transaction_state().await.unwrap(),
        TransactionState::Open
    );
    assert_eq!(conn.keep_alive().await.unwrap(), KeepAlive::InTransaction);

    // Ended before the wait: no transaction is left, and none is reported.
    let events = conn
        .execute("commit; waitfor delay '00:00:05'", &ExecOptions::default())
        .await
        .unwrap();
    wait_for_waitfor(&*observer, spid).await;
    conn.cancel_handle().cancel().await.unwrap();
    let result = finish(events, "commit, then wait").await;
    assert!(matches!(result, Err(DriverError::Cancelled)), "{result:?}");
    assert_eq!(
        tables(&*conn, "select @@trancount as n").await[0].1,
        [["0"]]
    );
    assert_eq!(
        conn.transaction_state().await.unwrap(),
        TransactionState::Idle
    );
    assert_eq!(conn.keep_alive().await.unwrap(), KeepAlive::Alive);

    // The batches as written in SDB-458, cancelled around the moment each ends: whatever the
    // cancel stops, the next query runs (or the session is reported lost), never error 3989.
    for (setup, batch) in [
        (None, "begin transaction; waitfor delay '00:00:01'"),
        (
            Some("begin transaction"),
            "waitfor delay '00:00:01'; commit",
        ),
    ] {
        for wait_ms in [900, 950, 980, 1000, 1020, 1050, 1100] {
            if let Some(setup) = setup {
                run(&*conn, setup).await.unwrap();
            }
            let events = conn.execute(batch, &ExecOptions::default()).await.unwrap();
            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
            conn.cancel_handle().cancel().await.unwrap();
            let _ = finish(events, batch).await;
            match run(&*conn, "select @@trancount as n").await {
                Ok(_) => {}
                Err(DriverError::Connection(_)) => return,
                Err(e) => panic!("{batch}, cancelled after {wait_ms} ms: {e:?}"),
            }
            let open = tables(&*conn, "select @@trancount as n").await[0].1[0][0] != "0";
            let state = conn.transaction_state().await.unwrap();
            assert_eq!(
                state,
                if open {
                    TransactionState::Open
                } else {
                    TransactionState::Idle
                },
                "{batch}, cancelled after {wait_ms} ms"
            );
            if open {
                run(&*conn, "rollback").await.unwrap();
            }
            assert_eq!(
                conn.transaction_state().await.unwrap(),
                TransactionState::Idle
            );
        }
    }
}

#[tokio::test]
async fn a_session_the_server_ended_is_a_connection_error() {
    let Some(conn) = connect().await else { return };
    let Some(admin) = connect().await else { return };
    let spid = tables(&*conn, "select @@spid").await[0].1[0][0].clone();
    run(&*admin, &format!("kill {spid}")).await.unwrap();
    match conn.keep_alive().await {
        Err(DriverError::Connection(_)) => {}
        other => panic!("expected a connection error: {other:?}"),
    }
}

/// A column of bytes loads every byte as it is into `varbinary`, through a `varbinary(max)`
/// staging column, the empty bytes and NULL apart; rows of text only into the same table still
/// load through their own staging table (SDB-464).
#[tokio::test]
async fn insert_rows_loads_bytes_as_they_are() {
    use spelaion_driver_api::{Cell, ColumnKind, InsertTarget, TextRows};
    let Some(conn) = connect().await else { return };
    assert!(conn.capabilities().insert_bytes);
    let table = format!("bytes_{}", std::process::id());
    exec_all(
        &*conn,
        &format!(
            "if object_id('{table}') is not null drop table {table};\n\
             create table {table} (id int, data varbinary(max), short varbinary(300))"
        ),
    )
    .await;
    let every: Vec<u8> = (0..=255).collect();
    let kinds = [ColumnKind::Text, ColumnKind::Bytes, ColumnKind::Bytes];
    let mut rows = TextRows::builder_with(&kinds);
    rows.push_cells([
        Some(Cell::Text("1")),
        Some(Cell::Bytes(&every)),
        Some(Cell::Bytes(&every)),
    ])
    .unwrap();
    rows.push_cells([
        Some(Cell::Text("2")),
        Some(Cell::Bytes(&[])),
        Some(Cell::Bytes(&[])),
    ])
    .unwrap();
    rows.push_cells([Some(Cell::Text("3")), None, None])
        .unwrap();
    let target = InsertTarget {
        schema: "dbo".into(),
        table: table.clone(),
        columns: vec!["id".into(), "data".into(), "short".into()],
    };
    assert_eq!(conn.insert_rows(&target, rows.finish()).await.unwrap(), 3);
    // Text only, into the same table: `id` alone.
    let text = TextRows::from_rows(1, &[vec![Some("4".into())]]).unwrap();
    let ids = InsertTarget {
        columns: vec!["id".into()],
        ..target.clone()
    };
    assert_eq!(conn.insert_rows(&ids, text).await.unwrap(), 1);
    let hex: String = every.iter().map(|b| format!("{b:02X}")).collect();
    let read = tables(
        &*conn,
        &format!(
            "select id, isnull(convert(varchar(max), data, 2), 'NULL') as d, \
             isnull(convert(varchar(max), short, 2), 'NULL') as s from {table} order by id"
        ),
    )
    .await;
    assert_eq!(
        read[0].1,
        [
            vec!["1".to_string(), hex.clone(), hex],
            vec!["2".into(), String::new(), String::new()],
            vec!["3".into(), "NULL".into(), "NULL".into()],
            vec!["4".into(), "NULL".into(), "NULL".into()],
        ]
    );
    exec_all(&*conn, &format!("drop table {table}")).await;
}
