use std::{path::Path, sync::Arc};

use turso_core::{CheckpointMode, Database, DatabaseOpts, OpenFlags, PlatformIO, StepResult, IO};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuerySummary {
    pub row_count: i64,
    pub id_sum: i64,
    pub value_bytes: i64,
}

pub fn create_turso_database(path: &Path) -> QuerySummary {
    let path = path.to_str().expect("test path is UTF-8");
    let io = Arc::new(PlatformIO::new().expect("create platform I/O"));
    let database = Database::open_file(io, path).expect("open Turso fixture");
    let writer = database.connect().expect("connect Turso fixture");
    writer.wal_auto_actions_disable();
    writer
        .execute("PRAGMA page_size=1024; CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT);")
        .expect("create fixture schema");

    let mut inserts = String::from("BEGIN;");
    for id in 1..=240 {
        inserts.push_str(&format!(
            "INSERT INTO items VALUES ({id}, 'value-{id:03}-{}');",
            "x".repeat(180)
        ));
    }
    inserts.push_str("COMMIT;");
    writer.execute(inserts).expect("insert fixture rows");
    let expected = query_summary(&database);
    let upper_bound = writer.wal_state().expect("read WAL state").max_frame;
    writer.close().expect("close fixture writer");

    let maintenance = database.connect().expect("connect checkpoint worker");
    maintenance.wal_auto_actions_disable();
    maintenance
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: Some(upper_bound),
        })
        .expect("checkpoint fixture into the main database image");
    maintenance.close().expect("close checkpoint worker");
    drop(database);
    expected
}

#[allow(dead_code)]
pub fn create_schema_heavy_turso_database(path: &Path) {
    let path = path.to_str().expect("test path is UTF-8");
    let io = Arc::new(PlatformIO::new().expect("create platform I/O"));
    let database = Database::open_file(io, path).expect("open Turso schema fixture");
    let writer = database.connect().expect("connect Turso schema fixture");
    writer.wal_auto_actions_disable();

    let mut schema = String::from("PRAGMA page_size=512; BEGIN;");
    for index in 0..96 {
        schema.push_str(&format!(
            "CREATE TABLE schema_spill_{index:03} (id INTEGER PRIMARY KEY, payload_{index:03} TEXT);\
             CREATE INDEX schema_spill_index_{index:03} ON schema_spill_{index:03}(payload_{index:03});"
        ));
    }
    schema.push_str("COMMIT;");
    writer.execute(schema).expect("create spilling schema");
    let upper_bound = writer.wal_state().expect("read WAL state").max_frame;
    writer.close().expect("close schema writer");

    let maintenance = database
        .connect()
        .expect("connect schema checkpoint worker");
    maintenance.wal_auto_actions_disable();
    maintenance
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: Some(upper_bound),
        })
        .expect("checkpoint schema fixture");
    maintenance.close().expect("close schema checkpoint worker");
}

pub fn query_turso_database(path: &Path) -> QuerySummary {
    let path = path.to_str().expect("test path is UTF-8");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().expect("create platform I/O"));
    let database =
        Database::open_file_with_flags(io, path, OpenFlags::ReadOnly, DatabaseOpts::new(), None)
            .expect("open restored Turso fixture");
    let summary = query_summary(&database);
    let connection = database.connect().expect("connect integrity check");
    let mut statement = connection
        .prepare("PRAGMA integrity_check")
        .expect("prepare integrity check");
    let result = loop {
        match statement.step().expect("step integrity check") {
            StepResult::Row => break statement.row().unwrap().get::<String>(0).unwrap(),
            StepResult::IO => database.io.step().expect("drive integrity-check I/O"),
            StepResult::Yield => {}
            other => panic!("integrity check returned {other:?}"),
        }
    };
    assert_eq!(result, "ok");
    summary
}

#[allow(dead_code)]
pub fn append_turso_row(path: &Path, id: u32) -> QuerySummary {
    let path_text = path.to_str().expect("test path is UTF-8");
    let io = Arc::new(PlatformIO::new().expect("create platform I/O"));
    let database = Database::open_file(io, path_text).expect("reopen Turso fixture");
    let writer = database.connect().expect("connect Turso fixture");
    writer.wal_auto_actions_disable();
    writer
        .execute(format!(
            "INSERT INTO items VALUES ({id}, 'value-{id:03}-{}')",
            "y".repeat(180)
        ))
        .expect("append fixture row");
    let upper_bound = writer.wal_state().expect("read WAL state").max_frame;
    writer.close().expect("close fixture writer");
    let maintenance = database.connect().expect("connect checkpoint worker");
    maintenance.wal_auto_actions_disable();
    maintenance
        .checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: Some(upper_bound),
        })
        .expect("checkpoint appended row");
    maintenance.close().expect("close checkpoint worker");
    drop(database);
    query_turso_database(path)
}

fn query_summary(database: &Arc<Database>) -> QuerySummary {
    let connection = database.connect().expect("connect fixture query");
    let mut statement = connection
        .prepare("SELECT count(*), sum(id), sum(length(value)) FROM items")
        .expect("prepare fixture query");
    loop {
        match statement.step().expect("step fixture query") {
            StepResult::Row => {
                let row = statement.row().unwrap();
                return QuerySummary {
                    row_count: row.get(0).unwrap(),
                    id_sum: row.get(1).unwrap(),
                    value_bytes: row.get(2).unwrap(),
                };
            }
            StepResult::IO => database.io.step().expect("drive fixture-query I/O"),
            StepResult::Yield => {}
            other => panic!("fixture query returned {other:?}"),
        }
    }
}
