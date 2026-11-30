use std::{path::PathBuf, sync::Arc};

use polars::prelude::{LazyCsvReader, LazyFileListReader, PlRefPath};

use crate::{
    data::common::RiskMetricsConfig,
    report::{
        io::ToSchema,
        journal::{Journal, JournalCol},
    },
};

pub(super) fn load_journal_fixture() -> Journal {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let fixture_path = PathBuf::from(manifest_dir).join("tests/fixtures/report/input/journal.csv");

    assert!(
        fixture_path.exists(),
        "Test fixture missing: {}",
        fixture_path.display()
    );

    // Load with strict schema enforcement. The journal numbers the rows, so the
    // fixture has no row ids.
    let mut schema = Arc::unwrap_or_clone(Journal::to_schema());
    schema.shift_remove(JournalCol::RowId.as_str());
    let df = LazyCsvReader::new(PlRefPath::new(
        fixture_path
            .to_str()
            .expect("Invalid UTF-8 in fixture path"),
    ))
    .with_has_header(true)
    .with_schema(Some(Arc::new(schema)))
    .with_try_parse_dates(true)
    .finish()
    .expect("Failed to create LazyFrame")
    .collect()
    .expect("Failed to collect DataFrame");

    Journal::new(&df, RiskMetricsConfig::default()).expect("Failed to create Journal")
}
