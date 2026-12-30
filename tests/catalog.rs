//! Freeze the read contract from a consumer that sees only the public crate.

use sparsekv::catalog::{
    Catalog, CatalogError, Column, ComponentId, LogicalType, Projection, Value,
};
use sparsekv::{Deadline, Record, Revision};

#[test]
fn records_have_stable_logical_bindings() {
    let catalog = Catalog::records();
    assert_eq!(catalog.relation(), "records");
    assert_eq!(catalog.version(), 1);
    let expected = [
        Column::required("key", ComponentId::new(1), LogicalType::Binary),
        Column::required("payload", ComponentId::new(2), LogicalType::Binary),
        Column::required("revision", ComponentId::new(3), LogicalType::Revision),
        Column::optional("expires_at", ComponentId::new(4), LogicalType::Deadline),
    ];
    assert_eq!(catalog.columns(), expected);
    for column in expected {
        assert_eq!(catalog.column(&column.name), Ok(&column));
    }
}

fn project_record(
    selection: &Projection,
    key: &[u8],
    record: &Record,
) -> Result<Vec<Value>, CatalogError> {
    selection.project(&Catalog::records(), |component| match component {
        ComponentId::KEY => Some(Value::Binary(key.to_vec())),
        ComponentId::PAYLOAD => Some(Value::Binary(record.value.clone())),
        ComponentId::REVISION => Some(Value::Revision(record.revision)),
        ComponentId::EXPIRES_AT => record.expires_at.map(Value::Deadline),
        _ => panic!("unknown records binding"),
    })
}

#[test]
fn binary_record_preserves_all_revision_bits_and_request_order() {
    let record = Record {
        value: vec![0, 0xfe, 0],
        revision: Revision::new(0xfedc_ba98_7654_3210, 0x0123_4567_89ab_cdef).unwrap(),
        expires_at: Some(Deadline::from_millis(u64::MAX)),
    };
    let catalog = Catalog::records();
    let names = ["revision", "expires_at", "payload", "key"];
    let selection = catalog.projection(&names).unwrap();
    assert_eq!(selection.catalog_id(), &catalog.identity());
    assert!(selection.columns().map(|c| c.name.as_str()).eq(names));
    let row = project_record(&selection, &[0xff, 0], &record).unwrap();
    let Value::Revision(token) = &row[0] else {
        panic!("missing write token")
    };
    assert_eq!(token.to_u128(), 0xfedc_ba98_7654_3210_0123_4567_89ab_cdef);
    assert_eq!(row[1], Value::Deadline(Deadline::from_millis(u64::MAX)));
    assert_eq!(row[2], Value::Binary(vec![0, 0xfe, 0]));
    assert_eq!(row[3], Value::Binary(vec![0xff, 0]));
}

#[test]
fn keyed_selection_only_requests_payload_and_revision() {
    let catalog = Catalog::records();
    let selection = catalog.projection(&["payload", "revision"]).unwrap();
    let token = Revision::new(9, 1).unwrap();
    let mut visits = Vec::new();
    let row = selection
        .project(&catalog, |id| {
            visits.push(id);
            match id {
                ComponentId::PAYLOAD => Some(Value::Binary(vec![])),
                ComponentId::REVISION => Some(Value::Revision(token)),
                _ => panic!("read beyond projection"),
            }
        })
        .unwrap();
    assert_eq!(visits, [ComponentId::PAYLOAD, ComponentId::REVISION]);
    assert_eq!(row, [Value::Binary(vec![]), Value::Revision(token)]);
}

#[test]
fn missing_expiry_differs_from_the_zero_deadline() {
    let selection = Catalog::records().projection(&["expires_at"]).unwrap();
    let mut record = Record {
        value: vec![],
        revision: Revision::new(7, 4).unwrap(),
        expires_at: None,
    };
    assert_eq!(
        project_record(&selection, b"k", &record).unwrap(),
        [Value::Null(LogicalType::Deadline)]
    );
    record.expires_at = Some(Deadline::from_millis(0));
    assert_eq!(
        project_record(&selection, b"k", &record).unwrap(),
        [Value::Deadline(Deadline::from_millis(0))]
    );
}

const COUNT: ComponentId = ComponentId::new(10);
const OFFSET: ComponentId = ComponentId::new(11);
const FLAG: ComponentId = ComponentId::new(12);
const LABEL: ComponentId = ComponentId::new(13);
const BYTES: ComponentId = ComponentId::new(14);

fn samples() -> Catalog {
    Catalog::new(
        "samples",
        5,
        [
            Column::optional("count", COUNT, LogicalType::UInt64),
            Column::optional("offset", OFFSET, LogicalType::Int64),
            Column::optional("flag", FLAG, LogicalType::Boolean),
            Column::optional("label", LABEL, LogicalType::Text),
            Column::optional("bytes", BYTES, LogicalType::Binary),
        ],
    )
    .unwrap()
}

#[test]
fn absent_components_keep_their_types_and_present_defaults_remain_values() {
    let catalog = samples();
    let fields = catalog
        .projection(&["count", "flag", "bytes", "label"])
        .unwrap();
    let absent = fields.project(&catalog, |_| None).unwrap();
    assert_eq!(
        absent,
        [
            Value::Null(LogicalType::UInt64),
            Value::Null(LogicalType::Boolean),
            Value::Null(LogicalType::Binary),
            Value::Null(LogicalType::Text),
        ]
    );
    let present = fields
        .project(&catalog, |id| {
            Some(match id {
                COUNT => Value::UInt64(0),
                FLAG => Value::Boolean(false),
                BYTES => Value::Binary(vec![]),
                LABEL => Value::Text(String::new()),
                _ => panic!("unselected component"),
            })
        })
        .unwrap();
    assert_eq!(
        present,
        [
            Value::UInt64(0),
            Value::Boolean(false),
            Value::Binary(vec![]),
            Value::Text(String::new()),
        ]
    );
}

#[test]
fn custom_relation_preserves_integer_extremes_and_utf8_text() {
    let catalog = samples();
    let fields = catalog.projection(&["label", "offset", "count"]).unwrap();
    let row = fields
        .project(&catalog, |id| match id {
            COUNT => Some(Value::UInt64(u64::MAX)),
            OFFSET => Some(Value::Int64(i64::MIN)),
            LABEL => Some(Value::Text("size \u{03bb}".into())),
            _ => panic!("unselected component"),
        })
        .unwrap();
    assert_eq!(
        row,
        [
            Value::Text("size \u{03bb}".into()),
            Value::Int64(-9_223_372_036_854_775_808),
            Value::UInt64(18_446_744_073_709_551_615),
        ]
    );
}

#[test]
fn reject_invalid_names_at_declaration_and_lookup() {
    let catalog = Catalog::records();
    for name in [
        "", " ", "9key", "Key", "key ", "x.y", "a-b", "*", "\u{00e9}", "a\0b",
    ] {
        let field = Column::required(name, COUNT, LogicalType::UInt64);
        assert_eq!(
            Catalog::new("samples", 1, [field]),
            Err(CatalogError::InvalidIdentifier),
            "field {name:?}"
        );
        assert_eq!(
            Catalog::new(name, 1, catalog.columns().to_vec()),
            Err(CatalogError::InvalidIdentifier),
            "relation {name:?}"
        );
        assert_eq!(catalog.column(name), Err(CatalogError::InvalidIdentifier));
        assert_eq!(
            catalog.projection(&[name]),
            Err(CatalogError::InvalidIdentifier)
        );
    }
    let field = Column::required("_item2", COUNT, LogicalType::UInt64);
    let custom = Catalog::new("r_2", 0, [field.clone()]).unwrap();
    assert_eq!(custom.column("_item2"), Ok(&field));
}

#[test]
fn reject_empty_or_ambiguous_declarations() {
    let field = Column::required("count", COUNT, LogicalType::UInt64);
    let same_name = Column::optional("count", LABEL, LogicalType::Text);
    let alias = Column::required("other", COUNT, LogicalType::UInt64);
    assert_eq!(
        Catalog::new("samples", 1, []),
        Err(CatalogError::EmptyCatalog)
    );
    assert_eq!(
        Catalog::new("samples", 1, [field.clone(), same_name]),
        Err(CatalogError::DuplicateName)
    );
    assert_eq!(
        Catalog::new("samples", 1, [field, alias]),
        Err(CatalogError::DuplicateBinding(COUNT))
    );
}

#[test]
fn reject_empty_unknown_or_repeated_selections() {
    let catalog = Catalog::records();
    assert_eq!(catalog.column("hidden"), Err(CatalogError::UnknownColumn));
    assert_eq!(catalog.projection(&[]), Err(CatalogError::EmptyProjection));
    assert_eq!(
        catalog.projection(&["payload", "hidden"]),
        Err(CatalogError::UnknownColumn)
    );
    assert_eq!(
        catalog.projection(&["key", "revision", "key"]),
        Err(CatalogError::DuplicateName)
    );
}

#[test]
fn reject_missing_required_components_and_stop_before_the_next_lookup() {
    let catalog = Catalog::records();
    let fields = catalog
        .projection(&["expires_at", "payload", "revision"])
        .unwrap();
    for supplied in [None, Some(Value::Null(LogicalType::Binary))] {
        let mut visits = Vec::new();
        let mut payload = supplied;
        let result = fields.project(&catalog, |id| {
            visits.push(id);
            match id {
                ComponentId::EXPIRES_AT => Some(Value::Null(LogicalType::Deadline)),
                ComponentId::PAYLOAD => payload.take(),
                _ => panic!("continued after a missing payload"),
            }
        });
        assert_eq!(
            result,
            Err(CatalogError::MissingRequired(ComponentId::PAYLOAD))
        );
        assert_eq!(visits, [ComponentId::EXPIRES_AT, ComponentId::PAYLOAD]);
    }
}

#[test]
fn reject_implicit_conversions_and_wrongly_typed_nulls() {
    let catalog = samples();
    let fields = catalog.projection(&["count"]).unwrap();
    for supplied in [Value::Int64(0), Value::Null(LogicalType::Int64)] {
        let mut cell = Some(supplied);
        assert_eq!(
            fields.project(&catalog, |_| cell.take()),
            Err(CatalogError::TypeMismatch {
                component: COUNT,
                expected: LogicalType::UInt64,
                actual: LogicalType::Int64,
            })
        );
    }
    assert_eq!(
        Catalog::records()
            .column("revision")
            .unwrap()
            .validate(&Value::UInt64(1)),
        Err(CatalogError::TypeMismatch {
            component: ComponentId::REVISION,
            expected: LogicalType::Revision,
            actual: LogicalType::UInt64,
        })
    );
}

#[test]
fn structural_changes_invalidate_even_a_projection_of_unchanged_fields() {
    let first = samples();
    let fields = first.projection(&["bytes"]).unwrap();
    let same = samples();
    assert_eq!(same.identity(), first.identity());
    assert_eq!(
        fields.project(&same, |_| None).unwrap(),
        [Value::Null(LogicalType::Binary)]
    );

    let original = first.columns();
    let changed = |column: Column| {
        let mut columns = original.to_vec();
        columns[0] = column;
        Catalog::new("samples", 5, columns).unwrap()
    };
    for other in [
        changed(Column::optional("count", COUNT, LogicalType::Int64)),
        changed(Column::optional(
            "count",
            ComponentId::new(99),
            LogicalType::UInt64,
        )),
        changed(Column::required("count", COUNT, LogicalType::UInt64)),
        changed(Column::optional("total", COUNT, LogicalType::UInt64)),
        Catalog::new("samples", 5, original.iter().rev().cloned()).unwrap(),
        Catalog::new("samples", 5, original[1..].to_vec()).unwrap(),
        Catalog::new("other", 5, original.to_vec()).unwrap(),
        Catalog::new("samples", 6, original.to_vec()).unwrap(),
    ] {
        assert_ne!(first.identity(), other.identity());
        assert_eq!(
            fields.project(&other, |_| panic!("read from a stale schema")),
            Err(CatalogError::StaleCatalog)
        );
    }
}

#[test]
fn diagnostics_do_not_echo_values_or_rejected_identifiers() {
    let secret = Value::Text("sensitive".into());
    assert_eq!(format!("{secret:?}"), "Text(..)");
    assert_eq!(format!("{:?}", Value::Binary(vec![1, 2, 3])), "Binary(..)");
    assert_eq!(format!("{:?}", Value::Int64(-22)), "Int64(..)");
    let invalid = samples().projection(&["sensitive"]).unwrap_err();
    let mismatch = samples()
        .column("count")
        .unwrap()
        .validate(&secret)
        .unwrap_err();
    for error in [invalid, mismatch] {
        assert!(!format!("{error} {error:?}").contains("sensitive"));
    }
}
