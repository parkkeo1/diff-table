use crate::data::{Column, Field, RowWriter, Value};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Float32Type, Float64Type, Int32Type, Int64Type, Time32MillisecondType,
    TimestampMicrosecondType,
};
use arrow_ipc::reader::StreamReader;

use super::*;
use crate::view::client::Rows;

const REGIONS: DictionaryId = DictionaryId::new(3);

fn every_type() -> Schema {
    let col = |name: &str, dtype| Column::new(Field::new(name, dtype, true));
    Schema::new(vec![
        col("none", DataType::Null),
        col("flag", DataType::Boolean),
        col("small", DataType::Int32),
        col("big", DataType::Int64),
        col("ratio", DataType::Float32),
        col("price", DataType::Float64),
        col("note", DataType::String),
        Column::with_dictionary(Field::new("region", DataType::String, true), REGIONS),
        col("side", DataType::Enum(vec!["BUY".into(), "SELL".into()])),
        col("day", DataType::Date),
        col("at", DataType::Time(TimeUnit::Milliseconds)),
        col(
            "stamp",
            DataType::Datetime {
                unit: TimeUnit::Microseconds,
                time_zone: Some("UTC".into()),
            },
        ),
        col("sizes", DataType::List(Box::new(DataType::Float64))),
        Column::with_dictionary(
            Field::new("greeks", DataType::Map(Box::new(DataType::Float64)), true),
            REGIONS,
        ),
    ])
    .expect("valid columns")
}

fn dictionaries() -> Arc<Dictionaries> {
    let dicts = Dictionaries::new();
    let d = dicts.get_or_insert_with(REGIONS, || Dictionary::new(REGIONS));
    d.learn(7, Arc::from(&b"east"[..]));
    d.learn(9, Arc::from(&b"delta"[..]));
    Arc::new(dicts)
}

/// Returns a row of `every_type` with a value in each column, and a row of nulls.
fn rows() -> (Vec<u8>, Vec<u8>) {
    let mut w = RowWriter::new(14);
    w.null();
    w.int(1);
    w.int(-5);
    w.int(1 << 40);
    w.float(0.5);
    w.float(101.25);
    w.bytes(b"hello");
    w.dict(7);
    w.int(1);
    w.int(19_000);
    w.int(3_600_000);
    w.int(1_700_000_000_000_000);
    w.value(&Value::List(vec![Some(Value::Float(1.5)), None]));
    w.value(&Value::Map(vec![(
        Value::Dict(9),
        Some(Value::Float(0.25)),
    )]));
    let full = w.finish().to_vec();
    w.clear();
    for _ in 0..14 {
        w.null();
    }
    (full, w.finish().to_vec())
}

fn read(ipc: &[u8]) -> RecordBatch {
    let mut reader = StreamReader::try_new(ipc, None).expect("a stream");
    let batch = reader.next().expect("one batch").expect("a valid batch");
    assert!(reader.next().is_none(), "one batch");
    batch
}

#[test]
fn every_type_encodes_and_reads_back() {
    let encoder = Encoder::new(every_type(), dictionaries());
    let (full, nulls) = rows();
    let ipc = encoder
        .ipc([(&b"k1"[..], &full[..]), (b"k2", &nulls[..])].into_iter())
        .expect("encodes");
    let batch = read(&ipc);
    assert_eq!(batch.num_rows(), 2);
    let col = |name: &str| batch.column_by_name(name).expect("a column");
    assert_eq!(col(KEY_COLUMN).as_binary::<i32>().value(1), b"k2");
    assert_eq!(col("none").logical_null_count(), 2);
    assert!(col("flag").as_boolean().value(0));
    assert_eq!(col("small").as_primitive::<Int32Type>().value(0), -5);
    assert_eq!(col("big").as_primitive::<Int64Type>().value(0), 1 << 40);
    assert_eq!(col("ratio").as_primitive::<Float32Type>().value(0), 0.5);
    assert_eq!(col("price").as_primitive::<Float64Type>().value(0), 101.25);
    assert_eq!(col("note").as_string::<i32>().value(0), "hello");
    let region = col("region");
    let region = region.as_dictionary::<UInt32Type>();
    assert_eq!(region.values().as_string::<i32>().value(0), "east");
    assert_eq!(region.values().len(), 1, "only the strings of the batch");
    let side = col("side");
    let side = side.as_dictionary::<UInt32Type>();
    assert_eq!(side.keys().value(0), 1);
    assert_eq!(side.values().as_string::<i32>().value(1), "SELL");
    assert_eq!(col("day").as_primitive::<Date32Type>().value(0), 19_000);
    assert_eq!(
        col("at").as_primitive::<Time32MillisecondType>().value(0),
        3_600_000
    );
    let stamp = col("stamp");
    assert_eq!(
        stamp.as_primitive::<TimestampMicrosecondType>().timezone(),
        Some("UTC")
    );
    let sizes = col("sizes");
    let sizes = sizes.as_list::<i32>().value(0);
    let sizes = sizes.as_primitive::<Float64Type>();
    assert_eq!(
        (sizes.len(), sizes.value(0), sizes.is_null(1)),
        (2, 1.5, true)
    );
    let greeks = col("greeks");
    let entry = greeks.as_map().value(0);
    assert_eq!(entry.column(0).as_string::<i32>().value(0), "delta");
    assert_eq!(entry.column(1).as_primitive::<Float64Type>().value(0), 0.25);
    // Every column of the second row is null.
    for name in [
        "flag", "small", "note", "region", "side", "stamp", "sizes", "greeks",
    ] {
        assert!(col(name).is_null(1), "{name} is null");
    }
}

#[test]
fn a_value_that_does_not_fit_fails_with_its_column() {
    let schema =
        |dtype| Schema::new(vec![Column::new(Field::new("x", dtype, true))]).expect("valid");
    let one = |write: &dyn Fn(&mut RowWriter)| {
        let mut w = RowWriter::new(1);
        write(&mut w);
        w.finish().to_vec()
    };
    let row = one(&|w| w.int(1 << 40));
    let err = Encoder::new(schema(DataType::Int32), Arc::default())
        .batch([(&b"k"[..], &row[..])].into_iter())
        .expect_err("out of range");
    assert!(matches!(err, EncodeError::OutOfRange { column, .. } if column == "x"));

    let row = one(&|w| w.dict(5));
    let dict = Schema::new(vec![Column::with_dictionary(
        Field::new("x", DataType::String, true),
        REGIONS,
    )])
    .expect("valid");
    let err = Encoder::new(dict, dictionaries())
        .batch([(&b"k"[..], &row[..])].into_iter())
        .expect_err("no string");
    assert!(matches!(err, EncodeError::UnknownString { id: 5, .. }));
}

#[test]
fn rows_that_many_viewports_share_encode_once() {
    let encoder = Arc::new(Encoder::new(every_type(), dictionaries()));
    let (full, _) = rows();
    let rows = Rows::new(vec![(Arc::from(&b"k"[..]), Arc::from(&full[..]))], &encoder);
    let other = rows.clone();
    let a = rows.parts().expect("encodes");
    let b = other.parts().expect("encodes");
    assert_eq!(a.len(), 1);
    assert_eq!(
        a[0].as_ptr(),
        b[0].as_ptr(),
        "the second viewport gets the same bytes"
    );
    assert!(Rows::default().parts().expect("no rows").is_empty());
}

/// Encodes the numbers `range` as one IPC stream of `Int64` values.
fn numbers(range: Range<usize>) -> Result<Vec<u8>, EncodeError> {
    let values: Vec<i64> = range
        .map(|n| i64::try_from(n).expect("a small number"))
        .collect();
    let schema = ArrowSchema::new(vec![arrow_schema::Field::new(
        "n",
        arrow_schema::DataType::Int64,
        false,
    )]);
    let array: ArrayRef = Arc::new(arrow_array::Int64Array::from(values));
    ipc(&RecordBatch::try_new(Arc::new(schema), vec![array])?)
}

#[test]
fn large_changes_split_into_parts_that_fit() {
    let limit = numbers(0..1000).expect("encodes").len();
    let parts = split(10_000, limit, numbers).expect("splits");
    assert!(parts.len() > 1);
    let mut all = Vec::new();
    for part in &parts {
        assert!(part.len() <= limit, "a part of {} bytes", part.len());
        let batch = read(part);
        all.extend(
            batch
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .iter()
                .copied(),
        );
    }
    assert_eq!(
        all,
        (0..10_000).collect::<Vec<i64>>(),
        "the parts keep the order"
    );

    let small = split(10, limit, numbers).expect("fits");
    assert_eq!(small.len(), 1);
    assert!(split(0, limit, numbers).expect("empty").is_empty());
}

#[test]
fn an_item_larger_than_a_part_fails() {
    let err = split(2, 10, numbers).expect_err("too large");
    assert!(matches!(err, EncodeError::TooLarge { limit: 10, .. }));
}

#[test]
fn removed_keys_encode_as_a_key_column() {
    let keys: Vec<&[u8]> = vec![b"a", b"bc"];
    let parts = key_parts(&keys).expect("encodes");
    assert_eq!(parts.len(), 1);
    let batch = read(&parts[0]);
    assert_eq!(batch.schema().field(0).name(), KEY_COLUMN);
    let column = batch.column(0).as_binary::<i32>();
    assert_eq!(column.value(0), b"a");
    assert_eq!(column.value(1), b"bc");
}
