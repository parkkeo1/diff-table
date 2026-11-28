use proptest::prelude::*;

use super::*;
use crate::data::DictionaryId;

fn list(inner: Encoding) -> Encoding {
    Encoding::List(Box::new(inner))
}

fn map(key: Encoding, value: Encoding) -> Encoding {
    Encoding::Map(Box::new(key), Box::new(value))
}

/// Writes `values` as one row.
fn write(values: &[Option<Value>]) -> Vec<u8> {
    let mut w = RowWriter::new(values.len());
    for v in values {
        match v {
            None => w.null(),
            Some(v) => w.value(v),
        }
    }
    w.finish().to_vec()
}

#[test]
fn a_row_with_every_encoding_and_nulls_round_trips() {
    let dict = Encoding::Dict(DictionaryId::new(0));
    let encodings = vec![
        dict.clone(),
        Encoding::Float,
        Encoding::Int,
        Encoding::Int,
        Encoding::Bytes,
        list(Encoding::Float),
        map(dict.clone(), Encoding::Float),
        Encoding::Float,
        dict,
    ];
    let mut w = RowWriter::new(encodings.len());
    w.dict(4999);
    w.float(-1.5);
    w.int(-1_000_000_000_000);
    w.null();
    w.bytes(b"EVENT-0001");
    w.value(&Value::List(vec![
        Some(Value::Float(1.0)),
        None,
        Some(Value::Float(2.0)),
    ]));
    w.value(&Value::Map(vec![
        (Value::Dict(3), Some(Value::Float(0.25))),
        (Value::Dict(15), None),
    ]));
    w.null();
    w.dict(0);
    let row = w.finish();

    assert_eq!(
        Layout::new(encodings).decode(row),
        vec![
            Some(Value::Dict(4999)),
            Some(Value::Float(-1.5)),
            Some(Value::Int(-1_000_000_000_000)),
            None,
            Some(Value::Bytes(b"EVENT-0001".to_vec())),
            Some(Value::List(vec![
                Some(Value::Float(1.0)),
                None,
                Some(Value::Float(2.0))
            ])),
            Some(Value::Map(vec![
                (Value::Dict(3), Some(Value::Float(0.25))),
                (Value::Dict(15), None),
            ])),
            None,
            Some(Value::Dict(0)),
        ]
    );
}

#[test]
fn nested_lists_and_maps_round_trip() {
    let encoding = list(map(Encoding::Bytes, list(Encoding::Int)));
    let value = Value::List(vec![
        Some(Value::Map(vec![
            (
                Value::Bytes(b"a".to_vec()),
                Some(Value::List(vec![Some(Value::Int(1)), None])),
            ),
            (Value::Bytes(b"b".to_vec()), None),
        ])),
        None,
        Some(Value::Map(Vec::new())),
    ]);
    assert!(value.fits(&encoding));
    let row = write(&[Some(value.clone()), Some(Value::Int(9))]);
    let layout = Layout::new(vec![encoding, Encoding::Int]);
    assert_eq!(layout.value(&row, 0), Some(value));
    assert_eq!(layout.int(&row, 1), Some(9));
}

#[test]
fn a_layout_finds_each_column_and_copies_it_raw() {
    let encodings = vec![
        Encoding::Dict(DictionaryId::new(1)),
        Encoding::Bytes,
        map(Encoding::Dict(DictionaryId::new(1)), Encoding::Float),
        Encoding::Int,
        list(Encoding::Float),
        Encoding::Float,
    ];
    let row = write(&[
        Some(Value::Dict(7)),
        Some(Value::Bytes(b"abc".to_vec())),
        Some(Value::Map(vec![(
            Value::Dict(300),
            Some(Value::Float(1.0)),
        )])),
        None,
        Some(Value::List(vec![
            Some(Value::Float(2.0)),
            Some(Value::Float(3.0)),
        ])),
        Some(Value::Float(4.5)),
    ]);
    let layout = Layout::new(encodings.clone());

    assert_eq!(layout.float(&row, 5), Some(4.5));
    assert_eq!(layout.span(&row, 3), None);

    // Copy columns 1, 4, and 5 into a new row, and decode it.
    let picked = [1, 4, 5];
    let mut p = RowWriter::new(picked.len());
    for &c in &picked {
        let (start, end) = layout.span(&row, c).expect("not null");
        p.raw(&row[start..end]);
    }
    let projected = p.finish();
    let picked_layout = Layout::new(picked.iter().map(|&c| encodings[c].clone()).collect());
    assert_eq!(
        picked_layout.decode(projected),
        vec![
            Some(Value::Bytes(b"abc".to_vec())),
            Some(Value::List(vec![
                Some(Value::Float(2.0)),
                Some(Value::Float(3.0))
            ])),
            Some(Value::Float(4.5)),
        ]
    );
}

#[test]
fn varint_and_zigzag_round_trip_at_extremes() {
    for v in [0, 1, -1, 63, -64, i64::MAX, i64::MIN] {
        let mut buf = Vec::new();
        put_varint(&mut buf, zigzag(v));
        let (u, end) = get_varint(&buf, 0);
        assert_eq!(end, buf.len());
        assert_eq!(unzigzag(u), v);
    }
}

#[test]
#[should_panic(expected = "the row is missing values")]
fn finish_rejects_a_short_row() {
    let mut w = RowWriter::new(2);
    w.int(1);
    let _ = w.finish();
}

#[test]
fn a_writer_reuses_its_buffer_for_the_next_row() {
    let layout = Layout::new(vec![Encoding::Bytes, Encoding::Int]);
    let mut w = RowWriter::new(2);
    w.bytes(&[7; 100]);
    w.int(1);
    assert_eq!(layout.bytes(w.finish(), 0), Some(&[7; 100][..]));
    let capacity = w.buf.capacity();

    // A shorter row: no allocation, and no bytes of the first row remain.
    w.clear();
    w.null();
    w.int(-2);
    let row = w.finish();
    assert_eq!(layout.decode(row), vec![None, Some(Value::Int(-2))]);
    assert_eq!(w.buf.capacity(), capacity);
}

#[test]
#[should_panic(expected = "too many values")]
fn a_writer_needs_clear_before_the_next_row() {
    let mut w = RowWriter::new(1);
    w.int(1);
    let _ = w.finish();
    w.int(2);
}

#[test]
fn values_check_their_encoding() {
    assert!(Value::Float(1.0).fits(&Encoding::Float));
    assert!(!Value::Float(1.0).fits(&Encoding::Int));
    let floats = list(Encoding::Float);
    assert!(Value::List(vec![None, Some(Value::Float(1.0))]).fits(&floats));
    assert!(!Value::List(vec![Some(Value::Int(1))]).fits(&floats));
}

#[test]
fn a_wide_row_has_a_block_index() {
    let columns = 3 * BLOCK + 1;
    let mut w = RowWriter::new(columns);
    for c in 0..columns {
        if c % 3 == 0 {
            w.null();
        } else {
            w.float(f64::from(u32::try_from(c).expect("small")));
        }
    }
    let row = w.finish();
    // Three index entries of 4 bytes, and 8 bytes for each value.
    let values = (0..columns).filter(|c| c % 3 != 0).count();
    assert_eq!(values_start(columns), bitmap_len(columns) + 12);
    assert_eq!(row.len(), values_start(columns) + 8 * values);

    let layout = Layout::new(vec![Encoding::Float; columns]);
    let last = 3 * BLOCK - 1;
    assert_eq!(
        layout.float(row, last),
        Some(f64::from(u32::try_from(last).expect("small")))
    );
    assert_eq!(layout.float(row, 3 * BLOCK), None);
    let mut out = Vec::new();
    layout.spans_of(row, &[1, BLOCK + 2, 2 * BLOCK + 1], &mut out);
    let at = out[BLOCK + 2].expect("not null").0;
    assert_eq!(
        read_float(row, at),
        f64::from(u32::try_from(BLOCK + 2).expect("small"))
    );
}

#[test]
fn a_narrow_row_has_no_block_index() {
    assert_eq!(values_start(BLOCK), bitmap_len(BLOCK));
    assert_eq!(values_start(BLOCK + 1), bitmap_len(BLOCK + 1) + 4);
}

/// Any float but NaN, which is not equal to itself.
fn float() -> impl Strategy<Value = f64> {
    use proptest::num::f64::{INFINITE, NEGATIVE, NORMAL, POSITIVE, SUBNORMAL, ZERO};
    POSITIVE | NEGATIVE | NORMAL | SUBNORMAL | ZERO | INFINITE
}

/// An encoding, up to two levels of lists and maps.
fn encoding() -> impl Strategy<Value = Encoding> {
    let leaf = prop_oneof![
        Just(Encoding::Float),
        Just(Encoding::Int),
        Just(Encoding::Bytes),
        Just(Encoding::Dict(DictionaryId::new(0))),
    ];
    leaf.prop_recursive(2, 8, 2, |inner| {
        prop_oneof![
            inner.clone().prop_map(list),
            (
                prop_oneof![
                    Just(Encoding::Bytes),
                    Just(Encoding::Dict(DictionaryId::new(0)))
                ],
                inner
            )
                .prop_map(|(k, v)| map(k, v)),
        ]
    })
}

/// A value of the encoding `encoding`.
fn value(encoding: &Encoding) -> BoxedStrategy<Value> {
    use proptest::collection::vec;
    use proptest::option::of;
    match encoding {
        Encoding::Float => float().prop_map(Value::Float).boxed(),
        Encoding::Int => any::<i64>().prop_map(Value::Int).boxed(),
        Encoding::Bytes => vec(any::<u8>(), 0..20).prop_map(Value::Bytes).boxed(),
        Encoding::Dict(_) => any::<u32>().prop_map(Value::Dict).boxed(),
        Encoding::List(inner) => vec(of(value(inner)), 0..12).prop_map(Value::List).boxed(),
        Encoding::Map(key, v) => vec((value(key), of(value(v))), 0..6)
            .prop_map(Value::Map)
            .boxed(),
    }
}

/// A column: its encoding, and a value of it or null.
fn cell() -> impl Strategy<Value = (Encoding, Option<Value>)> {
    encoding().prop_flat_map(|e| {
        let v = proptest::option::of(value(&e));
        (Just(e), v)
    })
}

proptest! {
    /// A row that we write and then read gives the same values, through `decode` and through
    /// single reads of a `Layout`.
    #[test]
    fn any_row_reads_back_its_values(
        cells in proptest::collection::vec(cell(), 1..120),
        picks in proptest::collection::vec(proptest::bool::weighted(0.2), 120),
    ) {
        let (encodings, values): (Vec<Encoding>, Vec<Option<Value>>) = cells.into_iter().unzip();
        let row = write(&values);
        let layout = Layout::new(encodings);
        prop_assert_eq!(&layout.decode(&row), &values);

        for (col, v) in values.iter().enumerate() {
            prop_assert_eq!(&layout.value(&row, col), v);
            match v {
                Some(Value::Float(x)) => prop_assert_eq!(layout.float(&row, col), Some(*x)),
                Some(Value::Int(i)) => prop_assert_eq!(layout.int(&row, col), Some(*i)),
                Some(Value::Dict(id)) => prop_assert_eq!(layout.dict(&row, col), Some(*id)),
                Some(Value::Bytes(b)) => {
                    prop_assert_eq!(layout.bytes(&row, col), Some(b.as_slice()));
                }
                _ => {}
            }
        }

        // `spans_of` agrees with `span` on a subset of the columns, with stale entries left in
        // `out` from an earlier row.
        let cols: Vec<usize> = (0..values.len()).filter(|&c| picks[c]).collect();
        let mut out = vec![Some((usize::MAX, 0)); 3];
        layout.spans_of(&row, &cols, &mut out);
        for &c in &cols {
            prop_assert_eq!(out[c], layout.span(&row, c));
        }
        let mut all = Vec::new();
        layout.spans(&row, values.len(), &mut all);
        for (c, span) in all.iter().enumerate() {
            prop_assert_eq!(*span, layout.span(&row, c));
        }
    }
}

#[test]
fn dict_ids_finds_the_ids_inside_lists_and_maps() {
    let (a, b) = (DictionaryId::new(1), DictionaryId::new(2));
    let layout = Layout::new(vec![
        Encoding::Bytes,
        list(Encoding::Dict(a)),
        Encoding::Int,
        map(Encoding::Dict(b), list(Encoding::Dict(a))),
        Encoding::Dict(b),
        map(Encoding::Bytes, Encoding::Float),
    ]);
    assert!(layout.has_dictionaries());
    let row = write(&[
        Some(Value::Bytes(b"x".to_vec())),
        Some(Value::List(vec![
            Some(Value::Dict(3)),
            None,
            Some(Value::Dict(4)),
        ])),
        Some(Value::Int(-5)),
        Some(Value::Map(vec![
            (
                Value::Dict(6),
                Some(Value::List(vec![Some(Value::Dict(7))])),
            ),
            (Value::Dict(8), None),
        ])),
        None,
        Some(Value::Map(vec![(
            Value::Bytes(b"k".to_vec()),
            Some(Value::Float(1.0)),
        )])),
    ]);
    let mut ids = Vec::new();
    layout.dict_ids(&row, |d, id| ids.push((d, id)));
    assert_eq!(ids, [(a, 3), (a, 4), (b, 6), (a, 7), (b, 8)]);
    assert!(!Layout::new(vec![Encoding::Int, list(Encoding::Bytes)]).has_dictionaries());
}
