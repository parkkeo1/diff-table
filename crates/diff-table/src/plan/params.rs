//! Parameters and their bindings.
//!
//! A **binding** is one set of parameter values for a node. The node computes its rows once for
//! each binding, and the viewports with equal values share one binding. [`BindingValues`]
//! encodes the values of a binding so that equal values have equal bytes.

use std::fmt;

use crate::data::DataType;
use serde::{Deserialize, Serialize};

use crate::plan::expr::Literal;
use crate::plan::table::ParamDef;

/// The ID of a binding. The maker of the bindings, a view server, does not use an ID again,
/// so an ID always has the same values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BindingId(u64);

impl BindingId {
    /// Creates the ID with the number `n`.
    #[must_use]
    pub const fn new(n: u64) -> Self {
        Self(n)
    }

    /// Returns the number of the ID.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for BindingId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The encoded values of one binding: one value for each parameter of a plan, in order.
///
/// Values that are equal for their parameter types have equal bytes. For example, `0` and
/// `0.0` for a float parameter have the same bytes. So a node can compare, hash, and sort
/// bindings by their bytes.
///
/// # Examples
///
/// ```
/// use diff_table::data::DataType;
/// use diff_table::plan::{BindingValues, Literal, ParamDef};
///
/// let params = [ParamDef::new("min", DataType::Float64, 0.0)];
/// let a = BindingValues::encode(&params, vec![Literal::Int(5)])?;
/// let b = BindingValues::encode(&params, vec![Literal::Float(5.0)])?;
/// assert_eq!(a, b);
/// assert_eq!(a.decode()?, vec![Literal::Float(5.0)]);
/// # Ok::<(), diff_table::plan::ParamError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BindingValues(Box<[u8]>);

impl BindingValues {
    /// Checks and encodes `values`, one value for each of `params`, in order.
    ///
    /// # Errors
    ///
    /// Returns an error if the number of values is not the number of parameters, or if a
    /// value does not fit the type of its parameter. A null fits only a parameter whose
    /// default is null.
    pub fn encode(params: &[ParamDef], mut values: Vec<Literal>) -> Result<Self, ParamError> {
        if values.len() != params.len() {
            return Err(ParamError::WrongCount {
                expected: params.len(),
                got: values.len(),
            });
        }
        for (value, p) in values.iter_mut().zip(params) {
            let null = matches!(value, Literal::Null);
            if !value.fits(&p.dtype) || (null && !p.nullable()) {
                return Err(ParamError::BadValue {
                    name: p.name.clone(),
                    dtype: p.dtype.clone(),
                    value: std::mem::take(value),
                });
            }
            normalize(value, &p.dtype);
        }
        let bytes = postcard::to_allocvec(&values)
            .expect("postcard encodes every literal, because literals have only plain data");
        Ok(Self(bytes.into_boxed_slice()))
    }

    /// Decodes the values.
    ///
    /// # Errors
    ///
    /// Returns an error if the bytes are not values that [`BindingValues::encode`] made. This
    /// can happen only if the values came from another process that sent bad bytes.
    pub fn decode(&self) -> Result<Vec<Literal>, ParamError> {
        postcard::from_bytes(&self.0).map_err(|e| ParamError::BadEncoding(DecodeError(e)))
    }

    /// Returns the encoded bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Gives each value one form for the type `dtype`, so that equal values have equal bytes.
#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
fn normalize(value: &mut Literal, dtype: &DataType) {
    // An integer for a float parameter becomes a float. An `i64` above 2^53 loses its lowest
    // bits, as it does in Polars.
    if let Literal::Int(i) = *value
        && dtype.is_float()
    {
        *value = Literal::Float(i as f64);
    }
    if let Literal::Float(x) = value {
        // Two values that round to the same `f32` are the same value of a `Float32`.
        if *dtype == DataType::Float32 {
            *x = f64::from(*x as f32);
        }
        // -0.0 equals 0.0, but its bytes differ. NaN has many bit patterns.
        if *x == 0.0 {
            *x = 0.0;
        } else if x.is_nan() {
            *x = f64::NAN;
        }
    }
}

/// An error in parameter values.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ParamError {
    /// No parameter has this name.
    #[error("unknown parameter {0:?}")]
    UnknownParam(String),
    /// A value does not fit the type of its parameter.
    #[error("parameter {name:?} of type {dtype} cannot have the value {value}")]
    BadValue {
        /// The name of the parameter.
        name: String,
        /// The type of the parameter.
        dtype: DataType,
        /// The value.
        value: Literal,
    },
    /// The number of values is not the number of parameters.
    #[error("the plan has {expected} parameters, but {got} values arrived")]
    WrongCount {
        /// The number of parameters.
        expected: usize,
        /// The number of values.
        got: usize,
    },
    /// The bytes are not values that [`BindingValues::encode`] made.
    #[error("the bytes are not encoded parameter values")]
    BadEncoding(#[source] DecodeError),
}

/// The cause of [`ParamError::BadEncoding`].
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error(transparent)]
pub struct DecodeError(postcard::Error);

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> Vec<ParamDef> {
        vec![
            ParamDef::new("min", DataType::Float64, 0.0),
            ParamDef::new(
                "flow",
                DataType::Enum(vec!["IN".into(), "OUT".into()]),
                "IN",
            ),
        ]
    }

    #[test]
    fn equal_values_have_equal_bytes() {
        let encode = |v: Vec<Literal>| BindingValues::encode(&params(), v).expect("fits");
        let a = encode(vec![Literal::Float(0.0), "IN".into()]);
        assert_eq!(a, encode(vec![Literal::Int(0), "IN".into()]));
        assert_eq!(a, encode(vec![Literal::Float(-0.0), "IN".into()]));
        assert_ne!(a, encode(vec![Literal::Float(0.0), "OUT".into()]));
        assert_eq!(
            encode(vec![Literal::Float(f64::NAN), "IN".into()]),
            encode(vec![Literal::Float(-f64::NAN), "IN".into()])
        );
        let float32 = [ParamDef::new("x", DataType::Float32, 0.0)];
        assert_eq!(
            BindingValues::encode(&float32, vec![Literal::Float(0.1)]),
            BindingValues::encode(&float32, vec![Literal::Float(f64::from(0.1f32))]),
            "two values that round to one f32 are one value"
        );
        assert_eq!(
            a.decode(),
            Ok(vec![Literal::Float(0.0), Literal::String("IN".into())])
        );
    }

    #[test]
    fn bad_values_are_errors() {
        let bad = BindingValues::encode(&params(), vec![Literal::Int(0), "HOLD".into()]);
        assert!(matches!(bad, Err(ParamError::BadValue { name, .. }) if name == "flow"));
        assert_eq!(
            BindingValues::encode(&params(), Vec::new()),
            Err(ParamError::WrongCount {
                expected: 2,
                got: 0
            })
        );
        let null = BindingValues::encode(&params(), vec![Literal::Int(0), Literal::Null]);
        assert!(
            matches!(null, Err(ParamError::BadValue { name, .. }) if name == "flow"),
            "null fits only a parameter whose default is null"
        );
        let nullable = [ParamDef::new("n", DataType::Int64, Literal::Null)];
        assert!(BindingValues::encode(&nullable, vec![Literal::Null]).is_ok());
        let int32 = [ParamDef::new("n", DataType::Int32, 0)];
        assert!(BindingValues::encode(&int32, vec![Literal::Int(1 << 40)]).is_err());
        let garbage = BindingValues(Box::new([0xff, 0xff, 0xff]));
        assert!(matches!(garbage.decode(), Err(ParamError::BadEncoding(_))));
    }
}
