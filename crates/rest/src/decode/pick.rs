// Project:   dfe-fetcher
// File:      crates/rest/src/decode/pick.rs
// Purpose:   The parts of a page body that a pager or a predicate reads
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One pass over a JSON body that checks all of it and keeps only the wanted
//! paths, in a [`Value`] that answers for them as the whole tree does.

use std::fmt;
use std::marker::PhantomData;

use scalo::grippo::path::PathStep;
use serde::Deserialize as _;
use serde::de::value::SeqAccessDeserializer;
use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;
use serde_json::{Map, Value};

use crate::profile::template::Predicate;

/// `serde_json`'s own key for a [`RawValue`]. A tree reads an object that
/// starts with it as the JSON held in its string.
const RAW_KEY: &str = "$serde_json::private::RawValue";

/// What to keep of a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Wanted {
    /// The whole value.
    All,
    /// These members of an object. A list or a scalar is kept whole.
    Keys(Vec<(String, Wanted)>),
}

impl Wanted {
    /// No member of the body, which is still checked.
    pub(crate) fn nothing() -> Self {
        Self::Keys(Vec::new())
    }

    /// Add what [`Value::pointer`] finds at `pointer`.
    pub(crate) fn pointer(&mut self, pointer: &str) {
        if pointer.is_empty() {
            *self = Self::All;
        } else if pointer.starts_with('/') {
            self.path(pointer.split('/').skip(1).map(unescape));
        }
    }

    /// Add each path of `body` that `predicate` reads, up to its first index.
    pub(crate) fn predicate(&mut self, predicate: &Predicate) {
        for field in predicate.fields() {
            match field.to_steps().as_deref() {
                Some([PathStep::Key("body"), rest @ ..]) => {
                    self.path(rest.iter().map_while(|step| match step {
                        PathStep::Key(key) => Some((*key).to_owned()),
                        _ => None,
                    }));
                }
                Some(_) => {}
                None => *self = Self::All,
            }
        }
    }

    fn path(&mut self, keys: impl Iterator<Item = String>) {
        let mut at = self;
        for key in keys {
            let Self::Keys(members) = at else { return };
            let known = members.iter().position(|(name, _)| *name == key);
            let place = known.unwrap_or_else(|| {
                members.push((key, Self::nothing()));
                members.len() - 1
            });
            at = &mut members[place].1;
        }
        *at = Self::All;
    }

    /// The wanted parts of `body`.
    ///
    /// # Errors
    ///
    /// Fails on every body `serde_json::from_slice::<Value>` fails on.
    pub(crate) fn read(&self, body: &[u8]) -> serde_json::Result<Value> {
        let mut de = serde_json::Deserializer::from_slice(body);
        let value = Pick(Some(self)).deserialize(&mut de)?;
        de.end()?;
        Ok(value)
    }
}

/// A segment of a JSON pointer as the key it names.
pub(super) fn unescape(segment: &str) -> String {
    segment.replace("~1", "/").replace("~0", "~")
}

/// The value at `segment` of the object or list `json`, as it is written.
///
/// # Errors
///
/// Fails when `json` is not well formed.
pub(super) fn child<'a>(json: &'a [u8], segment: &str) -> serde_json::Result<Option<&'a RawValue>> {
    let mut de = serde_json::Deserializer::from_slice(json);
    let found = de.deserialize_any(Child(segment))?;
    de.end()?;
    Ok(found)
}

struct Child<'s>(&'s str);

impl<'de> Visitor<'de> for Child<'_> {
    type Value = Option<&'de RawValue>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object or a list")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut found = None;
        while let Some(hit) = map.next_key_seed(Text::new(|key| key == self.0))? {
            let raw: &RawValue = map.next_value()?;
            if hit {
                found = Some(raw);
            }
        }
        Ok(found)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let wanted: Option<usize> = self.0.parse().ok();
        let mut found = None;
        let mut index = 0;
        while let Some(raw) = seq.next_element::<&RawValue>()? {
            if wanted == Some(index) {
                found = Some(raw);
            }
            index += 1;
        }
        Ok(found)
    }
}

/// Hands a string to a function with its escapes read.
struct Text<F, T>(F, PhantomData<T>);

impl<T, F: FnOnce(&str) -> T> Text<F, T> {
    fn new(read: F) -> Self {
        Self(read, PhantomData)
    }
}

impl<'de, T, F: FnOnce(&str) -> T> DeserializeSeed<'de> for Text<F, T> {
    type Value = T;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<T, D::Error> {
        de.deserialize_str(self)
    }
}

impl<T, F: FnOnce(&str) -> T> Visitor<'_> for Text<F, T> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The words of a tree's own error, for a `RAW_KEY` that holds no string.
        f.write_str("raw value")
    }

    fn visit_str<E>(self, key: &str) -> Result<T, E> {
        Ok((self.0)(key))
    }
}

enum Member<'w> {
    Wanted(&'w (String, Wanted)),
    Raw,
    Other,
}

/// Reads one value and keeps what is wanted of it: `None` only checks it.
#[derive(Clone, Copy)]
struct Pick<'w>(Option<&'w Wanted>);

impl Pick<'_> {
    fn keep(self, value: impl Into<Value>) -> Value {
        self.0.map_or(Value::Null, |_| value.into())
    }
}

impl<'de> DeserializeSeed<'de> for Pick<'_> {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Value, D::Error> {
        match self.0 {
            Some(Wanted::All) => Value::deserialize(de),
            Some(Wanted::Keys(_)) | None => de.deserialize_any(self),
        }
    }
}

impl<'de> Visitor<'de> for Pick<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any valid JSON value")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(self.keep(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(self.keep(v))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(self.keep(v))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(self.keep(v))
    }

    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(self.keep(v))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        if self.0.is_some() {
            return Value::deserialize(SeqAccessDeserializer::new(seq));
        }
        while seq.next_element_seed(self)?.is_some() {}
        Ok(Value::Null)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let members = match self.0 {
            Some(Wanted::Keys(members)) => members.as_slice(),
            Some(Wanted::All) | None => &[],
        };
        let mut kept = Map::new();
        let mut first = true;
        while let Some(member) = map.next_key_seed(Text::new(|key| {
            if first && key == RAW_KEY {
                return Member::Raw;
            }
            let wanted = members.iter().find(|(name, _)| name == key);
            wanted.map_or(Member::Other, Member::Wanted)
        }))? {
            first = false;
            match member {
                Member::Wanted((name, wanted)) => {
                    kept.insert(name.clone(), map.next_value_seed(Pick(Some(wanted)))?);
                }
                Member::Raw => {
                    let json: String = map.next_value_seed(Text::new(str::to_owned))?;
                    let mut de = serde_json::Deserializer::from_str(&json);
                    let value = self.deserialize(&mut de).map_err(A::Error::custom)?;
                    de.end().map_err(A::Error::custom)?;
                    return Ok(value);
                }
                Member::Other => {
                    map.next_value_seed(Pick(None))?;
                }
            }
        }
        Ok(self.keep(kept))
    }
}
