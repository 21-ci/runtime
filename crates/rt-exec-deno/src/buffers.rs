//! Host `Bytes` handed to a guest as a JS `Uint8Array`, accounted for its whole lifetime.
//!
//! V8 buffers are writable, so a guest may only ever own memory nobody else can see. A
//! uniquely held, `Vec`-backed [`Bytes`] (a freshly read request chunk, a just-built value) is
//! moved into the buffer without a copy; a shared one (a cached asset, a value another holder
//! still references) is copied, so a guest write can never reach another holder.
//! `Vec::from(Bytes)` makes exactly that decision.
//!
//! The backing store does not come from the counting `ArrayBuffer` allocator, so it is charged
//! to the task's [`MemAccount`] here: the charge is taken *before* any copy (over budget = a
//! `RangeError`, like a refused `new ArrayBuffer`) and is released by the backing store's
//! deleter when V8 frees it, whichever thread that happens on.

use std::sync::Arc;

use bytes::Bytes;
use deno_core::{v8, ToV8};
use deno_error::JsErrorBox;

use crate::memory::{BufferCharge, MemAccount};

/// Owned bytes plus the charge that dies with them (V8 drops this in the backing store deleter).
struct Charged {
    data: Vec<u8>,
    _charge: Option<BufferCharge>,
}

impl AsMut<[u8]> for Charged {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.data
    }
}

/// Bytes on their way into a guest buffer. Converts with `#[to_v8]` (or as a derived field).
pub struct JsBytes {
    bytes: Bytes,
    account: Option<Arc<MemAccount>>,
}

impl JsBytes {
    /// Charge the task `account` (when it has one) for the buffer the guest will own.
    pub fn new(bytes: Bytes, account: Option<Arc<MemAccount>>) -> Self {
        Self { bytes, account }
    }

    /// Unaccounted; for bytes whose size is already bounded elsewhere.
    pub fn unaccounted(bytes: Bytes) -> Self {
        Self::new(bytes, None)
    }

    fn into_backing_store(self) -> Result<v8::SharedRef<v8::BackingStore>, JsErrorBox> {
        let charge = match &self.account {
            Some(a) => Some(
                a.try_charge_buffer(self.bytes.len() as u64)
                    .ok_or_else(|| JsErrorBox::new("RangeError", "Array buffer allocation failed"))?,
            ),
            None => None,
        };
        let owned = Box::new(Charged {
            data: Vec::from(self.bytes),
            _charge: charge,
        });
        Ok(v8::ArrayBuffer::new_backing_store_from_bytes(owned).make_shared())
    }
}

impl<'a> ToV8<'a> for JsBytes {
    type Error = JsErrorBox;

    fn to_v8<'i>(self, scope: &mut v8::PinScope<'a, 'i>) -> Result<v8::Local<'a, v8::Value>, Self::Error> {
        let len = self.bytes.len();
        let ab = if len == 0 {
            v8::ArrayBuffer::new(scope, 0)
        } else {
            let store = self.into_backing_store()?;
            v8::ArrayBuffer::with_backing_store(scope, &store)
        };
        Ok(v8::Uint8Array::new(scope, ab, 0, len)
            .ok_or_else(|| JsErrorBox::new("RangeError", "Array buffer allocation failed"))?
            .into())
    }
}

/// A plain JS object from `(name, value)` pairs, for ops that return several fields.
pub fn js_object<'a, 'i>(
    scope: &mut v8::PinScope<'a, 'i>,
    fields: Vec<(&'static str, v8::Local<'a, v8::Value>)>,
) -> Result<v8::Local<'a, v8::Value>, JsErrorBox> {
    let obj = v8::Object::new(scope);
    for (name, value) in fields {
        let key = v8::String::new(scope, name).ok_or_else(|| JsErrorBox::generic("string_alloc"))?;
        obj.set(scope, key.into(), value);
    }
    Ok(obj.into())
}

/// A JS string value.
pub fn js_string<'a, 'i>(scope: &mut v8::PinScope<'a, 'i>, s: &str) -> Result<v8::Local<'a, v8::Value>, JsErrorBox> {
    Ok(v8::String::new(scope, s)
        .ok_or_else(|| JsErrorBox::generic("string_alloc"))?
        .into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unique_bytes_move_without_copy() {
        let v = vec![1u8, 2, 3];
        let ptr = v.as_ptr();
        assert_eq!(Vec::from(Bytes::from(v)).as_ptr(), ptr);
    }

    #[test]
    fn shared_bytes_are_copied_so_the_other_holder_is_untouched() {
        let b = Bytes::from(vec![1u8, 2, 3]);
        let other = b.clone();
        let mut v = Vec::from(b);
        v[0] = 9;
        assert_eq!(&other[..], &[1, 2, 3]);
        assert_ne!(v.as_ptr(), other.as_ptr());
    }

    #[test]
    fn the_charge_dies_with_the_owned_bytes() {
        let account = MemAccount::new(None, 0);
        let charge = account.try_charge_buffer(3).expect("unattached never refuses");
        let owned = Charged {
            data: vec![1, 2, 3],
            _charge: Some(charge),
        };
        assert_eq!(account.buffer_bytes(), 3);
        drop(owned);
        assert_eq!(account.buffer_bytes(), 0);
    }
}
