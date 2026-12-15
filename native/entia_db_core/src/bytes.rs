//! Buffer opaco immutabile. L'adattatore può condividere un buffer esterno.
//! Dopo la riapertura il buffer appartiene interamente al core.
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::any::Any;
use std::sync::Arc;
use std::{fmt, ops::Deref};

trait Storage: AsRef<[u8]> + Any + Send + Sync {}
impl<T: AsRef<[u8]> + Any + Send + Sync> Storage for T {}

#[derive(Clone)]
pub struct Bytes(Arc<dyn Storage>);

impl Bytes {
    pub fn new(storage: impl AsRef<[u8]> + Any + Send + Sync) -> Self {
        Self(Arc::new(storage))
    }

    pub fn storage<T: Any>(&self) -> Option<&T> {
        (self.0.as_ref() as &dyn Any).downcast_ref()
    }
}

impl Deref for Bytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.0.as_ref().as_ref()
    }
}

impl PartialEq for Bytes {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || **self == **other
    }
}

impl fmt::Debug for Bytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{} bytes>", self.len())
    }
}

impl Serialize for Bytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self)
    }
}

impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Buffer;
        impl serde::de::Visitor<'_> for Buffer {
            type Value = Bytes;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a byte buffer")
            }
            fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Bytes, E> {
                Ok(Bytes::new(v.to_vec()))
            }
        }
        deserializer.deserialize_bytes(Buffer)
    }
}
