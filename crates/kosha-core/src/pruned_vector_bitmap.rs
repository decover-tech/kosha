//! Keep large, dense sets of pruned doc sequences compact in footer.json.
use base64::{engine::general_purpose::STANDARD, Engine};
use roaring::RoaringBitmap;
use serde::{de::Error as _, ser::Error as _, Deserialize, Deserializer, Serializer};

pub(super) fn serialize<S: Serializer>(
    bitmap: &RoaringBitmap,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut bytes = Vec::with_capacity(bitmap.serialized_size());
    bitmap
        .serialize_into(&mut bytes)
        .map_err(S::Error::custom)?;
    serializer.serialize_str(&STANDARD.encode(bytes))
}

pub(super) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<RoaringBitmap, D::Error> {
    let text = String::deserialize(deserializer)?;
    let bytes = STANDARD.decode(text).map_err(D::Error::custom)?;
    let mut input = bytes.as_slice();
    let bitmap = RoaringBitmap::deserialize_from(&mut input).map_err(D::Error::custom)?;
    if !input.is_empty() {
        return Err(D::Error::custom("trailing bytes in pruned vector bitmap"));
    }
    Ok(bitmap)
}
