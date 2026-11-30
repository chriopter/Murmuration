use crate::{Result, err};
use serde::Serialize;

pub(crate) fn to_vec<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    postcard::to_allocvec(value).map_err(err)
}

pub(crate) fn from_slice<'a, T: serde::Deserialize<'a>>(input: &'a [u8]) -> Result<T> {
    let (value, tail) = postcard::take_from_bytes(input).map_err(err)?;
    if !tail.is_empty() {
        return Err(err("trailing packet data"));
    }
    Ok(value)
}

#[test]
fn round_trips_bytes_copy_ack_and_nested_options() {
    let payload = vec![0xABu8; 160 * 1024];
    let cmd = crate::synchronized::Command::Sql {
        base: 42,
        operations: vec![
            crate::synchronized::Operation::Ddl("CREATE TABLE t(id INT)".into()),
            crate::synchronized::Operation::Changes(payload.clone()),
        ],
    };
    let encoded = to_vec(&cmd).unwrap();
    // Binary framing must not bloat raw byte buffers like JSON's ~3.5x array encoding.
    assert!(
        encoded.len() < payload.len() + 256,
        "encoded {} bytes for {} byte payload",
        encoded.len(),
        payload.len()
    );
    let decoded: crate::synchronized::Command = from_slice(&encoded).unwrap();
    match decoded {
        crate::synchronized::Command::Sql { base, operations } => {
            assert_eq!(base, 42);
            assert_eq!(operations.len(), 2);
            match &operations[1] {
                crate::synchronized::Operation::Changes(b) => assert_eq!(b, &payload),
                _ => panic!("expected changes"),
            }
        }
        _ => panic!("expected sql"),
    }

    // Copy acknowledgements
    let stored = to_vec(&crate::stray::CopyAck::Stored).unwrap();
    assert!(matches!(
        from_slice::<crate::stray::CopyAck>(&stored).unwrap(),
        crate::stray::CopyAck::Stored
    ));
    let released = to_vec(&crate::stray::CopyAck::Released).unwrap();
    assert!(matches!(
        from_slice::<crate::stray::CopyAck>(&released).unwrap(),
        crate::stray::CopyAck::Released
    ));

    // Nested Option round trip
    let nested: Vec<Option<Option<u64>>> = vec![None, Some(None), Some(Some(7))];
    let enc = to_vec(&nested).unwrap();
    let dec: Vec<Option<Option<u64>>> = from_slice(&enc).unwrap();
    assert_eq!(dec, nested);
}

// Postcard's byte slice has the same length-prefixed wire representation as a
// Vec<u8>, but copies the payload in bulk instead of visiting each byte.
pub(crate) mod bytes {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(value: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(value)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        if d.is_human_readable() {
            Vec::<u8>::deserialize(d)
        } else {
            <&[u8]>::deserialize(d).map(<[u8]>::to_vec)
        }
    }
}
