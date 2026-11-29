use crate::{Result, err};
use bincode::Options;
use serde::{Serialize, de::DeserializeOwned};

// A non-JSON prefix distinguishes new frames from persisted JSON Raft entries.
const PREFIX: u8 = 0xB2;

pub(crate) fn to_vec<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    let mut out = vec![PREFIX];
    bincode::options()
        .serialize_into(&mut out, value)
        .map_err(err)?;
    Ok(out)
}

pub(crate) fn from_slice<T: DeserializeOwned>(input: &[u8]) -> Result<T> {
    match input.split_first() {
        Some((&PREFIX, data)) => bincode::options()
            .with_limit(data.len() as u64)
            .deserialize(data)
            .map_err(err),
        _ => serde_json::from_slice(input).map_err(err),
    }
}

// Read Raft logs written by the short-lived tagged-frame encoder. Its log
// entry types use only null, booleans, unsigned integers, strings, bytes,
// sized collections and options. New entries always use bincode.
pub(crate) fn log_entry(
    input: &[u8],
) -> Result<openraft::type_config::alias::EntryOf<crate::synchronized::C>> {
    let Some(mut data) = input.strip_prefix(&[0xB1]) else {
        return from_slice(input);
    };
    let value = legacy_value(&mut data, 0)?;
    if !data.is_empty() {
        return Err(err("trailing Raft log bytes"));
    }
    serde_json::from_value(value).map_err(err)
}

fn legacy_value(input: &mut &[u8], depth: usize) -> Result<serde_json::Value> {
    use serde_json::Value;
    let invalid = || err("invalid legacy Raft entry");
    if depth > 64 {
        return Err(invalid());
    }
    let tag = *input.split_off_first().ok_or_else(invalid)?;
    let number = |buf: &mut &[u8]| prost::encoding::decode_varint(buf).map_err(err);
    match tag {
        0 => Ok(Value::Null),
        1 | 2 => Ok((tag == 2).into()),
        3 => Ok(number(input)?.into()),
        7 | 8 => {
            let len = usize::try_from(number(input)?).map_err(err)?;
            let bytes = input.split_off(..len).ok_or_else(invalid)?;
            if tag == 7 {
                Ok(std::str::from_utf8(bytes).map_err(err)?.into())
            } else {
                Ok(bytes.into())
            }
        }
        9 => {
            let len = number(input)?;
            let mut items = Vec::new();
            for _ in 0..len {
                items.push(legacy_value(input, depth + 1)?);
            }
            Ok(Value::Array(items))
        }
        11 => {
            let len = number(input)?;
            let mut map = serde_json::Map::new();
            for _ in 0..len {
                let key = match legacy_value(input, depth + 1)? {
                    Value::String(s) => s,
                    Value::Number(n) => n.to_string(),
                    _ => return Err(invalid()),
                };
                map.insert(key, legacy_value(input, depth + 1)?);
            }
            Ok(Value::Object(map))
        }
        13 => legacy_value(input, depth + 1),
        _ => Err(invalid()),
    }
}

#[test]
fn round_trips_raw_bytes_and_untagged_and_nested_options() {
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

    // Untagged CopyAck round trip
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

#[test]
fn reads_json_and_tagged_raft_logs() {
    let old = b"\xb1\x0b\x02\x07\x06log_id\x0b\x02\x07\x09leader_id\x0b\x02\x07\x04term\x03\x01\x07\x07node_id\x03\x02\x07\x05index\x03\x03\x07\x07payload\x0b\x01\x07\x06Normal\x0b\x01\x07\x06Invite\x08\x02\xab\xff";
    let entry = log_entry(old).unwrap();
    let json = serde_json::to_vec(&entry).unwrap();
    assert_eq!(log_entry(&json).unwrap().log_id.index, 3);
    assert!(
        matches!(entry.payload, openraft::impls::EntryPayload::Normal(crate::synchronized::Command::Invite(bytes)) if bytes == [0xab, 0xff])
    );
}
