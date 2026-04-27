use std::convert::TryFrom;

use anyhow::{Result, bail};
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::types::MAX_MSG_LENGTH;
use crate::buffer_pool;

#[allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]
pub async fn read_raw<R: AsyncRead + Unpin>(reader: &mut R) -> Result<(u8, Vec<u8>)> {
    // Single 9-byte header read instead of two `read_exact` calls; this halves
    // the syscalls/yield-points on the hot control-plane path.
    let mut header = [0u8; 9];
    reader.read_exact(&mut header).await?;
    let msg_type = header[0];
    // `header[1..9]` is always 8 bytes because `header` is `[0u8; 9]`.
    let length = i64::from_be_bytes(header[1..9].try_into().expect("header[1..9] is 8 bytes"));

    if length > MAX_MSG_LENGTH {
        bail!("message length {length} exceeds max {MAX_MSG_LENGTH}");
    }
    if length < 0 {
        bail!("message length {length} is negative");
    }

    let len = usize::try_from(length)?;
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;

    Ok((msg_type, payload))
}

#[allow(clippy::missing_errors_doc)]
pub async fn read_msg<R: AsyncRead + Unpin, T: DeserializeOwned>(reader: &mut R) -> Result<T> {
    let (_msg_type, payload) = read_raw(reader).await?;
    Ok(serde_json::from_slice(&payload)?)
}

#[allow(clippy::missing_errors_doc)]
pub async fn write_msg<W: AsyncWrite + Unpin, T: serde::Serialize>(
    writer: &mut W,
    msg_type: u8,
    msg: &T,
) -> Result<()> {
    // Build [type(1) | len(8) | payload] in a single thread-local pooled
    // buffer.  This avoids:
    //   * two `serde_json::to_vec` + `Vec` re-allocs per message,
    //   * three short `write_all` calls (each potentially yielding the task),
    //   * the per-call `flush` was already needed, but now the prior
    //     write is contiguous so the underlying TCP socket emits one
    //     packet/segment instead of three.
    let mut buf = buffer_pool::get_buffer(256);
    buf.clear();
    // Reserve 9 bytes for the header — patched after we know the payload size.
    buf.extend_from_slice(&[0u8; 9]);
    serde_json::to_writer(&mut buf, msg)?;
    let payload_len = buf.len() - 9;
    let length = i64::try_from(payload_len)?;
    buf[0] = msg_type;
    buf[1..9].copy_from_slice(&length.to_be_bytes());

    let res = writer.write_all(&buf).await;
    // Always recycle the buffer, even on error.
    buffer_pool::return_buffer(buf);
    res?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::msg::types::*;
    use std::io::Cursor;

    #[tokio::test]
    async fn test_write_and_read_roundtrip() {
        let login = Login {
            version: Some("0.1.0".into()),
            hostname: Some("test".into()),
            privilege_key: Some("key123".into()),
            timestamp: Some(1_700_000_000),
            run_id: Some("rid-1".into()),
            pool_count: Some(3),
            ..Default::default()
        };

        let mut buf = Vec::new();
        write_msg(&mut buf, TYPE_LOGIN, &login).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded: Login = read_msg(&mut cursor).await.unwrap();
        assert_eq!(decoded.version, Some("0.1.0".into()));
        assert_eq!(decoded.hostname, Some("test".into()));
        assert_eq!(decoded.pool_count, Some(3));
    }

    #[tokio::test]
    async fn test_read_raw_wire_format() {
        let login = Login {
            privilege_key: Some("pk".into()),
            run_id: Some("r1".into()),
            ..Default::default()
        };

        let mut buf = Vec::new();
        write_msg(&mut buf, TYPE_LOGIN, &login).await.unwrap();

        let mut cursor = Cursor::new(&buf);
        let (msg_type, payload) = read_raw(&mut cursor).await.unwrap();

        assert_eq!(msg_type, TYPE_LOGIN);
        let json_str = String::from_utf8(payload).unwrap();
        assert!(json_str.contains("privilege_key"));
        assert!(json_str.contains("run_id"));
    }

    #[tokio::test]
    async fn test_empty_req_work_conn() {
        let msg = ReqWorkConn {};
        let mut buf = Vec::new();
        write_msg(&mut buf, TYPE_REQ_WORK_CONN, &msg).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded: ReqWorkConn = read_msg(&mut cursor).await.unwrap();
        assert_eq!(decoded, ReqWorkConn {});
    }

    #[tokio::test]
    async fn test_length_exceeds_max() {
        let mut buf = Vec::new();
        buf.push(TYPE_LOGIN);
        buf.extend_from_slice(&((MAX_MSG_LENGTH + 1) as i64).to_be_bytes());

        let mut cursor = Cursor::new(buf);
        let result: Result<Login> = read_msg(&mut cursor).await;
        assert!(result.is_err());
    }
}
