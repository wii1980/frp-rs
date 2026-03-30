use std::convert::TryFrom;

use anyhow::{Result, bail};
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::types::MAX_MSG_LENGTH;

#[allow(clippy::missing_errors_doc)]
pub async fn read_raw<R: AsyncRead + Unpin>(reader: &mut R) -> Result<(u8, Vec<u8>)> {
    let mut type_buf = [0u8; 1];
    reader.read_exact(&mut type_buf).await?;
    let msg_type = type_buf[0];

    let mut len_buf = [0u8; 8];
    reader.read_exact(&mut len_buf).await?;
    let length = i64::from_be_bytes(len_buf);

    if length > MAX_MSG_LENGTH {
        bail!("message length {length} exceeds max {MAX_MSG_LENGTH}");
    }
    if length < 0 {
        bail!("message length {length} is negative");
    }

    let mut payload = vec![0u8; usize::try_from(length)?];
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
    let payload = serde_json::to_vec(msg)?;
    let length = i64::try_from(payload.len())?;

    writer.write_u8(msg_type).await?;
    writer.write_all(&length.to_be_bytes()).await?;
    writer.write_all(&payload).await?;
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
