use super::{PreparedBlob, TransferBudget, prepare_chunks};
use crate::{Error, Result};
use bytes::Bytes;
use mygo_types::MAX_BLOB_BYTES;

/// Hold large transfers outside the heap until all scoped chunks arrive. The private
/// temporary file disappears on cancellation, digest mismatch, or successful sealing.
pub async fn prepare_transfer(
    stream: impl futures_util::Stream<Item = Result<Vec<u8>>>,
    hash: [u8; 32],
    len: i64,
) -> Result<PreparedBlob> {
    use futures_util::{StreamExt, TryStreamExt};
    use std::io::{Read, Seek};
    use tokio::io::AsyncWriteExt;
    let total = usize::try_from(len)
        .ok()
        .filter(|n| *n <= MAX_BLOB_BYTES)
        .ok_or_else(|| Error::bad("invalid blob transfer size"))?;
    if total <= 2 * 1024 * 1024 {
        return prepare_chunks(stream.map_ok(Bytes::from).try_collect().await?, hash, len).await;
    }
    let file = tokio::task::spawn_blocking(tempfile::tempfile)
        .await
        .map_err(|e| Error::internal(e.to_string()))??;
    let mut file = tokio::fs::File::from_std(file);
    let mut count = 0;
    tokio::pin!(stream);
    while let Some(piece) = stream.next().await {
        let piece = piece?;
        if piece.len() > total - count {
            return Err(Error::bad("blob exceeds declared length"));
        }
        file.write_all(&piece).await?;
        count += piece.len();
    }
    if count != total {
        return Err(Error::conflict("blob transfer incomplete"));
    }
    file.flush().await?;
    let mut file = file.into_std().await;
    let reservation = TransferBudget::reserve(total).await?;
    tokio::task::spawn_blocking(move || {
        file.rewind()?;
        let mut bytes = vec![0; total];
        file.read_exact(&mut bytes)?;
        reservation.verify(bytes.into(), hash)
    })
    .await
    .map_err(|e| Error::internal(e.to_string()))?
}
