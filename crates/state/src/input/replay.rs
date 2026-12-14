use super::{Bytes, RunId, RunInput, Wire};
use crate::{Result, media::MediaBlob};
use std::sync::Arc;

struct Literal {
    wire: Arc<Wire>,
    idx: usize,
}
impl AsRef<[u8]> for Literal {
    fn as_ref(&self) -> &[u8] {
        self.wire.segments[self.idx].wire.as_bytes()
    }
}

pub enum ReplayFrame {
    Text(Bytes),
    Media(usize),
}

#[derive(Clone)]
pub struct Replay {
    run: RunId,
    sources: Arc<Vec<super::MessageMedia>>,
    authority: Arc<mygo_trust::delegation::DelegationContext>,
    wire: Arc<Wire>,
}

impl RunInput {
    pub fn replay(&self) -> Result<Replay> {
        Ok(Replay {
            run: self.call_id,
            authority: crate::delegation::current()?,
            sources: self.sources.clone(),
            wire: self.wire.clone(),
        })
    }
}

impl Replay {
    pub fn frames(&self) -> Vec<ReplayFrame> {
        let wire = &self.wire;
        let mut frames = Vec::new();
        for (idx, s) in wire.segments.iter().enumerate() {
            let bytes = Bytes::from_owner(Literal {
                wire: wire.clone(),
                idx,
            });
            let mut at = 0;
            for insert in &s.insertions {
                if insert.offset > at {
                    frames.push(ReplayFrame::Text(bytes.slice(at..insert.offset)));
                }
                frames.push(ReplayFrame::Media(insert.media));
                at = insert.offset;
            }
            if at < bytes.len() {
                frames.push(ReplayFrame::Text(bytes.slice(at..)));
            }
        }
        frames
    }

    pub fn media(&self, idx: usize) -> Result<MediaBlob> {
        let slot = self
            .sources
            .get(idx)
            .ok_or_else(|| crate::Error::internal("invalid media slot"))?;
        Ok(MediaBlob::for_replay(
            self.run,
            self.authority.clone(),
            slot.clone(),
        ))
    }
}
