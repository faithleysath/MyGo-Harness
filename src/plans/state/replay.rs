use super::{Bytes, Db, PlanId, RunInput, Wire};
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

pub(crate) enum ReplayFrame {
    Text(Bytes),
    Media(usize),
}

// Keep the plan ID and the validated wire together for lazy media lookups.
#[derive(Clone)]
pub(crate) struct Replay {
    pid: PlanId,
    wire: Arc<Wire>,
}

impl RunInput {
    pub(crate) fn replay(&self) -> Result<Replay> {
        self.wire.validate()?;
        Ok(Replay {
            pid: self.plan_id,
            wire: self.wire.clone(),
        })
    }
}

impl Replay {
    pub(crate) fn frames(&self) -> Vec<ReplayFrame> {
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

    pub(crate) async fn media(self, db: &Db, idx: usize) -> Result<MediaBlob> {
        db.open_plan_media(self.pid, idx, self.wire).await
    }
}
