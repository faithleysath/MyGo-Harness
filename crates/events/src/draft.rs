use super::{Notice, RelayError, RunId};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
const MAX_DRAFT_FIELD_BYTES: usize = 256 * 1024;
const MAX_RELAY_DRAFT_BYTES: usize = 8 * 1024 * 1024;
const MAX_RELAY_DRAFT_ITEMS: usize = 4096;
#[derive(Serialize, Deserialize)]
pub(super) struct DraftItem {
    // The former Value snapshot sorted these keys lexicographically.
    arguments: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    call_id: Option<String>,
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    output_index: u32,
    reasoning: String,
    text: String,
}

impl DraftItem {
    fn bytes(&self) -> usize {
        self.arguments.len() + self.text.len() + self.reasoning.len()
    }

    fn metadata_bytes(&self) -> usize {
        self.kind.len()
            + self.name.as_ref().map_or(0, String::len)
            + self.call_id.as_ref().map_or(0, String::len)
    }

    pub(super) fn new(
        output_index: u32,
        kind: String,
        name: Option<String>,
        call_id: Option<String>,
    ) -> Self {
        Self {
            output_index,
            kind,
            name,
            call_id,
            text: String::new(),
            reasoning: String::new(),
            arguments: String::new(),
        }
    }
}

pub(super) struct ActiveDraft {
    pub(super) run_id: RunId,
    pub(super) items: BTreeMap<u32, DraftItem>,
    bytes: usize,
    metadata_bytes: usize,
}
impl ActiveDraft {
    pub(super) fn new(run_id: RunId) -> Self {
        Self {
            run_id,
            items: BTreeMap::new(),
            bytes: 0,
            metadata_bytes: 0,
        }
    }
}

#[derive(Default)]
pub(super) struct DraftState {
    pub(super) draft: Option<ActiveDraft>,
    pub(super) last_cleared: Option<RunId>,
    pub(super) snapshot: Option<Notice>,
}

impl DraftState {
    fn draft_for(&mut self, call: RunId) -> &mut ActiveDraft {
        self.snapshot = None;
        if self.draft.as_ref().is_none_or(|d| d.run_id != call) {
            self.draft = Some(ActiveDraft::new(call));
        }
        self.draft.as_mut().unwrap()
    }

    pub(super) fn draft_bytes(&self) -> usize {
        self.draft.as_ref().map_or(0, |d| d.bytes)
    }

    pub(super) fn insert(&mut self, call: RunId, item: DraftItem) {
        let draft = self.draft_for(call);
        draft.bytes += item.bytes();
        draft.metadata_bytes += item.metadata_bytes();
        if let Some(old) = draft.items.insert(item.output_index, item) {
            draft.bytes -= old.bytes();
            draft.metadata_bytes -= old.metadata_bytes();
        }
    }

    pub(super) fn append(&mut self, run_id: RunId, output_index: u32, field: &str, delta: &str) {
        let draft = self.draft_for(run_id);
        let item = draft.items.entry(output_index).or_insert_with(|| {
            let kind = match field {
                "arguments" => "function_call",
                "reasoning" => "reasoning",
                _ => "message",
            };
            draft.metadata_bytes += kind.len();
            DraftItem::new(output_index, kind.to_owned(), None, None)
        });
        let target = match field {
            "reasoning" => &mut item.reasoning,
            "arguments" => &mut item.arguments,
            _ => &mut item.text,
        };
        if target.len() < MAX_DRAFT_FIELD_BYTES {
            let keep = delta.floor_char_boundary(MAX_DRAFT_FIELD_BYTES - target.len());
            target.push_str(&delta[..keep]);
            draft.bytes += keep;
        }
    }

    pub(super) fn finish(&mut self, call: RunId, index: u32) -> bool {
        if let Some(draft) = &mut self.draft
            && draft.run_id == call
            && let Some(item) = draft.items.remove(&index)
        {
            draft.bytes -= item.bytes();
            draft.metadata_bytes -= item.metadata_bytes();
            self.snapshot = None;
            true
        } else {
            false
        }
    }

    pub(super) fn clear(&mut self, call: RunId) -> Option<bool> {
        if self.draft.as_ref()?.run_id != call {
            return None;
        }
        let draft = self.draft.take()?;
        self.snapshot = None;
        self.last_cleared = Some(call);
        Some(!draft.items.is_empty())
    }

    pub(super) fn snapshot(&mut self) -> Option<Notice> {
        if self.snapshot.is_none() {
            self.snapshot = if let Some(draft) = &self.draft {
                #[derive(Serialize)]
                struct Snapshot<'a> {
                    items: Items<'a>,
                    run_id: RunId,
                }
                struct Items<'a>(&'a BTreeMap<u32, DraftItem>);
                impl Serialize for Items<'_> {
                    fn serialize<S: serde::Serializer>(
                        &self,
                        s: S,
                    ) -> std::result::Result<S::Ok, S::Error> {
                        s.collect_seq(self.0.values())
                    }
                }
                Notice::json(
                    0,
                    "stream.snapshot",
                    None,
                    &Snapshot {
                        items: Items(&draft.items),
                        run_id: draft.run_id,
                    },
                )
                .ok()
            } else {
                self.last_cleared.and_then(|id| {
                    Notice::json(0, "stream.clear", None, &json!({"run_id":id})).ok()
                })
            };
        }
        self.snapshot.clone()
    }
}

#[derive(Deserialize)]
pub(super) struct DraftPosition {
    pub(super) run_id: RunId,
    output_index: u32,
}

pub(super) enum RelayUpdate {
    Snapshot {
        call: RunId,
        items: Vec<DraftItem>,
    },
    Start {
        call: RunId,
        item: DraftItem,
    },
    Delta {
        pos: DraftPosition,
        field: String,
        delta: String,
    },
    Finish(DraftPosition),
    Clear(RunId),
    Reset,
    None,
}

impl RelayUpdate {
    pub(super) fn parse(event: &str, data: &str) -> serde_json::Result<Self> {
        #[derive(Deserialize)]
        struct Snapshot {
            run_id: RunId,
            items: Vec<DraftItem>,
        }
        #[derive(Deserialize)]
        struct Start {
            #[serde(flatten)]
            pos: DraftPosition,
            kind: String,
            name: Option<String>,
            call_id: Option<String>,
        }
        #[derive(Deserialize)]
        struct Delta {
            #[serde(flatten)]
            pos: DraftPosition,
            field: String,
            delta: String,
        }
        #[derive(Deserialize)]
        struct Clear {
            run_id: RunId,
        }
        Ok(match event {
            "stream.snapshot" => {
                let Snapshot { run_id, items } = serde_json::from_str(data)?;
                Self::Snapshot {
                    call: run_id,
                    items,
                }
            }
            "message.started" => {
                let Start {
                    pos,
                    kind,
                    name,
                    call_id,
                } = serde_json::from_str(data)?;
                let item = DraftItem::new(pos.output_index, kind, name, call_id);
                Self::Start {
                    call: pos.run_id,
                    item,
                }
            }
            "message.delta" => {
                let Delta { pos, field, delta } = serde_json::from_str(data)?;
                Self::Delta { pos, field, delta }
            }
            "draft.finished" => Self::Finish(serde_json::from_str(data)?),
            "stream.clear" | "draft.cleared" => {
                Self::Clear(serde_json::from_str::<Clear>(data)?.run_id)
            }
            "attempt.retry" => Self::Reset,
            _ => Self::None,
        })
    }

    pub(super) fn apply(self, state: &mut DraftState) -> Result<(), RelayError> {
        match self {
            Self::Snapshot { call, items } => {
                *state = DraftState::default();
                state.draft_for(call);
                for item in items {
                    if [&item.text, &item.arguments, &item.reasoning]
                        .iter()
                        .any(|s| s.len() > MAX_DRAFT_FIELD_BYTES)
                    {
                        return Err(RelayError("remote draft field exceeds limit"));
                    }
                    state.insert(call, item);
                }
            }
            Self::Start { call, item } => state.insert(call, item),
            Self::Delta { pos, field, delta } => {
                state.append(pos.run_id, pos.output_index, &field, &delta)
            }
            Self::Finish(pos) => {
                state.finish(pos.run_id, pos.output_index);
            }
            Self::Clear(call) => {
                if state.draft.is_none() {
                    state.last_cleared = Some(call);
                    state.snapshot = None;
                } else {
                    state.clear(call);
                }
            }
            Self::Reset => {
                if let Some(draft) = &state.draft {
                    state.clear(draft.run_id);
                }
            }
            Self::None => return Ok(()),
        }
        if state.draft.as_ref().is_some_and(|d| {
            d.items.len() > MAX_RELAY_DRAFT_ITEMS
                || d.bytes + d.metadata_bytes > MAX_RELAY_DRAFT_BYTES
        }) {
            return Err(RelayError("remote draft exceeds snapshot limit"));
        }
        Ok(())
    }
}
