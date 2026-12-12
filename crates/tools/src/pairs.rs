use std::{borrow::Borrow, collections::HashSet, fmt, hash::Hash};

#[derive(Debug)]
pub struct PairError(&'static str);

impl fmt::Display for PairError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for PairError {}

#[derive(Default)]
pub struct ToolPairs<T = String>(HashSet<T>);

impl<T: Borrow<str> + Eq + Hash> ToolPairs<T> {
    // Streaming readers own IDs, while a frozen input can borrow them from its rows.
    pub fn visit<'a>(&mut self, kind: &str, call: Option<&'a str>) -> Result<(), PairError>
    where
        T: From<&'a str>,
    {
        match kind {
            "tool_call" => {
                let call = call
                    .filter(|s| !s.is_empty())
                    .ok_or(PairError("tool call has no ID"))?;
                if self.0.len() == 1024 {
                    return Err(PairError("parallel tool interaction exceeds 1024 calls"));
                }
                if !self.0.insert(call.into()) {
                    return Err(PairError("duplicate open tool call"));
                }
            }
            "tool_result" => {
                if !call.is_some_and(|id| self.0.remove(id)) {
                    return Err(PairError("tool result is missing its call"));
                }
            }
            "assistant" | "reasoning" => (),
            _ if !self.0.is_empty() => {
                return Err(PairError("unfinished parallel tool interaction"));
            }
            _ => (),
        }
        Ok(())
    }
    pub fn finish(&self) -> Result<(), PairError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(PairError("tool calls are missing results"))
        }
    }
}
