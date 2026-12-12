use super::{Failure, Turn, fatal, has_answer};
use mygo_model::{DeltaSink, responses::Event};

impl Turn<'_> {
    pub(super) async fn responses_frame(
        &mut self,
        data: &str,
        single_line: bool,
    ) -> std::result::Result<bool, Failure> {
        match self.responses.frame(
            data,
            single_line,
            &mut self.batcher,
            &mut self.out.report,
            self.input.api_key.as_deref(),
            self.out.tools,
        )? {
            Event::Continue => (),
            Event::Completed => {
                if let Some((idx, item)) = self.pending_answer.take() {
                    self.save(idx, item, true).await?;
                }
                return Ok(true);
            }
            Event::Truncated => {
                self.flush_pending_answer().await?;
                for (index, item) in self.responses.truncated_tools() {
                    self.save_truncated_tool(index, item).await?;
                }
                return Ok(true);
            }
            Event::Added(start) => {
                self.flush_pending_answer().await?;
                if let Some(item) = start {
                    self.batcher.item_started(item);
                }
            }
            Event::Done { index, item } => {
                self.flush_pending_answer().await?;
                let item = item.ok_or_else(|| fatal("missing output item"))?;
                if !self.out.tools && has_answer(&item) {
                    self.pending_answer = Some((index, item));
                } else {
                    self.save(index, item, false).await?;
                }
            }
        }
        Ok(false)
    }
}
