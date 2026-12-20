use serde_json::{Value as V, json};

pub fn encode(plan: &V, system: &str) -> Option<Vec<u8>> {
    let c = &plan["config"];
    let chat = match c["protocol"].as_str()? {
        "openai-chat" => true,
        "openai-responses" => false,
        _ => return None,
    };
    let vendor = json!([c["protocol"], c["provider"], c["model"]]);
    let mut messages = vec![json!({"role":if chat{"system"}else{"developer"},"content":system})];
    let mut history = plan["history"].as_array()?.iter();
    while let Some(row) = history.next() {
        let body = &row["body"];
        let role = row["kind"].as_str()?;
        let mut text = String::new();
        let mut reasoning = String::new();
        let mut tools = vec![];
        let mut calls = vec![];
        let mut private = false;
        for p in body["parts"].as_array()? {
            match p["type"].as_str()? {
                "ref" => text.push_str(&format!(
                    "@{}\n{}",
                    p["uri"].as_str()?,
                    p["content"].as_str()?
                )),
                "text" => text.push_str(p["text"].as_str()?),
                "thinking" if body["vendor"] == vendor => {
                    private = true;
                    if chat {
                        reasoning.push_str(p["block"]["summary"][0]["text"].as_str()?)
                    } else {
                        if !text.is_empty() {
                            messages.push(json!({"role":role,"content":std::mem::take(&mut text)}))
                        }
                        messages.push(p["block"].clone());
                    }
                }
                "thinking" | "blob" => (),
                "tool_call" => {
                    let id = p["callId"].as_str()?;
                    calls.push(id);
                    let args = p["input"].to_string();
                    if chat {
                        tools.push(json!({"id":id,"type":"function","function":{"name":p["name"],"arguments":args}}))
                    } else {
                        if !text.is_empty() {
                            messages.push(json!({"role":role,"content":std::mem::take(&mut text)}))
                        }
                        messages.push(json!({"type":"function_call","call_id":id,"name":p["name"],"arguments":args}));
                    }
                }
                _ => return None,
            }
        }
        if !text.is_empty() || chat && (!tools.is_empty() || private) {
            let mut m = json!({"role":role,"content":text});
            if chat && role == "assistant" {
                if private
                    || !tools.is_empty()
                        && c["model"]
                            .as_str()?
                            .to_ascii_lowercase()
                            .contains("deepseek")
                {
                    m["reasoning_content"] = json!(reasoning)
                }
                if !tools.is_empty() {
                    m["tool_calls"] = json!(tools)
                }
            }
            messages.push(m);
        }
        let mut results = std::collections::HashMap::new();
        for _ in &calls {
            let tool = history.next()?;
            if tool["kind"] != "tool" || tool["body"]["assistantId"] != row["id"] {
                return None;
            }
            let p = &tool["body"]["parts"][0];
            results.insert(p["callId"].as_str()?, &p["text"]);
        }
        for id in calls {
            let output = results.remove(id)?;
            messages.push(if chat {
                json!({"role":"tool","tool_call_id":id,"content":output})
            } else {
                json!({"type":"function_call_output","call_id":id,"output":output})
            });
        }
    }
    let mut request = json!({"model":c["model"],"stream":true});
    if chat {
        request["messages"] = V::Array(messages);
        request["max_tokens"] = c["max"].clone();
        request["tools"]=V::Array(mygo_foundation::definitions().as_array()?.iter().map(|t|json!({"type":"function","function":{"name":t["name"],"description":t["description"],"parameters":t["parameters"]}})).collect());
        request["stream_options"] = json!({"include_usage":true});
    } else {
        request["input"] = V::Array(messages);
        request["max_output_tokens"] = c["max"].clone();
        request["tools"] = json!(mygo_foundation::strict_definitions());
        request["store"] = json!(false);
        request["include"] = json!(["reasoning.encrypted_content"]);
        if c["thinking"].is_object() {
            request["reasoning"] = c["thinking"].clone()
        }
    }
    let bytes = serde_json::to_vec(&request).ok()?;
    (bytes.len() <= 16 << 20).then_some(bytes)
}
