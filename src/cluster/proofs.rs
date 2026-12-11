use super::{crypto, gov};
use crate::{Error, Result, delegation::DelegationContext, store::DbTx};
use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use rusqlite::{Connection, OptionalExtension, params, types::ValueRef};
use serde_json::Value;
use zeroize::Zeroizing;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Proof {
    Inbox,
    Withdrawal,
    Message,
    Run,
}

pub(crate) const RUN_FIELDS: &str = "id,branch_id,plan_id,delegation_json,attempt_no,input_end_position,input_head_message_id,origin_node_id,outcome,model_id,reasoning_effort,cache_ttl,started_at,finished_at,upstream_response_id,http_status,error_summary,raw_usage,input_uncached_tokens,cache_read_tokens,cache_write_tokens,cache_write_1h_tokens,output_tokens,reasoning_tokens,pricing_snapshot,cost_nano_usd,cache_saved_nano_usd,request_bytes,response_bytes,ttfb_ms,ttft_ms,retry_count,metrics";
const DOMAIN: &[u8] = b"mygo/canonical-origin/v1";

impl Proof {
    fn table(self) -> &'static str {
        match self {
            Self::Inbox | Self::Withdrawal => "inbox",
            Self::Message => "messages",
            Self::Run => "runs",
        }
    }
    fn signer(self) -> &'static str {
        if self == Self::Withdrawal {
            "withdrawn_by"
        } else {
            "origin_node_id"
        }
    }
    fn signature(self) -> &'static str {
        if self == Self::Withdrawal {
            "withdrawal_sig"
        } else {
            "origin_sig"
        }
    }
    fn fields(self) -> &'static str {
        match self {
            Self::Inbox => {
                "id,branch_id,origin_node_id,kind,idempotency_key,payload_json,observations_json,delegation_json,created_at"
            }
            Self::Withdrawal => {
                "id,branch_id,origin_node_id,kind,idempotency_key,payload_json,observations_json,delegation_json,created_at,withdrawn_by"
            }
            Self::Message => {
                "id,parent_id,depth,branch_origin_id,inbox_id,origin_node_id,kind,turn_id,run_id,payload_json,observations_json,source_origin_ids_json,send_to_llm,created_at"
            }
            Self::Run => RUN_FIELDS,
        }
    }
    fn transcript(self, cluster: &str) -> blake3::Hasher {
        let mut hash = blake3::Hasher::new_derive_key("mygo/record-fields/v1");
        for field in [cluster, self.table(), self.fields()] {
            hash.update(&(field.len() as u64).to_le_bytes());
            hash.update(field.as_bytes());
        }
        hash
    }
    fn stored_digest(self, conn: &Connection, id: &str, cluster: &str) -> Result<blake3::Hash> {
        let sql = format!("SELECT {} FROM {} WHERE id=?", self.fields(), self.table());
        self.row_digest(conn, &sql, &[&id], cluster)
    }
    fn row_digest(
        self,
        conn: &Connection,
        sql: &str,
        args: &[&dyn rusqlite::ToSql],
        cluster: &str,
    ) -> Result<blake3::Hash> {
        let mut stmt = conn.prepare_cached(sql)?;
        let mut rows = stmt.query(args)?;
        let row = rows
            .next()?
            .ok_or_else(|| Error::conflict("signed record is missing"))?;
        let mut hash = self.transcript(cluster);
        for i in 0..row.as_ref().column_count() {
            add_field(&mut hash, row.get_ref(i)?)?;
        }
        Ok(hash.finalize())
    }
    fn seal(
        self,
        conn: &Connection,
        id: &str,
        cluster: &str,
        key: &crypto::MlDsaKeyPair,
    ) -> Result<()> {
        let digest = self.stored_digest(conn, id, cluster)?;
        let sig = key.sign(DOMAIN, digest.as_bytes())?;
        let envelope = format!("{cluster}.{}", BASE64_URL_SAFE_NO_PAD.encode(sig.bytes));
        let sql = format!(
            "UPDATE {} SET {}=? WHERE id=? AND {}=(SELECT node_id FROM local_node WHERE id=1)",
            self.table(),
            self.signature(),
            self.signer()
        );
        if conn.prepare_cached(&sql)?.execute((&envelope, id))? != 1 {
            return Err(Error::forbidden(
                "only the original author can sign this record",
            ));
        }
        Ok(())
    }
    pub fn sign(self, tx: &DbTx<'_>, id: &str) -> Result<()> {
        self.sign_bound(tx, id, None)
    }
    pub fn sign_bound(self, tx: &DbTx<'_>, id: &str, original_cluster: Option<&str>) -> Result<()> {
        let (current, key) = signing_key(tx)?;
        self.seal(tx, id, original_cluster.unwrap_or(&current), &key)
    }
    pub fn verify(
        self,
        conn: &Connection,
        id: &str,
        ceiling: &gov::LocalCapCeiling,
    ) -> Result<String> {
        let sql = format!(
            "SELECT {},{} FROM {} WHERE id=?",
            self.signer(),
            self.signature(),
            self.table()
        );
        let (author, envelope): (String, String) = conn
            .prepare_cached(&sql)?
            .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?
            .ok_or_else(|| Error::forbidden("signed execution dependency has not arrived"))?;
        self.verify_signature(conn, id, &author, &envelope, ceiling)?;
        Ok(author)
    }
    pub fn verify_signature(
        self,
        conn: &Connection,
        id: &str,
        author: &str,
        envelope: &str,
        ceiling: &gov::LocalCapCeiling,
    ) -> Result<()> {
        let (cluster, key) = verification_key(conn, author, self, id, ceiling)?;
        let digest = if self == Proof::Withdrawal {
            let sql = format!("SELECT {},?2 FROM inbox WHERE id=?1", Proof::Inbox.fields());
            self.row_digest(conn, &sql, &[&id, &author], &cluster)?
        } else {
            self.stored_digest(conn, id, &cluster)?
        };
        verify_envelope(&key, &cluster, envelope, digest)
    }
}

fn add_field(hash: &mut blake3::Hasher, value: ValueRef<'_>) -> Result<()> {
    match value {
        ValueRef::Null => {
            hash.update(&[0]);
        }
        ValueRef::Integer(n) => {
            hash.update(&[1]);
            hash.update(&n.to_le_bytes());
        }
        ValueRef::Text(s) => {
            hash.update(&[2]);
            hash.update(&(s.len() as u64).to_le_bytes());
            hash.update(s);
        }
        _ => return Err(Error::bad("invalid signed record field type")),
    }
    Ok(())
}

fn signing_key(conn: &Connection) -> Result<(String, crypto::MlDsaKeyPair)> {
    let (cluster, seed): (String, _) = conn
        .prepare_cached("SELECT cluster_id,node_pq_seed FROM local_node WHERE id=1")?
        .query_row([], |r| {
            Ok((r.get(0)?, Zeroizing::new(r.get::<_, [u8; 32]>(1)?)))
        })?;
    Ok((cluster, crypto::MlDsaKeyPair::from_seed(&seed)?))
}

/// Finalizing an already issued local attempt must work after a ceiling change or restart.
/// Preserve its signed cluster binding; only the explicit membership transaction can change it.
pub(crate) fn local_run_binding(tx: &DbTx<'_>, id: crate::id::RunId) -> Result<String> {
    let (envelope, key): (String, crypto::TaggedPubKey) = tx.prepare_cached("SELECT r.origin_sig,n.node_pq_alg,n.node_pq_pubkey FROM runs r JOIN local_node n ON n.id=1 AND n.node_id=r.origin_node_id WHERE r.id=? AND r.replica_writer=''")?.query_row([id], |r| Ok((r.get(0)?, crypto::TaggedPubKey { alg:r.get(1)?, bytes:r.get(2)? })))?;
    let (bound, _) = envelope
        .split_once('.')
        .ok_or_else(|| Error::forbidden("missing local run proof"))?;
    if crypto::derive_node_id(&key)? != tx.node_id {
        return Err(Error::forbidden("local run identity mismatch"));
    }
    verify_envelope(
        &key,
        bound,
        &envelope,
        Proof::Run.stored_digest(tx, id.as_str(), bound)?,
    )?;
    Ok(bound.to_owned())
}

fn verification_key(
    conn: &Connection,
    author: &str,
    proof: Proof,
    id: &str,
    ceiling: &gov::LocalCapCeiling,
) -> Result<(String, crypto::TaggedPubKey)> {
    let (cluster, local): (String, String) = conn
        .prepare_cached("SELECT cluster_id,node_id FROM local_node WHERE id=1")?
        .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let (key, acl) = if cluster.is_empty() && author == local {
        let key = conn
            .prepare_cached("SELECT node_pq_alg,node_pq_pubkey FROM local_node WHERE id=1")?
            .query_row([], |r| {
                Ok(crypto::TaggedPubKey {
                    alg: r.get(0)?,
                    bytes: r.get(1)?,
                })
            })?;
        (key, ceiling.apply_to_self_acl(&gov::NodeAcl::full_member()))
    } else {
        let node = gov::load_gov_node(conn, author)?
            .filter(|n| n.is_active() && !cluster.is_empty())
            .ok_or_else(|| Error::forbidden("record author is not an active cluster member"))?;
        let acl = if author == local {
            ceiling.apply_to_self_acl(&node.acl)
        } else {
            node.acl
        };
        (node.node_pq_pubkey, acl)
    };
    if !acl.data.sessions_read || !acl.data.sessions_write
        || (proof == Proof::Run && !acl.exec.run)
        || (proof == Proof::Withdrawal && !acl.exec.control && !(acl.exec.run && conn.prepare_cached("SELECT 1 FROM inbox WHERE id=? AND origin_node_id=? AND kind='codemode_event' AND json_extract(payload_json,'$.event')='lease_warning'")?.exists((id,author))?))
        || crypto::derive_node_id(&key)? != author
    {
        return Err(Error::forbidden("record author is not authorized"));
    }
    Ok((cluster, key))
}

fn verify_envelope(
    key: &crypto::TaggedPubKey,
    cluster: &str,
    envelope: &str,
    digest: blake3::Hash,
) -> Result<()> {
    let (bound, sig) = envelope
        .split_once('.')
        .ok_or_else(|| Error::forbidden("missing origin signature"))?;
    if bound != cluster || sig.len() != crypto::ML_DSA_65_SIG_LEN * 4 / 3 {
        return Err(Error::forbidden(
            "invalid origin signature or cluster binding",
        ));
    }
    let bytes = BASE64_URL_SAFE_NO_PAD
        .decode(sig)
        .map_err(|_| Error::forbidden("invalid origin signature"))?;
    crypto::verify_tagged(
        key,
        DOMAIN,
        digest.as_bytes(),
        &crypto::TaggedSig {
            alg: crypto::ALG_ML_DSA_65,
            bytes,
        },
    )
    .map_err(|_| Error::forbidden("invalid origin signature"))
}

/// Binding is part of the membership transaction. Never attest a replica or an unsigned row.
pub(crate) fn bind_local_records(tx: &DbTx<'_>) -> Result<()> {
    let (cluster, key) = signing_key(tx)?;
    let public = key.public_key();
    for kind in [Proof::Inbox, Proof::Message, Proof::Run, Proof::Withdrawal] {
        let mut after = String::new();
        let mut sql = format!(
            "SELECT id,{sig} FROM {table} WHERE {signer}=?1 AND id>?2 AND instr({sig},'.')>0 AND substr({sig},1,instr({sig},'.')-1)<>?3",
            sig = kind.signature(),
            table = kind.table(),
            signer = kind.signer()
        );
        if kind == Proof::Withdrawal {
            sql.push_str(" AND withdrawn=1 AND substr(origin_sig,1,instr(origin_sig,'.')-1)=?3");
        }
        sql.push_str(" ORDER BY id LIMIT 32");
        loop {
            let batch = tx
                .prepare_cached(&sql)?
                .query_map(params![tx.node_id, after, cluster], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if batch.is_empty() {
                break;
            }
            for (id, envelope) in batch {
                let (previous, _) = envelope
                    .split_once('.')
                    .ok_or_else(|| Error::forbidden("missing previous origin proof"))?;
                verify_envelope(
                    &public,
                    previous,
                    &envelope,
                    kind.stored_digest(tx, &id, previous)?,
                )?;
                kind.seal(tx, &id, &cluster, &key)?;
                after = id;
            }
        }
    }
    Ok(())
}

pub(crate) fn targets(
    tx: &DbTx<'_>,
    ctx: &DelegationContext,
    target: Option<&str>,
) -> Result<gov::NodeSelector> {
    use super::identity::{ResolvedNode, resolve_node_target};
    let own = &ctx.target_node_id;
    let fixed = |node: String| gov::NodeSelector {
        mode: gov::NodeSelectorMode::Nodes,
        nodes: vec![node],
    };
    let direct = ctx.require_local_admin().is_ok();
    let mut allowed = if direct {
        let mut selector = gov::self_effective_acl(tx, tx.ceiling)?.cap.invoke_targets;
        if !selector.matches(own) {
            if selector.mode == gov::NodeSelectorMode::None {
                selector = fixed(own.clone());
            } else {
                selector.nodes.push(own.clone());
            }
        }
        selector
    } else {
        fixed(own.clone())
    };
    if let Some(inherited) = &ctx.allowed_targets {
        allowed = allowed.intersect(inherited);
    }
    if let Some(target) = target.map(str::trim).filter(|t| !t.is_empty()) {
        let node = match resolve_node_target(tx, target)
            .map_err(|_| Error::bad("unknown or ambiguous execution target"))?
        {
            ResolvedNode::Local { .. } => own.clone(),
            ResolvedNode::Remote(peer) => peer.node_id,
        };
        if !allowed.matches(&node) {
            return Err(Error::forbidden("execution target outside delegation"));
        }
        allowed = fixed(node);
    }
    allowed.validate()?;
    Ok(allowed)
}

fn parse_delegation(
    metadata: &Value,
    author: &str,
) -> Result<(DelegationContext, gov::NodeSelector)> {
    let ctx: DelegationContext = serde_json::from_value(metadata["context"].clone())
        .map_err(|_| Error::forbidden("invalid signed delegation"))?;
    let targets: gov::NodeSelector = serde_json::from_value(metadata["targets"].clone())
        .map_err(|_| Error::forbidden("invalid signed execution targets"))?;
    targets.validate()?;
    if ctx.target_node_id != author
        || metadata["principal"]
            .as_str()
            .is_none_or(|s| s.is_empty() || s.len() > 1024)
        || (ctx.require_local_admin().is_err()
            && (targets.mode != gov::NodeSelectorMode::Nodes
                || targets.nodes.as_slice() != [author]))
    {
        return Err(Error::forbidden(
            "delegation differs from its signing node or fixed target",
        ));
    }
    Ok((ctx, targets))
}

pub(crate) fn check_delegation(conn: &Connection, metadata: &Value, author: &str) -> Result<()> {
    parse_delegation(metadata, author)?.0.check_origins(conn)
}

/// Derive a receiver-local authority from the original signed facts on every execution attempt.
/// A grant, revocation or ceiling change can take effect without touching replicated bytes.
pub(crate) fn authority(
    conn: &Connection,
    kind: Proof,
    id: &str,
    ceiling: &gov::LocalCapCeiling,
) -> Result<(DelegationContext, String)> {
    let author = kind.verify(conn, id, ceiling)?;
    let sql = format!("SELECT delegation_json FROM {} WHERE id=?", kind.table());
    let metadata: Value = conn.prepare_cached(&sql)?.query_row([id], |r| r.get(0))?;
    let ctx = effective_authority(conn, &metadata, &author, ceiling)?;
    Ok((ctx, metadata["principal"].as_str().unwrap().to_owned()))
}

pub(crate) fn effective_authority(
    conn: &Connection,
    metadata: &Value,
    author: &str,
    ceiling: &gov::LocalCapCeiling,
) -> Result<DelegationContext> {
    let (mut ctx, targets) = parse_delegation(metadata, author)?;
    let local: String = conn
        .prepare_cached("SELECT node_id FROM local_node WHERE id=1")?
        .query_row([], |r| r.get(0))?;
    ctx.check_origins(conn)?;
    ctx.restrict_targets(&targets)?;
    if ctx
        .allowed_targets
        .as_ref()
        .is_none_or(|t| !t.matches(&local))
    {
        return Err(Error::forbidden(
            "signed input does not authorize this executor",
        ));
    }
    if author != local {
        let issuer = gov::load_gov_node(conn, author)?
            .filter(|n| n.is_active())
            .ok_or_else(|| Error::forbidden("record origin is inactive"))?;
        if !issuer.acl.cap.invoke_targets.matches(&local) {
            return Err(Error::forbidden(
                "record origin cannot target this executor",
            ));
        }
        ctx.target_node_id.clone_from(&local);
        ctx.intersect(&DelegationContext::remote(conn, author, &local, ceiling)?)?;
    }
    ctx.refresh(conn, ceiling)?;
    if !ctx.data_scopes.sessions_read || !ctx.data_scopes.sessions_write {
        return Err(Error::forbidden("execution requires workspace access"));
    }
    ctx.require_exec()?;
    Ok(ctx)
}

fn verify_run_wire(conn: &Connection, row: &Value, ceiling: &gov::LocalCapCeiling) -> Result<()> {
    let author = row["origin_node_id"]
        .as_str()
        .ok_or_else(|| Error::bad("missing run author"))?;
    let (cluster, key) = verification_key(
        conn,
        author,
        Proof::Run,
        row["id"].as_str().unwrap_or_default(),
        ceiling,
    )?;
    let mut hash = Proof::Run.transcript(&cluster);
    for col in RUN_FIELDS.split(',') {
        let field = match &row[col] {
            Value::Null => ValueRef::Null,
            Value::String(s) => ValueRef::Text(s.as_bytes()),
            Value::Number(n) => ValueRef::Integer(
                n.as_i64()
                    .ok_or_else(|| Error::bad("invalid run counter"))?,
            ),
            _ => return Err(Error::bad("invalid run receipt field")),
        };
        add_field(&mut hash, field)?;
    }
    let digest = hash.finalize();
    verify_envelope(
        &key,
        &cluster,
        row["origin_sig"].as_str().unwrap_or_default(),
        digest,
    )?;
    let metadata: Value = serde_json::from_str(row["delegation_json"].as_str().unwrap_or_default())
        .map_err(|_| Error::bad("invalid run metadata"))?;
    check_delegation(conn, &metadata, author)?;
    if metadata["executor_node_id"] != author {
        return Err(Error::forbidden("invalid signed run executor"));
    }
    if !matches!(
        row["outcome"].as_str(),
        Some("running" | "ok" | "error" | "cancelled" | "unknown")
    ) || (row["outcome"] == "running") != row["finished_at"].is_null()
        || row["attempt_no"].as_i64().is_none_or(|n| n < 1)
        || row["cache_saved_nano_usd"].as_i64().is_none_or(|n| n < 0)
        || !row["branch_id"]
            .as_str()
            .is_some_and(|s| s.parse::<crate::id::BranchId>().is_ok())
        || !row["plan_id"]
            .as_str()
            .is_some_and(|s| s.parse::<crate::id::PlanId>().is_ok())
        || !row["model_id"]
            .as_str()
            .is_some_and(|s| s.parse::<crate::id::ModelId>().is_ok())
        || !(row["input_head_message_id"].is_null()
            || row["input_head_message_id"]
                .as_str()
                .is_some_and(|s| s.parse::<crate::id::MessageId>().is_ok()))
    {
        return Err(Error::bad("invalid signed run identity or outcome"));
    }
    for col in RUN_FIELDS.split(',') {
        let text = matches!(
            col,
            "id" | "branch_id"
                | "plan_id"
                | "delegation_json"
                | "input_head_message_id"
                | "origin_node_id"
                | "outcome"
                | "model_id"
                | "reasoning_effort"
                | "cache_ttl"
                | "upstream_response_id"
                | "error_summary"
                | "raw_usage"
                | "pricing_snapshot"
                | "metrics"
        );
        if !row[col].is_null()
            && (text && !row[col].is_string() || !text && row[col].as_i64().is_none())
        {
            return Err(Error::bad("invalid signed run receipt type"));
        }
    }
    Ok(())
}

pub(crate) fn accept_run(
    tx: &DbTx<'_>,
    incoming: &Value,
    ceiling: &gov::LocalCapCeiling,
) -> Result<bool> {
    verify_run_wire(tx, incoming, ceiling)?;
    let id = incoming["id"]
        .as_str()
        .ok_or_else(|| Error::bad("missing run ID"))?;
    let sql = format!("SELECT {RUN_FIELDS} FROM runs WHERE id=?");
    let saved: Option<Value> = tx
        .prepare_cached(&sql)?
        .query_row([id], |r| {
            let mut out = serde_json::Map::new();
            for (i, col) in RUN_FIELDS.split(',').enumerate() {
                let v = match r.get_ref(i)? {
                    ValueRef::Integer(n) => Value::from(n),
                    ValueRef::Null => Value::Null,
                    text => Value::from(text.as_str().map_err(rusqlite::Error::from)?),
                };
                out.insert(col.into(), v);
            }
            Ok(Value::Object(out))
        })
        .optional()?;
    let Some(saved) = saved else {
        return Ok(true);
    };
    for col in [
        "branch_id",
        "plan_id",
        "delegation_json",
        "attempt_no",
        "input_end_position",
        "input_head_message_id",
        "origin_node_id",
        "model_id",
        "reasoning_effort",
        "cache_ttl",
        "started_at",
    ] {
        if saved[col] != incoming[col] {
            return Err(Error::conflict("immutable run attempt changed"));
        }
    }
    // Billing can annotate the frozen tariff with the tier actually used at settlement.
    fn tariff(row: &Value) -> Result<Option<Value>> {
        row["pricing_snapshot"]
            .as_str()
            .map(|raw| {
                let mut value: Value =
                    serde_json::from_str(raw).map_err(|_| Error::bad("invalid frozen tariff"))?;
                if let Some(obj) = value.as_object_mut() {
                    obj.remove("matched_tier_index");
                }
                Ok(value)
            })
            .transpose()
    }
    if tariff(&saved)? != tariff(incoming)? {
        return Err(Error::conflict("immutable run tariff changed"));
    }
    if saved["outcome"] == incoming["outcome"] {
        if RUN_FIELDS.split(',').any(|col| saved[col] != incoming[col]) {
            return Err(Error::conflict("immutable run receipt changed"));
        }
        let sig = incoming["origin_sig"].as_str().unwrap_or_default();
        tx.prepare_cached("UPDATE runs SET origin_sig=?2 WHERE id=?1 AND (origin_sig>?2 OR substr(origin_sig,1,instr(origin_sig,'.'))<>substr(?2,1,instr(?2,'.')))")?.execute((id,sig))?;
        return Ok(false);
    }
    if saved["outcome"] == "running" {
        return Ok(true);
    }
    if incoming["outcome"] == "running" {
        return Ok(false);
    }
    Err(Error::conflict("conflicting final run receipts"))
}
