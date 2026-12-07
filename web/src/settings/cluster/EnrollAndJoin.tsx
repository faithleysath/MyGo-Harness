import type { TargetedSubmitEvent } from "preact";
import { useState } from "preact/hooks";
import { ApiError, apiFetch } from "../../api.ts";
import { useI18n } from "../../i18n.ts";
import type { AclPreset, NodeAcl } from "../../types.ts";
import { CopyBtn } from "../../ui.tsx";
import {
  AclPermissionGroups,
  ExpiryOptions,
  HelpTip,
  LabelWithTip,
  RemotePasswordHint,
  SegBar,
  defaultAclForPreset,
  parseExpirySecs,
  presetLabelKey,
  type RunBusyFn,
} from "./shared.tsx";

export interface IssuedTokenInfo {
  token: string;
  kind: "ticket" | "grant";
  ttlMin: number;
}

export function JoinClusterForm({
  busyKey,
  runBusy,
  onNotice,
  onSuccess,
  showOfflineHint = false,
  allowForce = false,
  onCopyMyIdentity,
}: {
  busyKey: string | null;
  runBusy: RunBusyFn;
  onNotice: (text: string) => void;
  onSuccess?: () => void;
  showOfflineHint?: boolean;
  allowForce?: boolean;
  onCopyMyIdentity?: () => void;
}) {
  const { t } = useI18n();
  const [joinToken, setJoinToken] = useState("");
  const [pendingForceToken, setPendingForceToken] = useState("");
  const busyJoin = busyKey === "join";

  const joinWithToken = (tok: string, force: boolean) =>
    runBusy(
      "join",
      async () => {
        const res = await apiFetch<{
          joined: boolean;
          cluster_id: string;
          preset: AclPreset;
          peer: { name: string; node_id: string };
          renamed?: {
            node: { from: string; to: string } | null;
            providers: Array<{ id: string; from: string; to: string }>;
            mcp_servers: Array<{ id: string; from: string; to: string }>;
          };
        }>("/cluster/join", {
          method: "POST",
          body: force ? { token: tok, force: true } : { token: tok },
        });
        setJoinToken("");
        setPendingForceToken("");
        onSuccess?.();
        const renamedParts: string[] = [];
        if (res.renamed?.node) {
          renamedParts.push(`${t("Node")} ${res.renamed.node.from} → ${res.renamed.node.to}`);
        }
        for (const p of res.renamed?.providers ?? []) {
          renamedParts.push(`${t("Provider")} ${p.from} → ${p.to}`);
        }
        for (const m of res.renamed?.mcp_servers ?? []) {
          renamedParts.push(`${t("MCP")} ${m.from} → ${m.to}`);
        }
        const baseNotice = `${t("Joined cluster via")} ${res.peer.name || res.peer.node_id} (${t(presetLabelKey(res.preset))})`;
        onNotice(
          renamedParts.length > 0
            ? `${baseNotice} · ${t("Auto-renamed due to name conflicts:")} ${renamedParts.join(", ")}`
            : baseNotice
        );
      },
      {
        onError: (ex) => {
          if (allowForce && ex instanceof ApiError && ex.status === 409 && !force) {
            setPendingForceToken(tok);
          }
        },
      }
    );

  const submitJoin = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    const tok = joinToken.trim();
    if (tok) await joinWithToken(tok, false);
  };

  const inputRow = (
    <div class="row gap-1">
      <input
        style="flex:1"
        placeholder={t("Paste invite or offline code")}
        value={joinToken}
        onInput={(e) => {
          setJoinToken(e.currentTarget.value);
          if (pendingForceToken) setPendingForceToken("");
        }}
      />
      <button type="submit" class="btn-primary btn-xs" disabled={busyJoin || !joinToken.trim()}>
        {busyJoin ? t("Joining…") : t("Join")}
      </button>
    </div>
  );

  return (
    <form class="form-box" onSubmit={submitJoin}>
      {showOfflineHint ? (
        <label class="field">
          <LabelWithTip
            label={t("Join code")}
            tip={t("Paste a one-time invite code or an offline authorization code from an admin.")}
          />
          {inputRow}
        </label>
      ) : (
        inputRow
      )}

      {showOfflineHint && onCopyMyIdentity && (
        <div class="row gap-1 xs muted">
          <span>{t("Need offline authorization?")}</span>
          <button type="button" class="link-btn" onClick={onCopyMyIdentity}>
            {t("Copy this device's ID code")}
          </button>
        </div>
      )}

      {allowForce && pendingForceToken && (
        <div class="row gap-1" style="justify-content:space-between;flex-wrap:wrap">
          <span class="xs muted">
            {t("This node already has cluster peers. Switching cluster keeps local data and replaces peer membership.")}
          </span>
          <div class="row gap-1">
            <button
              type="button"
              class="btn-danger btn-xs"
              disabled={busyJoin}
              onClick={() => void joinWithToken(pendingForceToken, true)}
            >
              {t("Force Switch Cluster")}
            </button>
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => setPendingForceToken("")}
            >
              {t("Cancel")}
            </button>
          </div>
        </div>
      )}
    </form>
  );
}

export function StandalonePanel({
  busyKey,
  runBusy,
  onCreatedMnemonic,
  onNotice,
  onCopyMyIdentity,
}: {
  busyKey: string | null;
  runBusy: RunBusyFn;
  onCreatedMnemonic: (mnemonic: string) => void;
  onNotice: (text: string) => void;
  onCopyMyIdentity: () => void;
}) {
  const { t } = useI18n();
  const [tab, setTab] = useState<"create" | "join">("create");
  const [passphrase, setPassphrase] = useState("");
  const [label, setLabel] = useState("");
  const busyInit = busyKey === "init";

  const handleInitCluster = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!passphrase) return;
    await runBusy("init", async () => {
      const res = await apiFetch<{ cluster_id: string; admin_key_id: string; mnemonic: string }>(
        "/cluster/init",
        {
          method: "POST",
          body: { admin_passphrase: passphrase, label: label.trim() || null },
        }
      );
      setPassphrase("");
      setLabel("");
      onCreatedMnemonic(res.mnemonic);
    });
  };

  return (
    <section class="panel">
      <div class="panel-head">
        <SegBar
          value={tab}
          onChange={setTab}
          options={[
            { value: "create", label: t("Create cluster") },
            { value: "join", label: t("Join cluster") },
          ]}
        />
      </div>

      {tab === "create" ? (
        <form class="form-box" onSubmit={handleInitCluster}>
          <div class="grid-2">
            <label class="field">
              <LabelWithTip
                label={t("Admin password")}
                tip={t("Stored locally to lock this device's admin key. Required when inviting, editing, or removing devices.")}
              />
              <input
                type="password"
                autocomplete="new-password"
                placeholder={t("At least 8 characters")}
                value={passphrase}
                onInput={(e) => setPassphrase(e.currentTarget.value)}
              />
            </label>
            <label class="field">
              <LabelWithTip
                label={t("Device label")}
                tip={t("Helps you tell admin devices apart (e.g. Work Mac, Home PC). Defaults to this device's name.")}
              />
              <input
                placeholder={t("Optional, e.g. My Mac")}
                value={label}
                onInput={(e) => setLabel(e.currentTarget.value)}
              />
            </label>
          </div>
          <div class="row gap-1" style="flex-wrap:wrap;justify-content:space-between">
            <span class="xs muted">{t("Creates a 24-word recovery phrase shown once.")}</span>
            <button
              type="submit"
              class="btn-primary btn-xs"
              disabled={busyInit || passphrase.length < 8}
            >
              {busyInit ? t("Creating…") : t("Create cluster")}
            </button>
          </div>
        </form>
      ) : (
        <JoinClusterForm
          busyKey={busyKey}
          runBusy={runBusy}
          onNotice={onNotice}
          showOfflineHint
          onCopyMyIdentity={onCopyMyIdentity}
        />
      )}
    </section>
  );
}

export function AddDeviceDrawer({
  busyKey,
  runBusy,
  onIssued,
}: {
  busyKey: string | null;
  runBusy: RunBusyFn;
  onIssued: (info: IssuedTokenInfo) => void;
}) {
  const { t } = useI18n();
  const [enrollKind, setEnrollKind] = useState<"ticket" | "grant">("ticket");
  const [enrollPreset, setEnrollPreset] = useState<AclPreset>("worker");
  const [lastEnrollBase, setLastEnrollBase] = useState<"worker" | "member" | "observer">("worker");
  const [enrollAcl, setEnrollAcl] = useState<NodeAcl>(() => defaultAclForPreset("worker"));
  const [enrollExpiry, setEnrollExpiry] = useState("never");
  const [ticketTtlSecs, setTicketTtlSecs] = useState(600);
  const [grantTargetIdentity, setGrantTargetIdentity] = useState("");
  const [enrollPassphrase, setEnrollPassphrase] = useState("");
  const busyEnroll = busyKey === "enroll";

  const onSelectPreset = (p: AclPreset) => {
    setEnrollPreset(p);
    if (p !== "custom") {
      if (p === "worker" || p === "member" || p === "observer") setLastEnrollBase(p);
      setEnrollAcl(defaultAclForPreset(p));
    }
  };

  const handleEnrollSubmit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!enrollPassphrase) return;
    await runBusy("enroll", async () => {
      const expSecs = parseExpirySecs(enrollExpiry);
      if (enrollKind === "ticket") {
        const res = await apiFetch<{ ticket: string }>("/cluster/tickets", {
          method: "POST",
          body: {
            admin_passphrase: enrollPassphrase,
            preset: enrollPreset,
            acl: enrollAcl,
            node_expires_in_secs: expSecs,
            ticket_ttl_secs: ticketTtlSecs,
          },
        });
        onIssued({ token: res.ticket, kind: "ticket", ttlMin: Math.round(ticketTtlSecs / 60) });
      } else {
        const res = await apiFetch<{ grant: string }>("/cluster/grants", {
          method: "POST",
          body: {
            admin_passphrase: enrollPassphrase,
            target_identity: grantTargetIdentity.trim(),
            preset: enrollPreset,
            acl: enrollAcl,
            node_expires_in_secs: expSecs,
          },
        });
        onIssued({ token: res.grant, kind: "grant", ttlMin: 0 });
        setGrantTargetIdentity("");
      }
      setEnrollPassphrase("");
    });
  };

  return (
    <form class="form-box" onSubmit={handleEnrollSubmit}>
      <div class="row gap-1">
        <SegBar
          value={enrollKind}
          onChange={setEnrollKind}
          options={[
            { value: "ticket", label: t("Online invite") },
            { value: "grant", label: t("Offline grant") },
          ]}
        />
        <HelpTip text={t("Online invite: the other device pastes it to join directly (single-use). Offline grant: paste the other device's ID code to authorize it ahead of time.")} />
      </div>

      {enrollKind === "grant" && (
        <label class="field">
          <LabelWithTip
            label={t("Device ID code")}
            tip={t("Click \"Copy this device's ID code\" on the target machine, then paste it here.")}
          />
          <input
            placeholder={t("Paste device ID code")}
            value={grantTargetIdentity}
            onInput={(e) => setGrantTargetIdentity(e.currentTarget.value)}
          />
        </label>
      )}

      <div class="field">
        <div class="row gap-1" style="justify-content:space-between">
          <LabelWithTip
            label={t("Device role")}
            tip={t("Worker only is safest for temporary machines: runs tools without syncing chats or API keys. Full member syncs everything for your own devices.")}
          />
          <button
            type="button"
            class="link-btn"
            onClick={() => onSelectPreset(enrollPreset === "custom" ? lastEnrollBase : "custom")}
          >
            {enrollPreset === "custom" ? t(presetLabelKey(lastEnrollBase)) : t("Custom permissions")}
          </button>
        </div>
        <div class="role-grid">
          {(
            [
              ["worker", "Worker only", "Tools only, no data synced"],
              ["member", "Full member", "Syncs chats & API keys"],
              ["observer", "Read-only", "Views chats, no API keys"],
            ] as const
          ).map(([presetKey, titleKey, subKey]) => (
            <button
              key={presetKey}
              type="button"
              class={`role-card${enrollPreset === presetKey ? " active" : ""}`}
              onClick={() => onSelectPreset(presetKey)}
            >
              <span class="role-card-title">{t(titleKey)}</span>
              <span class="role-card-sub">{t(subKey)}</span>
            </button>
          ))}
        </div>
      </div>

      <AclPermissionGroups preset={enrollPreset} acl={enrollAcl} onChange={setEnrollAcl} />

      <div class="grid-2">
        <label class="field">
          <LabelWithTip
            label={t("Access duration")}
            tip={t("Optional auto-expiry for temporary devices. Access stops automatically when expired.")}
          />
          <select value={enrollExpiry} onChange={(e) => setEnrollExpiry(e.currentTarget.value)}>
            <ExpiryOptions />
          </select>
        </label>
        {enrollKind === "ticket" ? (
          <label class="field">
            <span>{t("Invite expires")}</span>
            <select
              value={String(ticketTtlSecs)}
              onChange={(e) => setTicketTtlSecs(Number(e.currentTarget.value))}
            >
              <option value="600">{t("10 min")}</option>
              <option value="1800">{t("30 min")}</option>
              <option value="3600">{t("60 min")}</option>
            </select>
          </label>
        ) : (
          <div />
        )}
      </div>

      <RemotePasswordHint />
      <div class="row gap-1">
        <input
          type="password"
          autocomplete="current-password"
          style="flex:1"
          placeholder={t("Enter local admin password")}
          value={enrollPassphrase}
          onInput={(e) => setEnrollPassphrase(e.currentTarget.value)}
        />
        <button
          type="submit"
          class="btn-primary btn-xs"
          disabled={
            busyEnroll ||
            !enrollPassphrase ||
            (enrollKind === "grant" && !grantTargetIdentity.trim())
          }
        >
          {busyEnroll ? t("Generating…") : t("Generate code")}
        </button>
      </div>
    </form>
  );
}

export function IssuedTokenBox({
  issued,
  onDismiss,
}: {
  issued: IssuedTokenInfo;
  onDismiss: () => void;
}) {
  const { t } = useI18n();
  return (
    <div class="form-box">
      <div class="row gap-1" style="justify-content:space-between">
        <span class="small">
          <strong>
            {issued.kind === "grant" ? t("Offline authorization code") : t("One-time invite code")}
          </strong>
          {issued.kind === "ticket" && (
            <span class="muted xs" style="margin-left:8px">
              {t("Single-use, expires in")} {issued.ttlMin}m
            </span>
          )}
        </span>
        <div class="row gap-1">
          <CopyBtn text={issued.token} label={t("Copy")} />
          <button type="button" class="btn-ghost btn-xs" onClick={onDismiss}>
            ×
          </button>
        </div>
      </div>
      <textarea rows={2} readOnly class="mono xs" value={issued.token} />
    </div>
  );
}
