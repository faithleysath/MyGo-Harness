import type { TargetedSubmitEvent } from "preact";
import { useState } from "preact/hooks";
import { ApiError } from "../../api/http.ts";
import { useI18n } from "../../shared/i18n.ts";
import { CopyBtn } from "../../ui/ui.tsx";
import {
  HelpTip,
  LabelWithTip,
  SegBar,
  type RunBusyFn,
} from "./shared.tsx";
import * as clusterApi from "../../api/cluster.ts";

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
  isOwner = false,
  onCopyMyIdentity,
}: {
  busyKey: string | null;
  runBusy: RunBusyFn;
  onNotice: (text: string) => void;
  onSuccess?: () => void;
  showOfflineHint?: boolean;
  allowForce?: boolean;
  isOwner?: boolean;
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
        const res = await clusterApi.joinCluster(force ? { token: tok, force: true, destroy_owner_key: isOwner } : { token: tok });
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
        const baseNotice = `${t("Joined cluster via")} ${res.peer.name || res.peer.node_id}`;
        onNotice(
          renamedParts.length > 0
            ? `${baseNotice}; ${t("Auto-renamed due to name conflicts:")} ${renamedParts.join(", ")}`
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
      <p class="muted">{t("Members share chats and API keys and can run commands on each other’s devices.")}</p>
      {showOfflineHint ? (
        <label class="field">
          <LabelWithTip
            label={t("Join code")}
            tip={t("Paste a one-time invite code or an offline authorization code from the Owner.")}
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
              onClick={() => {
                if (isOwner && !window.confirm(t("Destroy the local Owner vault permanently? Transfer ownership or export a backup first. Without a backup, ownership cannot be recovered."))) return;
                void joinWithToken(pendingForceToken, true);
              }}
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
  onNotice,
  onCopyMyIdentity,
}: {
  busyKey: string | null;
  runBusy: RunBusyFn;
  onNotice: (text: string) => void;
  onCopyMyIdentity: () => void;
}) {
  const { t } = useI18n();
  const [tab, setTab] = useState<"create" | "join">("create");
  const busyInit = busyKey === "init";

  const handleInitCluster = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    const password = String(new FormData(e.currentTarget).get("password"));
    e.currentTarget.reset();
    await runBusy("init", async () => { await clusterApi.initCluster(password); });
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
          <div class="row gap-1" style="flex-wrap:wrap;justify-content:space-between">
            <label class="field">{t("Owner password")}
              <input type="password" name="password" required autocomplete="new-password" />
            </label>
            <span class="xs muted">{t("Export an encrypted backup after creating the cluster.")}</span>
            <button
              type="submit"
              class="btn-primary btn-xs"
              disabled={busyInit}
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
  const [ticketTtlSecs, setTicketTtlSecs] = useState(600);
  const [targetIdentity, setTargetIdentity] = useState("");
  const busyEnroll = busyKey === "enroll";

  const handleEnrollSubmit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!targetIdentity.trim()) return;
    const input = e.currentTarget.querySelector<HTMLInputElement>('input[name="password"]');
    if (!input) return;
    const password = input.value;
    input.value = "";
    await runBusy("enroll", async () => {
      const request = {
        password,
        target_identity: targetIdentity.trim(),
      };
      if (enrollKind === "ticket") {
        const res = await clusterApi.createClusterTicket({ ...request, ticket_ttl_secs: ticketTtlSecs });
        onIssued({ token: res.ticket, kind: "ticket", ttlMin: Math.round(ticketTtlSecs / 60) });
      } else {
        const res = await clusterApi.createClusterGrant(request);
        onIssued({ token: res.grant, kind: "grant", ttlMin: 0 });
      }
      setTargetIdentity("");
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
        <HelpTip text={t("Online invites take effect when the named device redeems the code. Offline grants add the device immediately.")} />
      </div>

      <label class="field">
        <LabelWithTip
          label={t("Device ID code")}
          tip={t("Click \"Copy this device's ID code\" on the target machine, then paste it here.")}
        />
        <input
          required
          placeholder={t("Paste device ID code")}
          value={targetIdentity}
          onInput={(e) => setTargetIdentity(e.currentTarget.value)}
        />
      </label>

      <p class="muted">{t("Members share chats and API keys and can run commands on each other’s devices.")}</p>
      {enrollKind === "ticket" && (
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
      )}

      <div class="row gap-1">
        <input
          type="password"
          autocomplete="off" aria-label={t("Owner password")}
          style="flex:1"
          placeholder={t("Enter Owner password")}
          name="password" required
        />
        <button
          type="submit"
          class="btn-primary btn-xs"
          disabled={
            busyEnroll ||
            !targetIdentity.trim()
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
