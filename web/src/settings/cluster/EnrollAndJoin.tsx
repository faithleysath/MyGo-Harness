import { NewPassword } from "./shared.tsx";
import type { TargetedSubmitEvent } from "preact";
import { useState } from "preact/hooks";
import { ApiError } from "../../api/http.ts";
import { useI18n } from "../../shared/i18n.ts";
import { CopyBtn } from "../../ui/ui.tsx";
import {
  LabelWithTip,
  SegBar,
  type RunBusyFn,
} from "./shared.tsx";
import * as clusterApi from "../../api/cluster.ts";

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
        const res = await clusterApi.joinCluster(force ? { token: tok, force: true } : { token: tok });
        setJoinToken("");
        setPendingForceToken("");
        onSuccess?.();
        onNotice(`${t("Joined cluster via")} ${res.peer.name || res.peer.node_id}`);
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
        placeholder={t("Paste authorization code")}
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
            tip={t("Paste the authorization code issued for this device.")}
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
              <NewPassword name="password" />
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
  onIssued: (info: string) => void;
}) {
  const { t } = useI18n();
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
      const res = await clusterApi.createClusterGrant(request);
      onIssued(res.grant);
      setTargetIdentity("");
    });
  };

  return (
    <form class="form-box" onSubmit={handleEnrollSubmit}>
      <p class="muted">{t("Generating a code adds the device immediately.")}</p>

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
  issued: string;
  onDismiss: () => void;
}) {
  const { t } = useI18n();
  return (
    <div class="form-box">
      <div class="row gap-1" style="justify-content:space-between">
        <span class="small">
          <strong>
            {t("Offline authorization code")}
          </strong>
        </span>
        <div class="row gap-1">
          <CopyBtn text={issued} label={t("Copy")} />
          <button type="button" class="btn-ghost btn-xs" onClick={onDismiss}>
            ×
          </button>
        </div>
      </div>
      <textarea rows={2} readOnly class="mono xs" value={issued} />
    </div>
  );
}
