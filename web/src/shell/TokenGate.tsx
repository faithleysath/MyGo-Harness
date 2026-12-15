import type { TargetedSubmitEvent } from "preact";
import { useState } from "preact/hooks";
import { PROXIED_NODE_ID, setToken } from "../api/http.ts";
import { errorMessage } from "../shared/errors.ts";
import { useI18n } from "../shared/i18n.ts";
import type { LocalePref } from "../shared/i18n.ts";
import { BrandMark, Icon } from "../ui/Icons.tsx";
import type { ThemePref } from "../shared/types.ts";
import { Spinner } from "../ui/ui.tsx";
import * as clusterApi from "../api/cluster.ts";

export function TokenGate({
  themePref,
  localePref,
  onCycleTheme,
  onCycleLocale,
  onSuccess,
}: {
  themePref: ThemePref;
  localePref: LocalePref;
  onCycleTheme: () => void;
  onCycleLocale: () => void;
  onSuccess: () => void;
}) {
  const { locale, t } = useI18n();
  const [value, setValue] = useState("");
  const [show, setShow] = useState(false);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState("");

  const themeIcon = themePref === "system" ? "monitor" : themePref === "dark" ? "moon" : "sun";
  const themeLabel =
    themePref === "system" ? t("System") : themePref === "dark" ? t("Dark") : t("Light");
  const langLabel = localePref === "auto" ? t("Auto") : locale === "zh" ? "中文" : "EN";

  const submit = async (e: TargetedSubmitEvent<HTMLFormElement>) => {
    e.preventDefault();
    const token = value.trim();
    if (!token) return;
    setBusy(true);
    setErr("");
    try {
      await clusterApi.clusterStatus({ token, scope: "host" });
      setToken(token);
      if (!PROXIED_NODE_ID) {
        try {
          const ret = sessionStorage.getItem("mygo_return_to");
          if (ret && ret.startsWith("/nodes/")) {
            sessionStorage.removeItem("mygo_return_to");
            location.replace(ret);
            return;
          }
        } catch {}
      }
      onSuccess();
    } catch (ex) {
      setErr(errorMessage(ex) || t("Invalid Bearer token"));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div class="gate-wrap">
      <div class="gate-tools">
        <button type="button" class="btn-ghost btn-xs" onClick={onCycleLocale} title={t("Language")}>
          <Icon n="globe" s={13} />
          <span>{langLabel}</span>
        </button>
        <button type="button" class="btn-ghost btn-xs" onClick={onCycleTheme} title={themeLabel}>
          <Icon n={themeIcon} s={13} />
          <span>{themeLabel}</span>
        </button>
      </div>
      <form class="gate-card" onSubmit={submit}>
        <div class="brand">
          <BrandMark size={24} />
          <span class="brand-name">MyGo</span>
        </div>
        <p class="muted">{t("Enter the daemon TCP Bearer token to connect.")}</p>
        {err && <div class="err-inline" role="alert">{err}</div>}
        <div class="token-input-wrap">
          {show ? (
            <input
              key="tok"
              type="text"
              placeholder={t("Bearer token")}
              autoFocus
              value={value}
              onInput={(e) => setValue(e.currentTarget.value)}
            />
          ) : (
            <input
              key="tok"
              type="password"
              autocomplete="current-password"
              placeholder={t("Bearer token")}
              autoFocus
              value={value}
              onInput={(e) => setValue(e.currentTarget.value)}
            />
          )}
          <button
            type="button"
            class="btn-icon"
            title={show ? t("Hide token") : t("Show token")}
            aria-label={show ? t("Hide token") : t("Show token")}
            onClick={() => setShow((v) => !v)}
          >
            <Icon n={show ? "eyeOff" : "eye"} />
          </button>
        </div>
        <button type="submit" class="btn-primary" disabled={busy || !value.trim()}>
          {busy && <Spinner size={13} />}
          <span>{busy ? t("Verifying…") : t("Connect")}</span>
        </button>
        <div class="muted small">
          {t("Run")} <code class="md-inline-code">mygo service status</code>{" "}
          {t("on the host to view the token.")}
        </div>
      </form>
    </div>
  );
}
