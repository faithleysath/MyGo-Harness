import { useEffect, useState } from "preact/hooks";
import {
  api,
  authorize,
  forget,
  restore,
  SessionPaused,
  type Extension,
} from "../api";
import { I18nContext } from "../shared/i18n";
import { BrandMark } from "../ui/Icons";
import { Spinner } from "../ui/ui";
import { useAppearance } from "./useAppearance";
import { TokenGate } from "./TokenGate";
import { Workspace, type Model } from "./Workspace";

export function App({ ticket }: { ticket: string | null }) {
  const appearance = useAppearance(),
    { t, locale } = appearance;
  const [phase, set] = useState<"connecting" | "workspace" | "gate" | "locked">(
    "connecting",
  );
  const [expired, fail] = useState(false);
  const [models, setModels] = useState<Model[]>([]),
    [extensions, setExt] = useState<Extension[]>([]);
  async function load() {
    const [ext, models] = await Promise.all([api("extensions"), api("models")]);
    setExt(ext);
    setModels(models);
  }
  function gate() {
    forget();
    fail(true);
    set((current) =>
      current === "workspace" || current === "locked" ? "locked" : "gate",
    );
  }
  useEffect(() => {
    window.addEventListener("mygo:expired", gate);
    async function connect() {
      if (!(await restore(ticket))) {
        set("gate");
        return;
      }
      await load();
      set("workspace");
    }
    void connect().catch(gate);
    return () => window.removeEventListener("mygo:expired", gate);
  }, []);
  return (
    <I18nContext.Provider value={locale}>
      {phase === "connecting" ? (
        <div class="gate-wrap">
          <div class="boot-card">
            <BrandMark size={40} />
            <Spinner />
            {t("Connecting…")}
          </div>
        </div>
      ) : null}
      {(phase === "workspace" || phase === "locked") && (
        <SessionPaused.Provider value={phase === "locked"}>
          <Workspace {...{ appearance, models, extensions, load }} />
        </SessionPaused.Provider>
      )}
      {(phase === "gate" || phase === "locked") && (
        <TokenGate
          {...appearance}
          expired={expired}
          onCycleTheme={appearance.cycleTheme}
          onCycleLocale={appearance.cycleLocale}
          onSuccess={async (token) => {
            authorize(token);
            try {
              await load();
              set("workspace");
            } catch (e) {
              forget();
              throw e;
            }
          }}
        />
      )}
    </I18nContext.Provider>
  );
}
