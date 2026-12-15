import { useEffect, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import { useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import { Markdown } from "../preview/markdown.tsx";
import type { ChangelogEntry, ChangelogResponse, UpdateCheck } from "../shared/types.ts";
import { ModalDialog } from "../ui/ui.tsx";
import * as systemApi from "../api/system.ts";

export function ChangelogModal({
  open,
  updateCheck,
  onClose,
}: {
  open: boolean;
  updateCheck: UpdateCheck | null;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const [source, setSource] = useState<"releases" | "embedded">("embedded");
  const [embedded, setEmbedded] = useState<ChangelogResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState("");

  const remoteReleases = (updateCheck?.releases || []).filter((r) => Boolean(r.body?.trim()));
  const hasRemote = remoteReleases.length > 0;

  useEffect(() => {
    if (!open) return;
    setSource(hasRemote && updateCheck?.update_available ? "releases" : "embedded");
    if (embedded) return;
    setLoading(true);
    setErr("");
    systemApi.getSystemChangelog()
      .then((data) => setEmbedded(data))
      .catch((e) => setErr(errorMessage(e)))
      .finally(() => setLoading(false));
  }, [open]);

  const entries: Array<{
    key: string;
    version: string;
    date: string | null;
    body: string;
    url?: string | null;
    prerelease?: boolean;
    isCurrent?: boolean;
  }> =
    source === "releases" && hasRemote
      ? remoteReleases.map((r) => ({
          key: r.tag_name,
          version: r.tag_name,
          date: r.published_at ? r.published_at.slice(0, 10) : null,
          body: r.body,
          url: r.html_url,
          prerelease: r.prerelease,
          isCurrent:
            embedded?.release_version === r.version ||
            updateCheck?.current_version.split("+")[0] === r.version,
        }))
      : (embedded?.entries || []).map((e: ChangelogEntry) => ({
          key: e.version,
          version: e.version,
          date: e.date,
          body: e.body,
          isCurrent:
            embedded != null &&
            (e.version === embedded.release_version || e.version === `v${embedded.release_version}`),
        }));

  return (
    <ModalDialog
      open={open}
      onClose={onClose}
      ariaLabel={t("Changelog")}
      className="modal modal-changelog"
    >
      <div class="modal-head">
        <div class="row gap-2" style="min-width:0;flex-wrap:wrap">
          <span class="modal-title">{t("Changelog")}</span>
          {hasRemote && (
            <div class="segmented">
              <button
                type="button"
                class={`seg-btn ${source === "releases" ? "active" : ""}`}
                onClick={() => setSource("releases")}
              >
                {t("Releases")}
              </button>
              <button
                type="button"
                class={`seg-btn ${source === "embedded" ? "active" : ""}`}
                onClick={() => setSource("embedded")}
              >
                {t("Built-in")}
              </button>
            </div>
          )}
        </div>
        <button type="button" class="btn-icon" aria-label={t("Close")} onClick={onClose}>
          <Icon n="x" s={16} />
        </button>
      </div>
      <div class="modal-body no-scrollbar">
        {err && <div class="err-inline" role="alert">{err}</div>}
        {loading && !embedded && <div class="muted small">{t("Loading…")}</div>}
        {!loading && entries.length === 0 && (
          <div class="empty-hint">{t("No changelog entries available.")}</div>
        )}
        <div class="changelog-list">
          {entries.map((entry) => (
            <article key={entry.key} class="changelog-entry">
              <div class="changelog-entry-head">
                <div class="row gap-1" style="flex-wrap:wrap">
                  <strong class="mono">{entry.version}</strong>
                  {entry.isCurrent && <span class="pill pill-succeeded">{t("Current")}</span>}
                  {entry.prerelease && <span class="pill pill-paused">{t("Prerelease")}</span>}
                </div>
                <div class="row gap-2">
                  {entry.date && <span class="muted small mono">{entry.date}</span>}
                  {entry.url && (
                    <a
                      class="link-btn row gap-1"
                      href={entry.url}
                      target="_blank"
                      rel="noopener noreferrer"
                    >
                      <span>GitHub</span>
                      <Icon n="external" s={11} />
                    </a>
                  )}
                </div>
              </div>
              <div class="changelog-entry-body">
                <Markdown text={entry.body} />
              </div>
            </article>
          ))}
        </div>
      </div>
    </ModalDialog>
  );
}
