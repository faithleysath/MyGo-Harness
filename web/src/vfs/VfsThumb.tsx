import { useEffect, useRef, useState } from "preact/hooks";
import { acquireEntryUrl } from "../api/vfs.ts";
import { Icon } from "../ui/Icons.tsx";
import type { VfsEntryInfo } from "../shared/types.ts";
import { classifyVfsEntry, MAX_THUMB_BYTES } from "./vfsUtils.ts";

export function VfsThumb({ entry }: { entry: VfsEntryInfo }) {
  const hostRef = useRef<HTMLDivElement>(null);
  const [visible, setVisible] = useState(false);
  const [url, setUrl] = useState<string | null>(null);
  const [failed, setFailed] = useState(false);
  const cls = classifyVfsEntry(entry);
  const canThumb = cls.isImage && entry.local_present && !!entry.entry_id && !!entry.revision_id && entry.byte_len > 0 && entry.byte_len <= MAX_THUMB_BYTES;

  useEffect(() => {
    if (!canThumb) return;
    const el = hostRef.current;
    if (!el || typeof IntersectionObserver === "undefined") {
      setVisible(true);
      return;
    }
    const obs = new IntersectionObserver(
      (items) => {
        if (items.some((i) => i.isIntersecting)) {
          setVisible(true);
          obs.disconnect();
        }
      },
      { rootMargin: "120px" }
    );
    obs.observe(el);
    return () => obs.disconnect();
  }, [canThumb, entry.path]);

  useEffect(() => {
    if (!canThumb || !visible) return;
    let alive = true;
    let release: (() => void) | null = null;
    setFailed(false);
    acquireEntryUrl(entry.entry_id!, entry.revision_id!)
      .then((handle) => {
        if (!alive) {
          handle.release();
          return;
        }
        release = handle.release;
        setUrl(handle.url);
      })
      .catch(() => {
        if (alive) setFailed(true);
      });
    return () => {
      alive = false;
      release?.();
    };
  }, [canThumb, visible, entry.entry_id, entry.revision_id]);

  return (
    <div ref={hostRef} class={`vfs-card-media cat-${cls.category}`}>
      {canThumb && url && !failed ? (
        <img src={url} alt="" class="vfs-card-thumb media-img" loading="lazy" decoding="async" />
      ) : (
        <span class={`vfs-card-icon-wrap cat-${cls.category}`} aria-hidden="true">
          <Icon n={cls.icon} s={26} />
        </span>
      )}
    </div>
  );
}
