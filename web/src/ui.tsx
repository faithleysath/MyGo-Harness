import type { ComponentChildren } from "preact";
import { useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { acquireMediaUrl, copyText } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { IconName } from "./Icons.tsx";

export interface MenuSelectOption {
  value: string;
  label: string;
  sublabel?: string;
  group?: string;
  dot?: "online" | "offline" | "self";
  disabled?: boolean;
}

export interface MenuSelectProps {
  value: string;
  options: MenuSelectOption[];
  onChange: (value: string) => void;
  placeholder?: string;
  fallbackLabel?: string;
  fallbackMuted?: boolean;
  disabled?: boolean;
  title?: string;
  ariaLabel?: string;
  placement?: "top" | "bottom";
  align?: "left" | "right";
  searchable?: boolean;
  searchPlaceholder?: string;
  allowCustomValue?: boolean;
  emptyText?: string;
  compact?: boolean;
  leadingIcon?: IconName;
  footerAction?: { label: string; icon?: IconName; onClick: () => void };
  className?: string;
}

export function MenuSelect({
  value,
  options,
  onChange,
  placeholder = "",
  fallbackLabel,
  fallbackMuted = false,
  disabled = false,
  title,
  ariaLabel,
  placement = "bottom",
  align = "left",
  searchable = false,
  searchPlaceholder = "Filter…",
  allowCustomValue = false,
  emptyText = "No options",
  compact = false,
  leadingIcon,
  footerAction,
  className = "",
}: MenuSelectProps) {
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [focusIdx, setFocusIdx] = useState(-1);
  const wrapRef = useRef<HTMLDivElement>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const searchRef = useRef<HTMLInputElement>(null);
  const listId = useId();

  const selectedOption = useMemo(
    () => options.find((o) => o.value === value) || null,
    [options, value]
  );

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return options;
    return options.filter((o) =>
      `${o.label} ${o.sublabel || ""} ${o.value} ${o.group || ""}`.toLowerCase().includes(q)
    );
  }, [options, query]);

  const trimmedQuery = query.trim();
  const canApplyCustom =
    allowCustomValue &&
    Boolean(trimmedQuery) &&
    !options.some((o) => o.value === trimmedQuery);

  useEffect(() => {
    if (!open) return;
    const onDown = (e: MouseEvent) => {
      if (wrapRef.current && !wrapRef.current.contains(e.target as Node)) {
        setOpen(false);
        setQuery("");
      }
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault();
        e.stopPropagation();
        setOpen(false);
        setQuery("");
        triggerRef.current?.focus();
      }
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onKey);
    };
  }, [open]);

  useEffect(() => {
    if (open) {
      const curIdx = filtered.findIndex((o) => o.value === value && !o.disabled);
      setFocusIdx(curIdx >= 0 ? curIdx : filtered.findIndex((o) => !o.disabled));
      if (searchable) {
        requestAnimationFrame(() => searchRef.current?.focus());
      }
    } else {
      setQuery("");
      setFocusIdx(-1);
    }
  }, [open]);

  useEffect(() => {
    if (!open) return;
    setFocusIdx(filtered.findIndex((o) => !o.disabled));
  }, [query]);

  const moveFocus = (dir: 1 | -1) => {
    if (!filtered.length) return;
    let idx = focusIdx;
    for (let step = 0; step < filtered.length; step++) {
      idx = (idx + dir + filtered.length) % filtered.length;
      if (!filtered[idx].disabled) {
        setFocusIdx(idx);
        return;
      }
    }
  };

  const commitValue = (next: string) => {
    setOpen(false);
    setQuery("");
    if (next !== value) onChange(next);
    triggerRef.current?.focus();
  };

  const onKeyDown = (e: KeyboardEvent) => {
    if (disabled) return;
    if (!open) {
      if (e.key === "ArrowDown" || e.key === "ArrowUp" || e.key === "Enter" || e.key === " ") {
        e.preventDefault();
        setOpen(true);
      }
      return;
    }
    if (e.key === "ArrowDown") {
      e.preventDefault();
      moveFocus(1);
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      moveFocus(-1);
    } else if (e.key === "Enter") {
      e.preventDefault();
      if (focusIdx >= 0 && filtered[focusIdx] && !filtered[focusIdx].disabled) {
        commitValue(filtered[focusIdx].value);
      } else if (canApplyCustom) {
        commitValue(trimmedQuery);
      }
    }
  };

  const displayLabel = selectedOption?.label || fallbackLabel || placeholder;
  const isFallback = !selectedOption && Boolean(fallbackLabel);
  const hasGroups = filtered.some((o) => o.group);
  let lastGroup: string | undefined;

  return (
    <div
      ref={wrapRef}
      class={`menu-select ${compact ? "compact" : ""} ${open ? "is-open" : ""} ${className}`}
      onKeyDown={onKeyDown}
    >
      <button
        ref={triggerRef}
        type="button"
        class={`menu-select-trigger ${compact ? "compact" : ""} ${!selectedOption && !fallbackLabel ? "is-placeholder" : ""} ${isFallback && fallbackMuted ? "is-warn" : ""}`}
        disabled={disabled}
        title={title || displayLabel}
        aria-label={ariaLabel || title}
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-controls={open ? listId : undefined}
        onClick={() => !disabled && setOpen((v) => !v)}
      >
        {leadingIcon && <Icon n={leadingIcon} s={13} cls="menu-select-lead" />}
        {selectedOption?.dot && (
          <span class={`node-dot node-dot-${selectedOption.dot}`} aria-hidden="true" />
        )}
        <span class="menu-select-label truncate">{displayLabel}</span>
        <Icon n="chevronDown" s={12} cls={`chev-flip ${open ? "open" : ""}`} />
      </button>

      {open && (
        <div
          id={listId}
          role="listbox"
          class={`menu-popover place-${placement} align-${align}`}
        >
          {searchable && (
            <div class="menu-search">
              <Icon n="search" s={12} />
              <input
                ref={searchRef}
                type="text"
                value={query}
                placeholder={searchPlaceholder}
                onInput={(e) => setQuery(e.currentTarget.value)}
              />
              {query && (
                <button
                  type="button"
                  class="search-clear"
                  tabIndex={-1}
                  onClick={() => setQuery("")}
                >
                  <Icon n="x" s={11} />
                </button>
              )}
            </div>
          )}

          <div class="menu-list no-scrollbar">
            {canApplyCustom && (
              <button
                type="button"
                role="option"
                class="menu-opt"
                onClick={() => commitValue(trimmedQuery)}
              >
                <span class="menu-opt-main truncate mono">{trimmedQuery}</span>
                <span class="menu-opt-sub">↵</span>
              </button>
            )}

            {filtered.length === 0 && !canApplyCustom && (
              <div class="menu-empty">{emptyText}</div>
            )}

            {filtered.map((opt, idx) => {
              const showGroup = hasGroups && opt.group && opt.group !== lastGroup;
              if (opt.group) lastGroup = opt.group;
              const isSelected = opt.value === value;
              const isFocused = idx === focusIdx;
              return (
                <div key={`${opt.group || ""}:${opt.value}`}>
                  {showGroup && <div class="menu-group">{opt.group}</div>}
                  <button
                    type="button"
                    role="option"
                    aria-selected={isSelected}
                    disabled={opt.disabled}
                    class={`menu-opt ${isSelected ? "is-selected" : ""} ${isFocused ? "is-focused" : ""}`}
                    onMouseEnter={() => !opt.disabled && setFocusIdx(idx)}
                    onClick={() => !opt.disabled && commitValue(opt.value)}
                  >
                    {opt.dot && <span class={`node-dot node-dot-${opt.dot}`} aria-hidden="true" />}
                    <span class="menu-opt-body">
                      <span class="menu-opt-main truncate">{opt.label}</span>
                      {opt.sublabel && <span class="menu-opt-sub truncate">{opt.sublabel}</span>}
                    </span>
                    {isSelected && <Icon n="check" s={12} cls="menu-opt-check" />}
                  </button>
                </div>
              );
            })}
          </div>

          {footerAction && (
            <div class="menu-footer">
              <button
                type="button"
                class="menu-opt menu-footer-btn"
                onClick={() => {
                  setOpen(false);
                  setQuery("");
                  footerAction.onClick();
                }}
              >
                {footerAction.icon && <Icon n={footerAction.icon} s={12} />}
                <span>{footerAction.label}</span>
              </button>
            </div>
          )}
        </div>
      )}
    </div>
  );
}

export type ActionMenuItem =
  | { type: "separator" }
  | {
      type?: "item";
      label: string;
      icon?: IconName;
      shortcut?: string;
      danger?: boolean;
      disabled?: boolean;
      onClick: () => void;
    };

export function ActionMenu({
  items,
  ariaLabel,
  align = "right",
  triggerClass = "btn-icon btn-xs",
  iconSize = 14,
}: {
  items: ActionMenuItem[];
  ariaLabel: string;
  align?: "left" | "right";
  triggerClass?: string;
  iconSize?: number;
}) {
  const [open, setOpen] = useState(false);
  const [focusIdx, setFocusIdx] = useState(-1);
  const wrapRef = useRef<HTMLDivElement>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);

  const actionableIndices = useMemo(() => {
    const out: number[] = [];
    items.forEach((it, idx) => {
      if (it.type !== "separator" && !it.disabled) out.push(idx);
    });
    return out;
  }, [items]);

  useEffect(() => {
    if (!open) {
      setFocusIdx(-1);
      return;
    }
    const onDown = (e: MouseEvent) => {
      if (wrapRef.current && !wrapRef.current.contains(e.target as Node)) setOpen(false);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault();
        e.stopPropagation();
        setOpen(false);
        triggerRef.current?.focus();
      }
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onKey);
    };
  }, [open]);

  if (!items.length) return null;

  const moveFocus = (dir: 1 | -1) => {
    if (!actionableIndices.length) return;
    const cur = actionableIndices.indexOf(focusIdx);
    const next =
      cur === -1
        ? dir === 1
          ? 0
          : actionableIndices.length - 1
        : (cur + dir + actionableIndices.length) % actionableIndices.length;
    setFocusIdx(actionableIndices[next]);
  };

  const onWrapKeyDown = (e: KeyboardEvent) => {
    if (!open) return;
    if (e.key === "ArrowDown") {
      e.preventDefault();
      moveFocus(1);
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      moveFocus(-1);
    } else if (e.key === "Enter" || e.key === " ") {
      if (focusIdx >= 0) {
        const it = items[focusIdx];
        if (it && it.type !== "separator" && !it.disabled) {
          e.preventDefault();
          setOpen(false);
          it.onClick();
        }
      }
    }
  };

  return (
    <div ref={wrapRef} class="action-menu-wrap" onKeyDown={onWrapKeyDown}>
      <button
        ref={triggerRef}
        type="button"
        class={`${triggerClass} ${open ? "active-icon" : ""}`}
        aria-label={ariaLabel}
        title={ariaLabel}
        aria-haspopup="menu"
        aria-expanded={open}
        onClick={(e) => {
          e.stopPropagation();
          setOpen((v) => !v);
        }}
      >
        <Icon n="more" s={iconSize} />
      </button>
      {open && (
        <div class={`menu-popover place-bottom align-${align} action-menu-pop`} role="menu">
          <div class="menu-list no-scrollbar">
            {items.map((it, idx) => {
              if (it.type === "separator") {
                return <div key={`sep-${idx}`} class="menu-sep" role="separator" />;
              }
              return (
                <button
                  key={idx}
                  type="button"
                  role="menuitem"
                  disabled={it.disabled}
                  class={`menu-opt ${it.danger ? "is-danger" : ""} ${idx === focusIdx ? "is-focused" : ""}`}
                  onMouseEnter={() => !it.disabled && setFocusIdx(idx)}
                  onClick={(e) => {
                    e.stopPropagation();
                    setOpen(false);
                    it.onClick();
                  }}
                >
                  {it.icon && <Icon n={it.icon} s={13} />}
                  <span class="menu-opt-main truncate">{it.label}</span>
                  {it.shortcut && <kbd class="menu-opt-kbd">{it.shortcut}</kbd>}
                </button>
              );
            })}
          </div>
        </div>
      )}
    </div>
  );
}

export interface ToastItem {
  id: number;
  text: string;
  tone?: "default" | "ok" | "danger";
}

export function ToastHost({ toasts }: { toasts: ToastItem[] }) {
  if (!toasts.length) return null;
  return (
    <div class="toast-host" role="status" aria-live="polite">
      {toasts.map((toast) => (
        <div key={toast.id} class={`toast-item tone-${toast.tone || "default"}`}>
          {toast.tone === "ok" && <Icon n="check" s={13} />}
          {toast.tone === "danger" && <Icon n="alert" s={13} />}
          <span>{toast.text}</span>
        </div>
      ))}
    </div>
  );
}

export function Spinner({ size = 14 }: { size?: number }) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 16 16"
      fill="none"
      class="ui-spinner"
      aria-hidden="true"
    >
      <circle cx="8" cy="8" r="6" stroke="currentColor" stroke-width="1.75" opacity="0.22" />
      <path d="M14 8a6 6 0 0 0-6-6" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" />
    </svg>
  );
}

export function SkeletonLines({
  rows = 4,
  compact = false,
}: {
  rows?: number;
  compact?: boolean;
}) {
  const widths = ["72%", "92%", "64%", "84%", "58%", "78%"];
  return (
    <div class={`ui-skeleton-stack ${compact ? "is-compact" : ""}`} aria-busy="true" aria-live="polite">
      {Array.from({ length: rows }).map((_, i) => (
        <div key={i} class="ui-skeleton-row" style={`animation-delay:${i * 75}ms`}>
          <div class="ui-skeleton-bar" style={`width:${widths[i % widths.length]}`} />
          {!compact && <div class="ui-skeleton-bar is-sub" style={`width:${widths[(i + 2) % widths.length]}`} />}
        </div>
      ))}
    </div>
  );
}

export function EmptyState({
  icon,
  title,
  description,
  actions,
  compact = false,
}: {
  icon: IconName;
  title: string;
  description?: string;
  actions?: ComponentChildren;
  compact?: boolean;
}) {
  return (
    <div class={`ui-empty-state ${compact ? "is-compact" : ""}`}>
      <div class="ui-empty-icon" aria-hidden="true">
        <Icon n={icon} s={compact ? 18 : 20} />
      </div>
      <h3 class="ui-empty-title">{title}</h3>
      {description && <p class="ui-empty-desc">{description}</p>}
      {actions && <div class="ui-empty-actions">{actions}</div>}
    </div>
  );
}

export interface ConfirmDialogProps {
  open: boolean;
  title: string;
  description?: string;
  confirmLabel: string;
  cancelLabel?: string;
  danger?: boolean;
  busy?: boolean;
  onConfirm: () => void | Promise<void>;
  onCancel: () => void;
}

export function ConfirmDialog({
  open,
  title,
  description,
  confirmLabel,
  cancelLabel,
  danger = true,
  busy = false,
  onConfirm,
  onCancel,
}: ConfirmDialogProps) {
  const { t } = useI18n();
  const [submitting, setSubmitting] = useState(false);
  const locked = busy || submitting;

  useEffect(() => {
    if (!open) setSubmitting(false);
  }, [open]);

  const handleConfirm = async () => {
    if (locked) return;
    setSubmitting(true);
    try {
      await onConfirm();
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <ModalDialog
      open={open}
      onClose={() => {
        if (!locked) onCancel();
      }}
      ariaLabel={title}
      className="modal modal-compact confirm-dialog"
      closeOnBackdrop={false}
    >
      <div class="confirm-body">
        <div class={`confirm-icon ${danger ? "is-danger" : ""}`} aria-hidden="true">
          <Icon n={danger ? "alert" : "spark"} s={18} />
        </div>
        <div class="confirm-copy">
          <h2 class="confirm-title">{title}</h2>
          {description && <p class="confirm-desc">{description}</p>}
        </div>
      </div>
      <div class="confirm-foot">
        <button
          type="button"
          class="btn-ghost btn-sm"
          disabled={locked}
          autoFocus
          onClick={onCancel}
        >
          {cancelLabel || t("Cancel")}
        </button>
        <button
          type="button"
          class={`${danger ? "btn-danger-solid" : "btn-primary"} btn-sm`}
          disabled={locked}
          onClick={() => void handleConfirm()}
        >
          {locked && <Spinner size={12} />}
          <span>{confirmLabel}</span>
        </button>
      </div>
    </ModalDialog>
  );
}

export function parseErrorSummary(raw: string): { summary: string; hasDetail: boolean } {
  const trimmed = raw.trim();
  if (!trimmed) return { summary: "", hasDetail: false };
  const httpMatch = trimmed.match(/HTTP\s+(\d{3})(?:\s+([^:{]+))?/i);
  const braceIdx = trimmed.indexOf("{");
  if (braceIdx !== -1) {
    try {
      const parsed = JSON.parse(trimmed.slice(braceIdx)) as Record<string, unknown>;
      const nested =
        parsed && typeof parsed.error === "object" && parsed.error !== null
          ? (parsed.error as Record<string, unknown>)
          : parsed;
      const msg =
        (typeof nested.message === "string" && nested.message) ||
        (typeof parsed.message === "string" && parsed.message) ||
        (typeof parsed.error === "string" && parsed.error) ||
        "";
      if (msg) {
        const prefix = httpMatch ? `HTTP ${httpMatch[1]}: ` : "";
        return { summary: `${prefix}${msg}`.trim(), hasDetail: true };
      }
    } catch {}
  }
  const firstLine = trimmed.split("\n")[0];
  const hasDetail = trimmed.includes("\n") || trimmed.length > 140;
  return {
    summary: firstLine.length > 140 ? `${firstLine.slice(0, 140)}…` : firstLine,
    hasDetail,
  };
}

export function InlineConfirm({
  confirmLabel,
  cancelLabel,
  onConfirm,
  onCancel,
  disabled,
  children,
}: {
  confirmLabel: string;
  cancelLabel: string;
  onConfirm: () => void;
  onCancel: () => void;
  disabled?: boolean;
  children?: ComponentChildren;
}) {
  return (
    <span class="row gap-1 inline-confirm">
      {children}
      <button type="button" class="btn-danger btn-xs" disabled={disabled} onClick={onConfirm}>
        {confirmLabel}
      </button>
      <button type="button" class="btn-ghost btn-xs" disabled={disabled} onClick={onCancel}>
        {cancelLabel}
      </button>
    </span>
  );
}

export function useImeGuard() {
  const composingRef = useRef(false);
  const endedAtRef = useRef<number | null>(null);
  return {
    onCompositionStart: () => {
      composingRef.current = true;
    },
    onCompositionEnd: (e: CompositionEvent) => {
      composingRef.current = false;
      endedAtRef.current = e.timeStamp;
    },
    isImeEnter: (e: KeyboardEvent) => {
      if (e.isComposing || e.keyCode === 229 || composingRef.current) return true;
      if (
        e.key === "Enter" &&
        endedAtRef.current !== null &&
        Math.abs(e.timeStamp - endedAtRef.current) < 60
      ) {
        endedAtRef.current = null;
        return true;
      }
      return false;
    },
  };
}

function pointerOutsideRect(e: PointerEvent, el: HTMLElement): boolean {
  const r = el.getBoundingClientRect();
  return e.clientX < r.left || e.clientX > r.right || e.clientY < r.top || e.clientY > r.bottom;
}

export function ModalDialog({
  open,
  onClose,
  ariaLabel,
  className = "modal",
  closeOnBackdrop = true,
  children,
}: {
  open: boolean;
  onClose: () => void;
  ariaLabel: string;
  className?: string;
  closeOnBackdrop?: boolean;
  children: ComponentChildren;
}) {
  const dialogRef = useRef<HTMLDialogElement>(null);
  const [rendered, setRendered] = useState(open);
  const closeSeqRef = useRef(0);
  const pressedOutsideRef = useRef(false);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;
  const closeOnBackdropRef = useRef(closeOnBackdrop);
  closeOnBackdropRef.current = closeOnBackdrop;

  useLayoutEffect(() => {
    if (open) setRendered(true);
  }, [open]);

  useEffect(() => {
    const dialog = dialogRef.current;
    if (!dialog) return;

    const seq = ++closeSeqRef.current;
    if (open) {
      dialog.removeAttribute("data-closing");
      if (!dialog.open) {
        try {
          dialog.showModal();
          if (!dialog.querySelector("[autofocus]")) {
            dialog.focus({ preventScroll: true });
          }
        } catch {
          dialog.setAttribute("open", "");
        }
      }
      return;
    }

    if (!dialog.open) {
      setRendered(false);
      return;
    }

    dialog.setAttribute("data-closing", "");
    // Flush style so CSS exit transitions are active before querying getAnimations().
    void getComputedStyle(dialog).opacity;
    const animations =
      typeof dialog.getAnimations === "function" ? dialog.getAnimations({ subtree: false }) : [];
    const finish = () => {
      if (closeSeqRef.current !== seq) return;
      dialog.removeAttribute("data-closing");
      if (dialog.open) dialog.close();
      setRendered(false);
    };

    if (animations.length === 0) {
      if (matchMedia("(prefers-reduced-motion: reduce)").matches) {
        finish();
        return;
      }
      const id = setTimeout(finish, 180);
      return () => clearTimeout(id);
    }

    let settled = false;
    const timer = setTimeout(() => {
      if (!settled) {
        settled = true;
        finish();
      }
    }, 260);
    void Promise.allSettled(animations.map((a) => a.finished)).then(() => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        finish();
      }
    });
    return () => {
      settled = true;
      clearTimeout(timer);
    };
  }, [open, rendered]);

  useEffect(() => {
    const dialog = dialogRef.current;
    if (!dialog) return;
    const onCancel = (e: Event) => {
      e.preventDefault();
      onCloseRef.current();
    };
    dialog.addEventListener("cancel", onCancel);
    const hasNativeClosedBy =
      typeof HTMLDialogElement !== "undefined" && "closedBy" in HTMLDialogElement.prototype;
    if (hasNativeClosedBy) {
      return () => {
        dialog.removeEventListener("cancel", onCancel);
      };
    }
    const onPointerDown = (e: PointerEvent) => {
      pressedOutsideRef.current = pointerOutsideRect(e, dialog);
    };
    const onPointerUp = (e: PointerEvent) => {
      const outside = pressedOutsideRef.current && pointerOutsideRect(e, dialog);
      pressedOutsideRef.current = false;
      if (outside && closeOnBackdropRef.current) {
        onCloseRef.current();
      }
    };
    dialog.addEventListener("pointerdown", onPointerDown);
    dialog.addEventListener("pointerup", onPointerUp);
    return () => {
      dialog.removeEventListener("cancel", onCancel);
      dialog.removeEventListener("pointerdown", onPointerDown);
      dialog.removeEventListener("pointerup", onPointerUp);
    };
  }, [rendered]);

  if (!rendered) return null;

  const closedByProps = { closedby: closeOnBackdrop ? "any" : "closerequest" } as Record<
    string,
    string
  >;

  return (
    <dialog ref={dialogRef} tabIndex={-1} class={`ui-dialog ${className}`} aria-label={ariaLabel} {...closedByProps}>
      {children}
    </dialog>
  );
}

export function CopyBtn({ text, label }: { text: string; label?: string }) {
  const { t } = useI18n();
  const [copied, setCopied] = useState(false);
  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  useEffect(() => {
    return () => {
      if (timerRef.current !== null) clearTimeout(timerRef.current);
    };
  }, []);

  const onCopy = async () => {
    if (await copyText(text)) {
      if (timerRef.current !== null) clearTimeout(timerRef.current);
      setCopied(true);
      timerRef.current = setTimeout(() => {
        setCopied(false);
        timerRef.current = null;
      }, 1400);
    }
  };

  return (
    <button
      type="button"
      class="copy-btn"
      title={copied ? t("Copied") : t("Copy")}
      aria-label={t("Copy")}
      onClick={onCopy}
    >
      <Icon n={copied ? "check" : "copy"} s={12} />
      {label && <span>{copied ? t("Copied") : label}</span>}
    </button>
  );
}

export function Lightbox({
  attachmentId,
  directSrc,
  onClose,
}: {
  attachmentId?: string | null;
  directSrc?: { url: string; alt?: string } | null;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const [url, setUrl] = useState<string | null>(null);
  const [altId, setAltId] = useState<string>("");
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;

  useEffect(() => {
    if (directSrc) {
      setUrl(directSrc.url);
      setAltId(directSrc.alt || "Image");
      return;
    }
    if (!attachmentId) {
      setUrl(null);
      return;
    }
    let alive = true;
    let release: (() => void) | null = null;
    setAltId(attachmentId);
    acquireMediaUrl(attachmentId)
      .then((handle) => {
        if (!alive) {
          handle.release();
          return;
        }
        release = handle.release;
        setUrl(handle.url);
      })
      .catch(() => {
        if (alive) onCloseRef.current();
      });
    return () => {
      alive = false;
      release?.();
    };
  }, [attachmentId, directSrc]);

  const isOpen = Boolean((attachmentId || directSrc) && url);

  return (
    <ModalDialog
      open={isOpen}
      onClose={onClose}
      ariaLabel={t("Close preview")}
      className="lightbox-dialog"
    >
      <div class="lightbox-frame" onClick={onClose}>
        <button type="button" class="lightbox-close" aria-label={t("Close preview")} onClick={onClose}>
          <Icon n="x" s={18} />
        </button>
        {url && <img src={url} alt={altId} onClick={(e) => e.stopPropagation()} />}
      </div>
    </ModalDialog>
  );
}

export type ContextMenuItem =
  | { type: "separator"; key?: string }
  | {
      type?: "item";
      key: string;
      label: string;
      icon?: IconName;
      shortcut?: string;
      danger?: boolean;
      disabled?: boolean;
      onSelect: () => void;
    };

export interface ContextMenuState {
  x: number;
  y: number;
  items: ContextMenuItem[];
  ariaLabel?: string;
}

/**
 * Returns true when the browser's native right-click menu should be preserved
 * (inside text inputs/textareas or when the user has highlighted text to copy).
 */
export function shouldAllowNativeContextMenu(e: MouseEvent, allowInInputs = false): boolean {
  const target = e.target as HTMLElement | null;
  if (!allowInInputs && target?.closest('input, textarea, [contenteditable="true"]')) {
    return true;
  }
  const sel = typeof window !== "undefined" ? window.getSelection()?.toString().trim() : "";
  return Boolean(sel && sel.length > 0);
}

let activeContextMenuCloser: (() => void) | null = null;

export function ContextMenu({
  menu,
  onClose,
}: {
  menu: ContextMenuState | null;
  onClose: () => void;
}) {
  const menuRef = useRef<HTMLDivElement>(null);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;
  const selfCloserRef = useRef<() => void>(() => onCloseRef.current());
  const [pos, setPos] = useState<{ left: number; top: number } | null>(null);
  const [activeIdx, setActiveIdx] = useState(-1);

  const actionableIndices = useMemo(() => {
    if (!menu) return [] as number[];
    const out: number[] = [];
    menu.items.forEach((it, idx) => {
      if (it.type !== "separator" && !it.disabled) out.push(idx);
    });
    return out;
  }, [menu]);

  useLayoutEffect(() => {
    const el = menuRef.current;
    if (!menu || !el) {
      if (activeContextMenuCloser === selfCloserRef.current) {
        activeContextMenuCloser = null;
      }
      setPos(null);
      return;
    }
    if (activeContextMenuCloser && activeContextMenuCloser !== selfCloserRef.current) {
      activeContextMenuCloser();
    }
    activeContextMenuCloser = selfCloserRef.current;
    const supportsPopover = typeof (el as HTMLElement & { showPopover?: () => void }).showPopover === "function";
    if (supportsPopover) {
      try {
        if (!el.matches(":popover-open")) {
          (el as HTMLElement & { showPopover: () => void }).showPopover();
        }
      } catch {}
    }
    const rect = el.getBoundingClientRect();
    const pad = 8;
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    let left = menu.x;
    let top = menu.y;
    if (left + rect.width > vw - pad) left = Math.max(pad, menu.x - rect.width);
    if (top + rect.height > vh - pad) top = Math.max(pad, menu.y - rect.height);
    if (left < pad) left = pad;
    if (top < pad) top = pad;
    setPos({ left: Math.round(left), top: Math.round(top) });
    setActiveIdx(-1);
    el.focus({ preventScroll: true });

    return () => {
      if (activeContextMenuCloser === selfCloserRef.current) {
        activeContextMenuCloser = null;
      }
      if (supportsPopover) {
        try {
          if (el.matches(":popover-open")) {
            (el as HTMLElement & { hidePopover: () => void }).hidePopover();
          }
        } catch {}
      }
    };
  }, [menu]);

  useEffect(() => {
    if (!menu) return;
    const onPointerDown = (e: PointerEvent) => {
      if (menuRef.current && !menuRef.current.contains(e.target as Node)) {
        onCloseRef.current();
      }
    };
    const onContextMenu = (e: MouseEvent) => {
      if (menuRef.current && !menuRef.current.contains(e.target as Node)) {
        onCloseRef.current();
      }
    };
    const onScroll = () => onCloseRef.current();
    const onResize = () => onCloseRef.current();
    const onBlur = () => onCloseRef.current();
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault();
        e.stopPropagation();
        onCloseRef.current();
      }
    };
    window.addEventListener("pointerdown", onPointerDown, true);
    window.addEventListener("contextmenu", onContextMenu, true);
    window.addEventListener("scroll", onScroll, true);
    window.addEventListener("resize", onResize);
    window.addEventListener("blur", onBlur);
    window.addEventListener("keydown", onKeyDown, true);
    return () => {
      window.removeEventListener("pointerdown", onPointerDown, true);
      window.removeEventListener("contextmenu", onContextMenu, true);
      window.removeEventListener("scroll", onScroll, true);
      window.removeEventListener("resize", onResize);
      window.removeEventListener("blur", onBlur);
      window.removeEventListener("keydown", onKeyDown, true);
    };
  }, [menu]);

  if (!menu || menu.items.length === 0) return null;

  const moveFocus = (dir: 1 | -1) => {
    if (actionableIndices.length === 0) return;
    const curPos = actionableIndices.indexOf(activeIdx);
    const nextPos =
      curPos === -1
        ? dir === 1
          ? 0
          : actionableIndices.length - 1
        : (curPos + dir + actionableIndices.length) % actionableIndices.length;
    setActiveIdx(actionableIndices[nextPos]);
  };

  const onMenuKeyDown = (e: KeyboardEvent) => {
    if (e.key === "ArrowDown") {
      e.preventDefault();
      moveFocus(1);
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      moveFocus(-1);
    } else if (e.key === "Home" && actionableIndices.length > 0) {
      e.preventDefault();
      setActiveIdx(actionableIndices[0]);
    } else if (e.key === "End" && actionableIndices.length > 0) {
      e.preventDefault();
      setActiveIdx(actionableIndices[actionableIndices.length - 1]);
    } else if (e.key === "Enter" || e.key === " ") {
      if (activeIdx >= 0) {
        const it = menu.items[activeIdx];
        if (it && it.type !== "separator" && !it.disabled) {
          e.preventDefault();
          onClose();
          it.onSelect();
        }
      }
    }
  };

  const style = pos
    ? `left:${pos.left}px;top:${pos.top}px;`
    : `left:${menu.x}px;top:${menu.y}px;visibility:hidden;`;

  return (
    <div
      ref={menuRef}
      {...({ popover: "manual" } as Record<string, unknown>)}
      class="ui-ctx-menu"
      role="menu"
      tabIndex={-1}
      aria-label={menu.ariaLabel || "Context menu"}
      style={style}
      onKeyDown={onMenuKeyDown}
      onContextMenu={(e) => e.preventDefault()}
    >
      {menu.items.map((it, idx) => {
        if (it.type === "separator") {
          return <div key={it.key || `sep-${idx}`} class="ui-ctx-sep" role="separator" />;
        }
        const isActive = idx === activeIdx;
        return (
          <button
            key={it.key}
            type="button"
            role="menuitem"
            disabled={it.disabled}
            class={`ui-ctx-item ${it.danger ? "is-danger" : ""} ${isActive ? "is-active" : ""}`}
            onMouseEnter={() => {
              if (!it.disabled) setActiveIdx(idx);
            }}
            onClick={(e) => {
              e.stopPropagation();
              if (it.disabled) return;
              onClose();
              it.onSelect();
            }}
          >
            {it.icon && <Icon n={it.icon} s={14} />}
            <span class="ui-ctx-label">{it.label}</span>
            {it.shortcut && <span class="ui-ctx-kbd">{it.shortcut}</span>}
          </button>
        );
      })}
    </div>
  );
}
