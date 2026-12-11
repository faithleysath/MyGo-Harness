import { API_BASE, ApiError, apiFetch, entryRawPath, errorMessage, getToken, makeIdempotencyKey, type ApiFetchOptions } from "./api.ts";
import type { VfsEntryInfo } from "./types.ts";
import { applyEditorInput, editorText } from "./documentText.ts";

export type DocumentEntry = VfsEntryInfo & { entry_id: string };
export interface CommandReceipt {
  entry_id: string;
  command_id: string;
  new_revision: string;
  commit_cursor: number;
  directory_id?: string;
}
interface SaveCommand {
  id: string;
  seq: number;
  path: string;
  mime: string;
  parents: string[];
  content: string;
}
export interface MergeOverlap {
  base_revision: string;
  heads: string[];
  left: { start: number; end: number; replacement: string[] };
  right: { start: number; end: number; replacement: string[] };
}

export function documentScope(): string { return location.origin + API_BASE; }
const savers = new Map<string, DocumentSaver>();
const keyFor = (scope: string, id: string) => `mygo:document:${scope}:${id}`;
const sameHeads = (a: string[], b: string[]) => a.length === b.length && a.every(id => b.includes(id));
function canWriteHeads(heads: string[], parents: string[]): boolean {
  if (parents.length === 1) return sameHeads(heads, parents);
  return parents.length >= 2 && parents.length <= 64 && new Set(parents).size === parents.length && parents.every(id => heads.includes(id));
}
function isReceipt(value: unknown): value is CommandReceipt {
  const r = value as Partial<CommandReceipt> | null;
  return !!r && typeof r.entry_id === "string" && typeof r.command_id === "string" &&
    typeof r.new_revision === "string" && Number.isSafeInteger(r.commit_cursor) && r.commit_cursor! >= 0;
}

// HTTP results and workspace SSE share this entry point. The stream's cursors are
// comparable only on the daemon which issued them.
export function applyDocumentWorkspaceEvent(name: string, data: unknown, scope = documentScope()): void {
  if (name === "command.committed" && isReceipt(data)) {
    savers.get(keyFor(scope, data.entry_id))?.acceptReceipt(data);
  } else if (name === "workspace.changed") {
    const change = data as { entry_ids?: string[]; commit_cursor?: number } | null;
    for (const id of change?.entry_ids ?? []) {
      savers.get(keyFor(scope, id))?.invalidate(change?.commit_cursor);
    }
  } else if (name === "resync" || name === "ready") {
    const cursor = (data as { commit_cursor?: number } | null)?.commit_cursor;
    for (const doc of savers.values()) if (doc.scope === scope) doc.invalidate(cursor, true);
  }
}

let listening = false;
export function getDocumentSaver(id: string, scope = documentScope()): DocumentSaver {
  if (!listening && typeof window !== "undefined") {
    listening = true;
    window.addEventListener("mygo:workspace", event => {
      const detail = (event as CustomEvent<{name: string; data: unknown}>).detail;
      if (detail) applyDocumentWorkspaceEvent(detail.name, detail.data);
    });
    window.addEventListener("pagehide", () => { for (const doc of savers.values()) doc.persist(); });
  }
  const key = keyFor(scope, id);
  let doc = savers.get(key);
  if (!doc) {
    doc = new DocumentSaver(id, scope, key);
    savers.set(key, doc);
  }
  return doc;
}

export class DocumentSaver {
  readonly id: string;
  readonly scope: string;
  private readonly key: string;
  private listeners = new Set<() => void>();
  private load: AbortController | null = null;
  private loadCursor = -1;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private storageTimer: ReturnType<typeof setTimeout> | null = null;
  private pending: SaveCommand | null = null;
  private flight: SaveCommand | null = null;
  private transport: AbortController | null = null;
  private cursor = -1;
  private changeCursor = -1;
  private queriedCursor = -1;
  private verifyReceipt = false;
  private composing = false;
  private stored = false;
  entry: DocumentEntry | null = null;
  baseRevision = "";
  baseText: string | null = null;
  text = "";
  editSeq = 0;
  ackSeq = 0;
  loading = true;
  merging = false;
  readError = "";
  saveError = "";
  storageFailed = false;
  overlap: MergeOverlap | null = null;

  constructor(id: string, scope: string, key: string) {
    this.id = id;
    this.scope = scope;
    this.key = key;
    try {
      const raw = sessionStorage.getItem(key);
      if (!raw) return;
      const draft = JSON.parse(raw);
      if (typeof draft.base !== "string" || typeof draft.text !== "string") return;
      this.baseRevision = draft.base;
      this.text = draft.text;
      this.editSeq = 1;
      this.stored = true;
      const cmd = draft.command as SaveCommand | undefined;
      if (cmd && typeof cmd.id === "string" && typeof cmd.path === "string" && typeof cmd.mime === "string" &&
          Array.isArray(cmd.parents) && cmd.parents.length && cmd.parents.every(p => typeof p === "string")) {
        const content = typeof cmd.content === "string" ? cmd.content : this.text;
        this.pending = { ...cmd, content, seq: 1 };
        this.verifyReceipt = true;
        if (this.text !== content) this.editSeq++;
      }
    } catch { /* Storage is optional. The live controller retains its draft. */ }
  }

  get dirty(): boolean { return this.editSeq !== this.ackSeq || !!this.pending; }
  get saving(): boolean { return !!this.flight; }
  get awaitingReceipt(): boolean { return !!this.pending && !this.flight; }
  get conflict(): boolean {
    const heads = this.entry?.heads;
    return !!heads && (heads.length > 1 || (!!this.baseRevision && heads[0] !== this.baseRevision));
  }
  get savedSource(): boolean { return this.baseText !== null && this.baseText === this.text && !this.pending; }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    if (this.listeners.size === 1) void this.refresh();
    return () => {
      this.listeners.delete(listener);
      if (this.listeners.size) return;
      this.load?.abort();
      this.finishComposition();
      this.persist();
      this.releaseIfClean();
    };
  };

  private notify(): void { for (const listener of this.listeners) listener(); }
  private releaseIfClean(): void {
    if (!this.listeners.size && !this.flight && !this.merging && !this.dirty && savers.get(this.key) === this) {
      savers.delete(this.key);
    }
  }

  persist(): void {
    if (this.storageTimer !== null) clearTimeout(this.storageTimer);
    this.storageTimer = null;
    try {
      if (this.dirty) {
        const cmd = this.pending;
        sessionStorage.setItem(this.key, JSON.stringify({ base: this.baseRevision, text: this.text,
          command: cmd ? { ...cmd, content: cmd.content === this.text ? undefined : cmd.content } : undefined }));
        this.stored = true;
      } else if (this.stored) {
        sessionStorage.removeItem(this.key);
        this.stored = false;
      }
      this.storageFailed = false;
    } catch { this.storageFailed = this.dirty; }
  }

  private requireScope(): void {
    if (this.scope !== documentScope()) throw new Error("Reopen the original node to access this document");
  }
  async request<T>(path: string, options: ApiFetchOptions = {}): Promise<T> {
    this.requireScope();
    return apiFetch<T>(this.scope + path, { ...options, scope: "host" });
  }
  get entryPath(): string { return `/entries/${encodeURIComponent(this.id)}`; }
  async readRevision(revision: string, signal?: AbortSignal): Promise<string> {
    this.requireScope();
    const headers = new Headers();
    const token = getToken();
    if (token) headers.set("Authorization", `Bearer ${token}`);
    const response = await fetch(this.scope + entryRawPath(this.id, revision), { headers, signal });
    if (!response.ok) {
      const body = await response.json().catch(() => null);
      throw new ApiError(body?.error || `HTTP ${response.status}`, response.status);
    }
    // Response.text() consumes a leading BOM and replaces invalid UTF-8.
    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(await response.arrayBuffer());
  }

  invalidate(cursor?: number, force = false): void {
    if (cursor !== undefined) this.changeCursor = Math.max(this.changeCursor, cursor);
    if (force && this.pending) this.verifyReceipt = true;
    if (!force && cursor !== undefined && (cursor <= this.queriedCursor || (this.load && cursor <= this.loadCursor))) return;
    if (this.listeners.size || this.timer !== null) void this.refresh(cursor);
  }

  async refresh(cursor?: number): Promise<void> {
    this.load?.abort();
    const load = new AbortController();
    this.load = load;
    this.loadCursor = cursor ?? -1;
    this.loading = true;
    this.readError = "";
    this.notify();
    try {
      const entry = await this.request<DocumentEntry>(this.entryPath, { signal: load.signal });
      if (load.signal.aborted) return;
      if (entry.entry_id !== this.id || entry.entry_type !== "file" || !entry.heads.length) {
        throw new Error("Document has no readable file revision");
      }
      const keepBase = this.dirty || entry.heads.includes(this.baseRevision) || (entry.heads_truncated && this.baseText !== null);
      const revision = (keepBase && this.baseRevision) || entry.heads[0];
      // A restored draft may outlive the availability of its old base. Keep the
      // current heads available for a manual comparison against the saved draft.
      let source = revision === this.baseRevision ? this.baseText : null;
      if (source === null) {
        try { source = await this.readRevision(revision, load.signal); }
        catch (error) {
          if (load.signal.aborted) return;
          if (!this.dirty || entry.heads.includes(revision)) throw error;
          this.entry = entry;
          return;
        }
      }
      if (load.signal.aborted) return;
      this.entry = entry;
      if (!this.dirty) {
        this.baseRevision = revision;
        this.baseText = this.text = source;
      } else if (revision === this.baseRevision) {
        this.baseText = source;
        if (!this.pending && this.text === source) this.ackSeq = this.editSeq;
      }
      if (this.overlap && !canWriteHeads(entry.heads, this.overlap.heads)) this.overlap = null;
      if (!this.dirty && !this.conflict) this.saveError = "";
      if (cursor !== undefined) this.queriedCursor = Math.max(this.queriedCursor, cursor);
    } catch (error) {
      if (!load.signal.aborted) this.readError = errorMessage(error);
    } finally {
      if (this.load === load) {
        this.load = null;
        this.loading = false;
        this.notify();
      }
    }
  }

  startComposition(): void { this.composing = true; this.clearTimer(); }
  finishComposition(): void {
    if (!this.composing) return;
    this.composing = false;
    this.schedule();
  }
  input(next: string, caret?: number): void {
    const source = this.baseText !== null && (this.baseText.includes("\r") || this.baseText.startsWith("\ufeff")) &&
      editorText(this.baseText) === next ? this.baseText : applyEditorInput(this.text, next, caret);
    this.edit(source);
  }
  edit(source: string): void {
    if (source === this.text) return;
    this.text = source;
    this.editSeq++;
    if (!this.pending && source === this.baseText) this.ackSeq = this.editSeq;
    if (this.storageTimer !== null) clearTimeout(this.storageTimer);
    this.storageTimer = setTimeout(() => { this.persist(); this.notify(); }, 180);
    this.schedule();
    this.notify();
  }
  private clearTimer(): void {
    if (this.timer !== null) clearTimeout(this.timer);
    this.timer = null;
  }
  private schedule(): void {
    this.clearTimer();
    if (this.composing || !this.dirty || this.conflict || this.flight || this.pending || this.merging ||
        this.readError || this.saveError || !this.entry) return;
    this.timer = setTimeout(() => { this.timer = null; void this.save(); }, 700);
  }

  async save(reviewedHeads?: string[]): Promise<void> {
    this.clearTimer();
    if (this.flight || this.merging || this.composing) return;
    let command = this.pending;
    if (!command) {
      if (!this.entry || !this.baseRevision || this.readError || (!this.dirty && !reviewedHeads)) return;
      if (reviewedHeads ? !canWriteHeads(this.entry.heads, reviewedHeads) : this.conflict) return;
      command = { id: makeIdempotencyKey(), seq: this.editSeq, path: this.entry.path, mime: this.entry.mime_type,
        parents: reviewedHeads ? [...reviewedHeads] : [this.baseRevision], content: this.text };
      this.pending = command;
      this.verifyReceipt = false;
    } else {
      this.verifyReceipt = true;
    }
    this.flight = command;
    const transport = new AbortController();
    this.transport = transport;
    const timeout = setTimeout(() => transport.abort(), 90_000);
    this.saveError = "";
    this.persist();
    this.notify();
    try {
      const receipt = await this.request<CommandReceipt>("/vfs/file", { method: "PUT", signal: transport.signal,
        body: { entry_id: this.id, path: command.path, mime_type: command.mime, content: command.content,
          command_id: command.id, ...(command.parents.length === 1 ? {base_revision: command.parents[0]} : {parent_ids: command.parents}) } });
      if (!isReceipt(receipt) || receipt.entry_id !== this.id || receipt.command_id !== command.id) {
        throw new Error("Missing document commit receipt");
      }
      applyDocumentWorkspaceEvent("command.committed", receipt, this.scope);
    } catch (error) {
      if (this.pending === command) {
        this.saveError = errorMessage(error);
        if (error instanceof ApiError && error.status >= 400 && error.status < 500 && error.status !== 408 && error.status !== 429) {
          this.pending = null;
          if (error.status === 409) await this.refresh();
        } else {
          this.verifyReceipt = true;
        }
      }
    } finally {
      clearTimeout(timeout);
      if (this.flight === command) {
        this.flight = null;
        this.transport = null;
      }
      this.persist();
      // A later real edit may have accumulated while its predecessor was in flight.
      if (!this.pending && this.ackSeq >= command.seq && this.editSeq > this.ackSeq) this.schedule();
      this.notify();
      this.releaseIfClean();
    }
  }

  acceptReceipt(receipt: CommandReceipt): void {
    const own = this.pending?.id === receipt.command_id ? this.pending : null;
    const newer = receipt.commit_cursor > this.cursor;
    if (!own && !newer) return;
    this.cursor = Math.max(this.cursor, receipt.commit_cursor);
    if (!own) { this.invalidate(receipt.commit_cursor); return; }
    this.load?.abort();
    this.pending = null;
    // An SSE receipt proves the transaction finished even if the HTTP body stalls.
    this.transport?.abort();
    this.baseRevision = receipt.new_revision;
    this.baseText = own.content;
    this.ackSeq = this.text === own.content ? this.editSeq : own.seq;
    this.saveError = "";
    this.overlap = null;
    const heads = this.entry?.heads ?? [];
    if (this.entry && own.parents.length === 1 && newer && !this.verifyReceipt && receipt.commit_cursor >= this.changeCursor &&
        (sameHeads(heads, own.parents) || sameHeads(heads, [receipt.new_revision]))) {
      this.entry = { ...this.entry, revision_id: receipt.new_revision, heads: [receipt.new_revision], heads_truncated: false };
    } else {
      // A merge may leave unseen siblings. A delayed receipt may also precede a newer commit.
      void this.refresh().then(() => {
        if (!this.flight && this.editSeq > this.ackSeq) this.schedule();
      });
    }
    this.persist();
    this.notify();
    if (!this.flight && this.editSeq > this.ackSeq) this.schedule();
    this.releaseIfClean();
  }

  adoptHead(revision: string, source: string): void {
    if (this.pending || this.merging || !this.entry || !sameHeads(this.entry.heads, [revision])) return;
    this.clearTimer();
    this.baseRevision = revision;
    this.baseText = this.text = source;
    this.ackSeq = this.editSeq;
    this.saveError = "";
    this.persist();
    this.notify();
  }

  async mergeServerHeads(heads: string[], allowConflicts = false): Promise<void> {
    if (this.pending || this.flight || this.merging || heads.length !== 2 || !this.entry || !canWriteHeads(this.entry.heads, heads)) return;
    this.merging = true;
    this.saveError = "";
    this.notify();
    try {
      await this.request<DocumentEntry>(`${this.entryPath}/merge`, { method: "POST", body: { parent_ids: heads, allow_conflicts: allowConflicts } });
      this.overlap = null;
    } catch (error) {
      this.saveError = errorMessage(error);
      if (error instanceof ApiError && error.status === 409) {
        const details = error.data as MergeOverlap | undefined;
        if (details?.base_revision && details.heads && sameHeads(details.heads, heads) && details.left && details.right) {
          this.overlap = details;
        }
      }
    } finally {
      await this.refresh();
      this.merging = false;
      this.notify();
      this.releaseIfClean();
    }
  }
}
