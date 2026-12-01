import { useEffect, useId, useLayoutEffect, useRef, useState } from "preact/hooks";
import { useI18n } from "./i18n.ts";
import type { Msg } from "./i18n.ts";
import { Icon } from "./Icons.tsx";

export interface PriceRates {
  input?: string | null;
  output?: string | null;
  cache_read?: string | null;
  cache_write?: string | null;
}

export interface PriceTier {
  up_to_input_tokens?: number | null;
  rates: PriceRates;
}

export interface PricePeriod {
  weekdays: number[];
  start_minute: number;
  end_minute: number;
  exclude_holidays?: boolean;
  tiers: PriceTier[];
}

interface Calendar {
  covered_years?: number[] | null;
  holiday_dates?: string[] | null;
}

export interface PriceVersion extends Calendar {
  effective_from: number | string;
  default_tiers: PriceTier[];
  periods?: PricePeriod[];
}

export interface PriceBook extends Calendar {
  timezone: string;
  versions: PriceVersion[];
}

type DraftCalendar = Omit<Calendar, "covered_years"> & { covered_years?: string[] | null };
type DraftTier = Omit<PriceTier, "up_to_input_tokens"> & { up_to_input_tokens?: string | null };
type DraftPeriod = Omit<PricePeriod, "start_minute" | "end_minute" | "tiers"> & {
  start_minute: string;
  end_minute: string;
  tiers: DraftTier[];
};
type DraftVersion = Omit<PriceVersion, "covered_years" | "default_tiers" | "periods"> & DraftCalendar & {
  default_tiers: DraftTier[];
  periods?: DraftPeriod[];
};
type DraftBook = Omit<PriceBook, "covered_years" | "versions"> & DraftCalendar & { versions: DraftVersion[] };
type Errors = Record<string, Msg>;
type RateKey = keyof PriceRates;

type T = (message: Msg) => string;
const rateKeys: RateKey[] = ["input", "output", "cache_read", "cache_write"];
const rateLabels: Record<RateKey, Msg> = {
  input: "Input", output: "Output", cache_read: "Cache Read", cache_write: "Cache Write",
};
const weekdays: Msg[] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

function emptyTier(): DraftTier {
  return { up_to_input_tokens: null, rates: { input: null, output: null, cache_read: null, cache_write: null } };
}

function emptyBook(): DraftBook {
  return { timezone: "UTC", versions: [{ effective_from: 0, default_tiers: [emptyTier()], periods: [] }] };
}

function formatMinute(minute: number): string {
  return `${String(Math.floor(minute / 60)).padStart(2, "0")}:${String(minute % 60).padStart(2, "0")}`;
}

function parseMinute(value: string): number | null {
  const match = /^(\d{2}):(\d{2})$/.exec(value);
  if (!match) return null;
  const hour = Number(match[1]);
  const minute = Number(match[2]);
  return hour <= 24 && minute < 60 && (hour < 24 || minute === 0) ? hour * 60 + minute : null;
}

function toDraft(book: PriceBook): DraftBook {
  const calendar = (value: Calendar): DraftCalendar => ({
    ...(value.covered_years === undefined ? {} : { covered_years: value.covered_years?.map(String) ?? null }),
    ...(value.holiday_dates === undefined ? {} : { holiday_dates: value.holiday_dates?.slice() ?? null }),
  });
  const tier = (value: PriceTier): DraftTier => ({
    ...value,
    ...(value.up_to_input_tokens == null ? {} : { up_to_input_tokens: String(value.up_to_input_tokens) }),
    rates: { ...value.rates },
  }) as DraftTier;
  return {
    ...book,
    ...calendar(book),
    versions: book.versions.map((version) => ({
      ...version,
      ...calendar(version),
      default_tiers: version.default_tiers.map(tier),
      ...(version.periods === undefined ? {} : { periods: version.periods.map((period) => ({
        ...period,
        weekdays: period.weekdays.slice(),
        start_minute: formatMinute(period.start_minute),
        end_minute: formatMinute(period.end_minute),
        tiers: period.tiers.map(tier),
      })) }),
    })),
  } as DraftBook;
}

function toBook(draft: DraftBook): PriceBook {
  const calendar = (value: DraftCalendar): Calendar => ({
    ...(value.covered_years === undefined ? {} : { covered_years: value.covered_years?.map(Number) ?? null }),
    ...(value.holiday_dates === undefined ? {} : { holiday_dates: value.holiday_dates?.slice() ?? null }),
  });
  const tier = (value: DraftTier): PriceTier => ({
    ...value,
    ...(value.up_to_input_tokens == null ? {} : { up_to_input_tokens: value.up_to_input_tokens === "" ? null : Number(value.up_to_input_tokens) }),
    rates: { ...value.rates },
  }) as PriceTier;
  return {
    ...draft,
    ...calendar(draft),
    versions: draft.versions.map((version) => ({
      ...version,
      ...calendar(version),
      effective_from: typeof version.effective_from === "string" && /^-?\d+$/.test(version.effective_from)
        ? Number(version.effective_from) : version.effective_from,
      default_tiers: version.default_tiers.map(tier),
      ...(version.periods === undefined ? {} : { periods: version.periods.map((period) => ({
        ...period,
        weekdays: period.weekdays.slice(),
        start_minute: parseMinute(period.start_minute)!,
        end_minute: parseMinute(period.end_minute)!,
        tiers: period.tiers.map(tier),
      })) }),
    })),
  } as PriceBook;
}

function daysInMonth(year: number, month: number): number {
  if (month === 2) return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0) ? 29 : 28;
  return [4, 6, 9, 11].includes(month) ? 30 : 31;
}

function dateYear(value: string): number | null {
  const match = /^(\d{4}|-\d{4,6}|\+\d{5,6})-(\d{2})-(\d{2})$/.exec(value);
  if (!match) return null;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const canonicalYear = year < 0 ? `-${String(-year).padStart(4, "0")}` : year > 9999 ? `+${year}` : String(year).padStart(4, "0");
  return canonicalYear === match[1] && year >= -262143 && year <= 262142 && month >= 1 && month <= 12 && day >= 1 && day <= daysInMonth(year, month) ? year : null;
}

// Compare instants at nanosecond precision, as the server does; Date.parse loses sub-millisecond digits.
function instant(value: number | string): bigint | null {
  if (typeof value === "number" || /^-?\d+$/.test(value)) {
    const millis = Number(value);
    if (!Number.isSafeInteger(millis)) return null;
    const year = new Date(millis).getUTCFullYear();
    if (!Number.isFinite(year) || year < -262143 || year > 262142) return null;
    let seconds = BigInt(millis) / 1000n;
    let remainder = BigInt(millis) % 1000n;
    if (remainder < 0n) { seconds -= 1n; remainder += 1000n; }
    return seconds * 2_000_000_000n + remainder * 1_000_000n;
  }
  const match = /^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?([Zz]|[+-]\d{2}:\d{2})$/.exec(value);
  if (!match || dateYear(`${match[1]}-${match[2]}-${match[3]}`) === null) return null;
  const hour = Number(match[4]), minute = Number(match[5]), second = Number(match[6]);
  const zone = match[8];
  const zoneHour = zone.length === 1 ? 0 : Number(zone.slice(1, 3));
  const zoneMinute = zone.length === 1 ? 0 : Number(zone.slice(4, 6));
  if (hour > 23 || minute > 59 || second > 60 || zoneHour > 23 || zoneMinute > 59) return null;
  const date = new Date(0);
  date.setUTCFullYear(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  date.setUTCHours(hour, minute, Math.min(second, 59), 0);
  const offset = (zoneHour * 60 + zoneMinute) * (zone[0] === "-" ? -1 : 1);
  const millis = date.getTime() - offset * 60_000;
  const fraction = BigInt((match[7] || "").slice(0, 9).padEnd(9, "0"));
  // Chrono keeps a leap second distinct from the following second.
  return BigInt(millis / 1000) * 2_000_000_000n + (second === 60 ? 1_000_000_000n : 0n) + fraction;
}

function validate(draft: DraftBook): Errors {
  const errors: Errors = {};
  const calendar = (value: DraftCalendar, path: string) => {
    const years = new Set<number>();
    for (const [i, text] of (value.covered_years || []).entries()) {
      const year = Number(text);
      if (!/^-?\d+$/.test(text) || !Number.isInteger(year) || year < -2147483648 || year > 2147483647) errors[`${path}.years.${i}`] = "Enter a valid 32-bit year.";
      else if (years.has(year)) errors[`${path}.years.${i}`] = "Years must be unique.";
      else years.add(year);
    }
    const dates = new Set<string>();
    for (const [i, text] of (value.holiday_dates || []).entries()) {
      const year = dateYear(text);
      if (year === null || !years.has(year)) errors[`${path}.dates.${i}`] = "Enter a valid date in a covered year.";
      else if (dates.has(text)) errors[`${path}.dates.${i}`] = "Holiday dates must be unique.";
      else dates.add(text);
    }
  };
  const tiers = (values: DraftTier[], path: string) => {
    let previous = -1;
    for (const [i, tier] of values.entries()) {
      const limit = tier.up_to_input_tokens;
      const key = `${path}.${i}.limit`;
      if (limit == null || limit === "") {
        if (i !== values.length - 1) errors[key] = "Tier limits must increase and the final tier must be unlimited.";
      } else if (!/^\d+$/.test(limit) || !Number.isSafeInteger(Number(limit))) {
        errors[key] = "Enter a nonnegative whole number within the safe integer range.";
      } else if (i === values.length - 1 || Number(limit) <= previous) {
        errors[key] = "Tier limits must increase and the final tier must be unlimited.";
      } else previous = Number(limit);
      for (const rate of rateKeys) {
        const text = tier.rates[rate];
        if (text != null && !/^\d+(?:\.\d+)?$/.test(text)) errors[`${path}.${i}.rates.${rate}`] = "Enter a nonnegative decimal, such as 0 or 1.25.";
      }
    }
  };
  calendar(draft, "book");
  const starts = new Set<string>();
  draft.versions.forEach((version, i) => {
    const path = `versions.${i}`;
    const at = instant(version.effective_from);
    if (at === null) errors[`${path}.effective_from`] = "Enter a valid timestamp with timezone or Unix milliseconds.";
    else if (starts.has(String(at))) errors[`${path}.effective_from`] = "Each version must start at a different time.";
    else starts.add(String(at));
    calendar(version, path);
    tiers(version.default_tiers, `${path}.default_tiers`);
    const intervals: { day: number; start: number; end: number; index: number }[] = [];
    (version.periods || []).forEach((period, j) => {
      const pp = `${path}.periods.${j}`;
      if (!period.weekdays.length || period.weekdays.some((day) => !Number.isInteger(day) || day < 1 || day > 7) || new Set(period.weekdays).size !== period.weekdays.length) errors[`${pp}.weekdays`] = "Select at least one weekday.";
      const start = parseMinute(period.start_minute), end = parseMinute(period.end_minute);
      if (start === null) errors[`${pp}.start_minute`] = "Enter a UTC time from 00:00 to 24:00.";
      if (end === null) errors[`${pp}.end_minute`] = "Enter a UTC time from 00:00 to 24:00.";
      if (start !== null && end !== null) {
        if (start >= end) errors[`${pp}.end_minute`] = "The end time must be later than the start time.";
        else for (const day of period.weekdays) intervals.push({ day, start, end, index: j });
      }
      tiers(period.tiers, `${pp}.tiers`);
    });
    intervals.sort((a, b) => a.day - b.day || a.start - b.start || a.end - b.end);
    for (let j = 1; j < intervals.length; j++) {
      const a = intervals[j - 1], b = intervals[j];
      if (a.day === b.day && a.end > b.start) {
        errors[`${path}.periods.${a.index}.start_minute`] = "Periods cannot overlap on the same weekday.";
        errors[`${path}.periods.${b.index}.start_minute`] = "Periods cannot overlap on the same weekday.";
      }
    }
  });
  return errors;
}

function applyValidity(root: HTMLElement | null, errors: Errors, t: T): void {
  root?.querySelectorAll<HTMLInputElement>("input[data-price-field]").forEach((input) => {
    const error = errors[input.dataset.priceField || ""];
    input.setCustomValidity(error ? t(error) : "");
  });
}

interface FieldProps {
  label: string;
  path: string;
  value: string;
  errors: Errors;
  t: T;
  onInput: (value: string) => void;
  placeholder?: string;
  inputMode?: "decimal" | "numeric" | "text";
}

function Field({ label, path, value, errors, t, onInput, placeholder, inputMode }: FieldProps) {
  const id = useId();
  const error = errors[path];
  return <label class="field">
    <span>{label}</span>
    <input value={value} placeholder={placeholder} inputMode={inputMode} data-price-field={path}
      aria-invalid={!!error} aria-describedby={error ? id : undefined}
      onInput={(event) => onInput(event.currentTarget.value)} />
    {error && <small id={id} class="err-text">{t(error)}</small>}
  </label>;
}

interface EditorContext {
  errors: Errors;
  t: T;
  update: (edit: (book: DraftBook) => void, clearIfEmpty?: boolean) => void;
}

function RateFields({ tier, path, context, change }: { tier: DraftTier; path: string; context: EditorContext; change: (book: DraftBook, key: RateKey, value: string) => void }) {
  return <div class="grid-2">{rateKeys.map((key) => <Field key={key} label={context.t(rateLabels[key])} path={`${path}.rates.${key}`}
    value={tier.rates[key] ?? ""} errors={context.errors} t={context.t} inputMode="decimal"
    onInput={(value) => context.update((book) => change(book, key, value))} />)}</div>;
}

function TierList({ tiers, path, context, select }: { tiers: DraftTier[]; path: string; context: EditorContext; select: (book: DraftBook) => DraftTier[] }) {
  const { t, errors, update } = context;
  return <div class="tab-stack">
    {tiers.map((tier, i) => <div key={i} class="pricing-tier-row">
      <div class="row gap-1" style="flex-wrap:wrap;justify-content:space-between">
        <strong class="small">{t("Tier")} {i + 1}</strong>
        <div class="row gap-1">
          <button type="button" class="btn-ghost btn-xs" aria-label={`${t("Move tier up")} ${i + 1}`} disabled={i === 0 || i === tiers.length - 1}
            onClick={() => update((book) => { const list = select(book); [list[i - 1], list[i]] = [list[i], list[i - 1]]; })}>↑</button>
          <button type="button" class="btn-ghost btn-xs" aria-label={`${t("Move tier down")} ${i + 1}`} disabled={i >= tiers.length - 2}
            onClick={() => update((book) => { const list = select(book); [list[i], list[i + 1]] = [list[i + 1], list[i]]; })}>↓</button>
          <button type="button" class="btn-ghost btn-xs" disabled={tiers.length <= 1 || i === tiers.length - 1}
            onClick={() => update((book) => { select(book).splice(i, 1); })}>{t("Remove tier")}</button>
        </div>
      </div>
      <Field label={t("Input tokens up to")} path={`${path}.${i}.limit`} value={tier.up_to_input_tokens ?? ""}
        placeholder={i === tiers.length - 1 ? t("Unlimited (last tier)") : "200000"} errors={errors} t={t} inputMode="numeric"
        onInput={(value) => update((book) => { select(book)[i].up_to_input_tokens = value || null; })} />
      <RateFields tier={tier} path={`${path}.${i}`} context={context} change={(book, key, value) => { select(book)[i].rates[key] = value || null; }} />
    </div>)}
    <div><button type="button" class="btn-ghost btn-xs" onClick={() => update((book) => {
      const list = select(book);
      list.splice(list.length - 1, 0, { ...emptyTier(), up_to_input_tokens: "" });
    })}>{t("Add tier")}</button></div>
  </div>;
}

function CalendarFields({ calendar, path, context, select }: { calendar: DraftCalendar; path: string; context: EditorContext; select: (book: DraftBook) => DraftCalendar }) {
  const { t, errors, update } = context;
  return <div class="tab-stack">
    <strong>{t("Holiday calendar")}</strong>
    <span class="muted small">{t("Covered years")}</span>
    {(calendar.covered_years || []).map((year, i) => <div key={i} class="row gap-1" style="align-items:flex-start">
      <div style="flex:1;min-width:0"><Field label={`${t("Year")} ${i + 1}`} path={`${path}.years.${i}`} value={year} errors={errors} t={t} inputMode="numeric"
        onInput={(value) => update((book) => { select(book).covered_years![i] = value; })} /></div>
      <button type="button" class="btn-ghost btn-xs" aria-label={`${t("Remove year")} ${i + 1}`} onClick={() => update((book) => { select(book).covered_years!.splice(i, 1); })}>{t("Remove")}</button>
    </div>)}
    <div><button type="button" class="btn-ghost btn-xs" onClick={() => update((book) => {
      const target = select(book);
      target.covered_years = [...(target.covered_years || []), ""];
    })}>{t("Add year")}</button></div>
    <span class="muted small">{t("Holiday dates")}</span>
    {(calendar.holiday_dates || []).map((date, i) => <div key={i} class="row gap-1" style="align-items:flex-start">
      <div style="flex:1;min-width:0"><Field label={`${t("Date")} ${i + 1}`} path={`${path}.dates.${i}`} value={date} placeholder="YYYY-MM-DD" errors={errors} t={t}
        onInput={(value) => update((book) => { select(book).holiday_dates![i] = value; })} /></div>
      <button type="button" class="btn-ghost btn-xs" aria-label={`${t("Remove date")} ${i + 1}`} onClick={() => update((book) => { select(book).holiday_dates!.splice(i, 1); })}>{t("Remove")}</button>
    </div>)}
    <div><button type="button" class="btn-ghost btn-xs" onClick={() => update((book) => {
      const target = select(book);
      target.holiday_dates = [...(target.holiday_dates || []), ""];
    })}>{t("Add date")}</button></div>
  </div>;
}

function PeriodFields({ period, versionIndex, periodIndex, context }: { period: DraftPeriod; versionIndex: number; periodIndex: number; context: EditorContext }) {
  const { t, errors, update } = context;
  const path = `versions.${versionIndex}.periods.${periodIndex}`;
  const select = (book: DraftBook) => book.versions[versionIndex].periods![periodIndex];
  const errorId = useId();
  return <div class="pricing-sub">
    <div class="row gap-1" style="justify-content:space-between;flex-wrap:wrap">
      <strong class="small">{t("Period")} {periodIndex + 1}</strong>
      <button type="button" class="btn-ghost btn-xs" onClick={() => update((book) => { book.versions[versionIndex].periods!.splice(periodIndex, 1); })}>{t("Remove period")}</button>
    </div>
    <fieldset style="border:0;padding:0;margin:0;min-width:0">
      <legend class="small muted">{t("Weekdays")}</legend>
      <div class="row gap-2" style="flex-wrap:wrap">{weekdays.map((name, index) => <label key={name} class="check-row">
        <input type="checkbox" checked={period.weekdays.includes(index + 1)} data-price-field={index === 0 ? `${path}.weekdays` : undefined}
          aria-invalid={!!errors[`${path}.weekdays`]} aria-describedby={errors[`${path}.weekdays`] ? errorId : undefined}
          onChange={(event) => update((book) => {
            const target = select(book);
            target.weekdays = event.currentTarget.checked ? [...target.weekdays, index + 1].sort((a, b) => a - b) : target.weekdays.filter((day) => day !== index + 1);
          })} />{t(name)}
      </label>)}</div>
      {errors[`${path}.weekdays`] && <small id={errorId} class="err-text">{t(errors[`${path}.weekdays`])}</small>}
    </fieldset>
    <div class="grid-2">
      <Field label={t("Start (UTC)")} path={`${path}.start_minute`} value={period.start_minute} placeholder="00:00" errors={errors} t={t}
        onInput={(value) => update((book) => { select(book).start_minute = value; })} />
      <Field label={t("End (UTC)")} path={`${path}.end_minute`} value={period.end_minute} placeholder="24:00" errors={errors} t={t}
        onInput={(value) => update((book) => { select(book).end_minute = value; })} />
    </div>
    <label class="check-row"><input type="checkbox" checked={!!period.exclude_holidays} onChange={(event) => update((book) => { select(book).exclude_holidays = event.currentTarget.checked; })} />{t("Exclude holidays")}</label>
    {period.exclude_holidays && <span class="muted small">{t("Add covered years to a holiday calendar to price these periods.")}</span>}
    <TierList tiers={period.tiers} path={`${path}.tiers`} context={context} select={(book) => select(book).tiers} />
  </div>;
}

export function PricingEditor({ value, onChange }: { value: PriceBook | null; onChange: (value: PriceBook | null) => void }) {
  const { t } = useI18n();
  const [draft, setDraft] = useState<DraftBook>(() => value ? toDraft(value) : emptyBook());
  const draftRef = useRef(draft);
  const root = useRef<HTMLDivElement>(null);
  const lastSent = useRef(JSON.stringify(value));
  const errors = validate(draft);

  useLayoutEffect(() => {
    const signature = JSON.stringify(value);
    if (signature !== lastSent.current) {
      lastSent.current = signature;
      const next = value ? toDraft(value) : emptyBook();
      draftRef.current = next;
      setDraft(next);
      applyValidity(root.current, validate(next), t);
    }
  }, [value]);

  useLayoutEffect(() => { applyValidity(root.current, errors, t); });
  useEffect(() => {
    const node = root.current;
    if (!node) return;
    const reveal = (event: Event) => {
      let element = (event.target as HTMLElement).parentElement;
      while (element && element !== node) {
        if (element instanceof HTMLDetailsElement) element.open = true;
        element = element.parentElement;
      }
    };
    node.addEventListener("invalid", reveal, true);
    return () => node.removeEventListener("invalid", reveal, true);
  }, []);

  const update = (edit: (book: DraftBook) => void, clearIfEmpty = false) => {
    const next = structuredClone(draftRef.current);
    edit(next);
    draftRef.current = next;
    setDraft(next);
    const nextErrors = validate(next);
    applyValidity(root.current, nextErrors, t);
    if (Object.keys(nextErrors).length) return;
    const version = next.versions[0];
    const noRates = rateKeys.every((key) => !version.default_tiers[0].rates[key]);
    const simple = next.versions.length === 1 && version.default_tiers.length === 1 &&
      version.default_tiers[0].up_to_input_tokens == null && !(version.periods?.length) &&
      !next.covered_years?.length && !next.holiday_dates?.length &&
      version.covered_years == null && version.holiday_dates == null && Number(version.effective_from) === 0;
    const result = clearIfEmpty && simple && noRates ? null : toBook(next);
    lastSent.current = JSON.stringify(result);
    onChange(result);
  };
  const context: EditorContext = { errors, t, update };
  const firstVersion = draft.versions[0];
  const basic = firstVersion.default_tiers[0];
  const advanced = draft.versions.length > 1 || firstVersion.default_tiers.length > 1 ||
    !!firstVersion.periods?.length || firstVersion.covered_years != null || firstVersion.holiday_dates != null ||
    draft.covered_years != null || draft.holiday_dates != null || Number(firstVersion.effective_from) !== 0;

  return <div ref={root} style="display:flex;flex-direction:column;gap:10px;min-width:0">
    <div class="row gap-1" style="justify-content:space-between;flex-wrap:wrap">
      <strong>{t("Pricing (USD per 1M tokens)")}</strong>
      <button type="button" class="btn-ghost btn-xs" onClick={() => {
        const next = emptyBook();
        draftRef.current = next;
        setDraft(next);
        applyValidity(root.current, {}, t);
        lastSent.current = "null";
        onChange(null);
      }}>{t("Clear pricing")}</button>
    </div>
    <span class="muted small">{t("Leave a price blank if it is unknown.")}</span>
    {advanced && <span class="muted small">{t("Editing version 1, default tier 1.")}</span>}
    <div class="grid-2">{rateKeys.map((key) => <Field key={key} label={t(rateLabels[key])} path={`versions.0.default_tiers.0.rates.${key}`}
      value={basic.rates[key] ?? ""} errors={errors} t={t} inputMode="decimal"
      onInput={(text) => update((book) => { book.versions[0].default_tiers[0].rates[key] = text || null; }, true)} />)}</div>
    <details class="pricing-details">
      <summary>
        <Icon n="chevron" s={13} cls="chev" />
        <span>{t("Advanced pricing")}</span>
      </summary>
      <div style="display:flex;flex-direction:column;gap:14px;padding-top:10px">
        {draft.versions.map((version, i) => <section key={i} class="pricing-sub" style="min-width:0">
          <div class="row gap-1" style="justify-content:space-between;flex-wrap:wrap">
            <strong>{t("Price version")} {i + 1}</strong>
            <button type="button" class="btn-ghost btn-xs" disabled={draft.versions.length === 1}
              onClick={() => update((book) => { book.versions.splice(i, 1); })}>{t("Remove version")}</button>
          </div>
          <Field label={t("Effective from (UTC)")} path={`versions.${i}.effective_from`} value={String(version.effective_from)} errors={errors} t={t}
            placeholder="1970-01-01T00:00:00Z" onInput={(text) => update((book) => { book.versions[i].effective_from = text; })} />
          <span class="muted small">{t("Use an RFC 3339 timestamp with a timezone, or Unix milliseconds.")}</span>
          <strong>{t("Default tiers")}</strong>
          <TierList tiers={version.default_tiers} path={`versions.${i}.default_tiers`} context={context} select={(book) => book.versions[i].default_tiers} />
          <strong>{t("Time periods")}</strong>
          {(version.periods || []).map((period, j) => <PeriodFields key={j} period={period} versionIndex={i} periodIndex={j} context={context} />)}
          <div><button type="button" class="btn-ghost btn-xs" onClick={() => update((book) => {
            const target = book.versions[i];
            target.periods = [...(target.periods || []), { weekdays: [1], start_minute: "00:00", end_minute: "01:00", exclude_holidays: false, tiers: [emptyTier()] }];
          })}>{t("Add period")}</button></div>
          <label class="check-row"><input type="checkbox" checked={version.covered_years != null || version.holiday_dates != null}
            onChange={(event) => update((book) => {
              const target = book.versions[i];
              if (event.currentTarget.checked) { target.covered_years = []; target.holiday_dates = []; }
              else { delete target.covered_years; delete target.holiday_dates; }
            })} />{t("Override the shared holiday calendar for this version")}</label>
          {(version.covered_years != null || version.holiday_dates != null) && <CalendarFields calendar={version} path={`versions.${i}`} context={context} select={(book) => book.versions[i]} />}
        </section>)}
        <div><button type="button" class="btn-ghost btn-xs" onClick={() => update((book) => {
          let at = Date.now();
          const used = new Set(book.versions.map((version) => String(instant(version.effective_from))));
          while (used.has(String(instant(at)))) at++;
          book.versions.push({ effective_from: at, default_tiers: [emptyTier()], periods: [] });
        })}>{t("Add version")}</button></div>
        <CalendarFields calendar={draft} path="book" context={context} select={(book) => book} />
      </div>
    </details>
  </div>;
}
