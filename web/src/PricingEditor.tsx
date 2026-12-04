import { useEffect, useId, useLayoutEffect, useRef, useState } from "preact/hooks";
import { formatTokens } from "./api.ts";
import { useI18n } from "./i18n.ts";
import type { Msg } from "./i18n.ts";
import { Icon } from "./Icons.tsx";

export interface PriceRates {
  input?: string | null;
  output?: string | null;
  cache_read?: string | null;
  cache_write?: string | null;
  cache_write_1h?: string | null;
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
type DraftVersion = Omit<PriceVersion, "covered_years" | "default_tiers" | "periods"> &
  DraftCalendar & {
    default_tiers: DraftTier[];
    periods?: DraftPeriod[];
  };
type DraftBook = Omit<PriceBook, "covered_years" | "versions"> &
  DraftCalendar & { versions: DraftVersion[] };
type Errors = Record<string, Msg>;
type RateKey = keyof PriceRates;
type T = (message: Msg) => string;

const rateKeys: RateKey[] = ["input", "output", "cache_read", "cache_write", "cache_write_1h"];
const rateLabels: Record<RateKey, Msg> = {
  input: "Input",
  output: "Output",
  cache_read: "Cache Read",
  cache_write: "Cache Write",
  cache_write_1h: "Cache Write (1h)",
};
const weekdays: Msg[] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

function emptyTier(): DraftTier {
  return {
    up_to_input_tokens: null,
    rates: { input: null, output: null, cache_read: null, cache_write: null, cache_write_1h: null },
  };
}

function emptyBook(): DraftBook {
  return {
    timezone: "UTC",
    versions: [{ effective_from: 0, default_tiers: [emptyTier()], periods: [] }],
  };
}

function formatMinute(minute: number): string {
  return `${String(Math.floor(minute / 60)).padStart(2, "0")}:${String(minute % 60).padStart(2, "0")}`;
}

function parseMinute(value: string): number | null {
  const match = /^(\d{2}):(\d{2})$/.exec(value.trim());
  if (!match) return null;
  const hour = Number(match[1]);
  const minute = Number(match[2]);
  return hour <= 24 && minute < 60 && (hour < 24 || minute === 0) ? hour * 60 + minute : null;
}

function isAdvancedBook(draft: DraftBook): boolean {
  const first = draft.versions[0];
  if (!first) return false;
  return (
    draft.versions.length > 1 ||
    first.default_tiers.length > 1 ||
    Boolean(first.periods?.length) ||
    first.covered_years != null ||
    first.holiday_dates != null ||
    draft.covered_years != null ||
    draft.holiday_dates != null ||
    Number(first.effective_from) !== 0
  );
}

function hasAnyRate(draft: DraftBook): boolean {
  return draft.versions.some((v) =>
    [...v.default_tiers, ...(v.periods || []).flatMap((p) => p.tiers)].some((tier) =>
      rateKeys.some((k) => Boolean(tier.rates[k]))
    )
  );
}

function toUtcDatetimeLocal(value: number | string): string {
  let date: Date | null = null;
  if (typeof value === "number" && Number.isFinite(value)) {
    date = new Date(value);
  } else if (typeof value === "string") {
    const trimmed = value.trim();
    if (/^-?\d+$/.test(trimmed)) {
      date = new Date(Number(trimmed));
    } else {
      const parsed = Date.parse(trimmed);
      if (!Number.isNaN(parsed)) date = new Date(parsed);
    }
  }
  if (!date || Number.isNaN(date.getTime())) return "";
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${date.getUTCFullYear()}-${pad(date.getUTCMonth() + 1)}-${pad(date.getUTCDate())}T${pad(date.getUTCHours())}:${pad(date.getUTCMinutes())}`;
}

function fromUtcDatetimeLocal(localValue: string): string {
  if (!localValue) return "";
  return `${localValue}:00Z`;
}

function formatVersionLabel(effectiveFrom: number | string, idx: number, t: T): string {
  if (effectiveFrom === 0 || String(effectiveFrom).trim() === "0") {
    return idx === 0 ? t("Default") : `${t("Price version")} ${idx + 1}`;
  }
  const dt = toUtcDatetimeLocal(effectiveFrom);
  if (dt) return dt.replace("T", " ").slice(0, 10);
  return `${t("Price version")} ${idx + 1}`;
}

function summarizeWeekdays(days: number[], t: T): string {
  const sorted = [...new Set(days)].sort((a, b) => a - b);
  if (sorted.length === 0) return t("No days");
  if (sorted.length === 7) return t("Every day");
  if (sorted.length === 5 && sorted.join(",") === "1,2,3,4,5") return t("Weekdays");
  if (sorted.length === 2 && sorted.join(",") === "6,7") return t("Weekend");
  return sorted.map((d) => t(weekdays[d - 1])).join(", ");
}

function toDraft(book: PriceBook): DraftBook {
  const calendar = (value: Calendar): DraftCalendar => ({
    ...(value.covered_years === undefined
      ? {}
      : { covered_years: value.covered_years?.map(String) ?? null }),
    ...(value.holiday_dates === undefined
      ? {}
      : { holiday_dates: value.holiday_dates?.slice() ?? null }),
  });
  const tier = (value: PriceTier): DraftTier =>
    ({
      ...value,
      ...(value.up_to_input_tokens == null
        ? {}
        : { up_to_input_tokens: String(value.up_to_input_tokens) }),
      rates: { ...value.rates },
    }) as DraftTier;
  return {
    ...book,
    ...calendar(book),
    versions: book.versions.map((version) => ({
      ...version,
      ...calendar(version),
      default_tiers: version.default_tiers.map(tier),
      ...(version.periods === undefined
        ? {}
        : {
            periods: version.periods.map((period) => ({
              ...period,
              weekdays: period.weekdays.slice(),
              start_minute: formatMinute(period.start_minute),
              end_minute: formatMinute(period.end_minute),
              tiers: period.tiers.map(tier),
            })),
          }),
    })),
  } as DraftBook;
}

function toBook(draft: DraftBook): PriceBook {
  const calendar = (value: DraftCalendar): Calendar => ({
    ...(value.covered_years === undefined
      ? {}
      : { covered_years: value.covered_years?.map(Number) ?? null }),
    ...(value.holiday_dates === undefined
      ? {}
      : { holiday_dates: value.holiday_dates?.slice() ?? null }),
  });
  const tier = (value: DraftTier): PriceTier =>
    ({
      ...value,
      ...(value.up_to_input_tokens == null
        ? {}
        : {
            up_to_input_tokens:
              value.up_to_input_tokens === "" ? null : Number(value.up_to_input_tokens),
          }),
      rates: { ...value.rates },
    }) as PriceTier;
  return {
    ...draft,
    ...calendar(draft),
    versions: draft.versions.map((version) => ({
      ...version,
      ...calendar(version),
      effective_from:
        typeof version.effective_from === "string" && /^-?\d+$/.test(version.effective_from.trim())
          ? Number(version.effective_from.trim())
          : typeof version.effective_from === "string"
            ? version.effective_from.trim()
            : version.effective_from,
      default_tiers: version.default_tiers.map(tier),
      ...(version.periods === undefined
        ? {}
        : {
            periods: version.periods.map((period) => ({
              ...period,
              weekdays: period.weekdays.slice(),
              start_minute: parseMinute(period.start_minute)!,
              end_minute: parseMinute(period.end_minute)!,
              tiers: period.tiers.map(tier),
            })),
          }),
    })),
  } as PriceBook;
}

const ISO_DATE_RE = /^[+-]?\d{4,6}-\d{2}-\d{2}$/;
const RFC3339_LIKE_RE = /^\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})$/;

function isValidEffectiveFrom(value: number | string): boolean {
  if (typeof value === "number") return Number.isSafeInteger(value);
  const trimmed = value.trim();
  if (!trimmed) return false;
  if (/^-?\d+$/.test(trimmed)) return Number.isSafeInteger(Number(trimmed));
  return RFC3339_LIKE_RE.test(trimmed);
}

function validate(draft: DraftBook): Errors {
  const errors: Errors = {};
  const calendar = (value: DraftCalendar, path: string) => {
    for (const [i, text] of (value.covered_years || []).entries()) {
      const year = Number(text);
      if (
        !/^-?\d+$/.test(text) ||
        !Number.isInteger(year) ||
        year < -2147483648 ||
        year > 2147483647
      ) {
        errors[`${path}.years.${i}`] = "Enter a valid 32-bit year.";
      }
    }
    for (const [i, text] of (value.holiday_dates || []).entries()) {
      if (!ISO_DATE_RE.test(text)) {
        errors[`${path}.dates.${i}`] = "Enter a valid date (YYYY-MM-DD).";
      }
    }
  };
  const tiers = (values: DraftTier[], path: string) => {
    let previous = -1;
    for (const [i, tier] of values.entries()) {
      const limit = tier.up_to_input_tokens;
      const key = `${path}.${i}.limit`;
      if (limit == null || limit === "") {
        if (i !== values.length - 1) {
          errors[key] = "Tier limits must increase and the final tier must be unlimited.";
        }
      } else if (!/^\d+$/.test(limit) || !Number.isSafeInteger(Number(limit))) {
        errors[key] = "Enter a nonnegative whole number within the safe integer range.";
      } else if (i === values.length - 1 || Number(limit) <= previous) {
        errors[key] = "Tier limits must increase and the final tier must be unlimited.";
      } else {
        previous = Number(limit);
      }
      for (const rate of rateKeys) {
        const text = tier.rates[rate];
        if (text != null && !/^\d+(?:\.\d+)?$/.test(text)) {
          errors[`${path}.${i}.rates.${rate}`] = "Enter a nonnegative decimal, such as 0 or 1.25.";
        }
      }
    }
  };
  calendar(draft, "book");
  draft.versions.forEach((version, i) => {
    const path = `versions.${i}`;
    if (!isValidEffectiveFrom(version.effective_from)) {
      errors[`${path}.effective_from`] = "Enter a valid timestamp with timezone or Unix milliseconds.";
    }
    calendar(version, path);
    tiers(version.default_tiers, `${path}.default_tiers`);
    (version.periods || []).forEach((period, j) => {
      const pp = `${path}.periods.${j}`;
      if (!period.weekdays.length) errors[`${pp}.weekdays`] = "Select at least one weekday.";
      const start = parseMinute(period.start_minute);
      const end = parseMinute(period.end_minute);
      if (start === null) errors[`${pp}.start_minute`] = "Enter a UTC time from 00:00 to 24:00.";
      if (end === null) errors[`${pp}.end_minute`] = "Enter a UTC time from 00:00 to 24:00.";
      if (start !== null && end !== null && start >= end) {
        errors[`${pp}.end_minute`] = "The end time must be later than the start time.";
      }
      tiers(period.tiers, `${pp}.tiers`);
    });
  });
  return errors;
}

function applyValidity(root: HTMLElement | null, errors: Errors, t: T): void {
  root?.querySelectorAll<HTMLInputElement>("input[data-price-field]").forEach((input) => {
    const error = errors[input.dataset.priceField || ""];
    input.setCustomValidity(error ? t(error) : "");
  });
}

interface EditorContext {
  errors: Errors;
  t: T;
  update: (edit: (book: DraftBook) => void, clearIfEmpty?: boolean) => void;
}

function RateInput({
  label,
  path,
  value,
  errors,
  t,
  onInput,
  compact = false,
}: {
  label: string;
  path: string;
  value: string;
  errors: Errors;
  t: T;
  onInput: (value: string) => void;
  compact?: boolean;
}) {
  const id = useId();
  const error = errors[path];
  return (
    <label class={`field pricing-rate-field ${compact ? "is-compact" : ""}`}>
      <span>{label}</span>
      <div class={`pricing-dollar-input ${error ? "is-invalid" : ""}`}>
        <span class="pricing-dollar-prefix" aria-hidden="true">$</span>
        <input
          value={value}
          placeholder="—"
          inputMode="decimal"
          data-price-field={path}
          aria-invalid={!!error}
          aria-describedby={error ? id : undefined}
          onInput={(e) => onInput(e.currentTarget.value)}
        />
      </div>
      {error && <small id={id} class="err-text">{t(error)}</small>}
    </label>
  );
}

function TierTable({
  tiers,
  path,
  context,
  select,
}: {
  tiers: DraftTier[];
  path: string;
  context: EditorContext;
  select: (book: DraftBook) => DraftTier[];
}) {
  const { t, errors, update } = context;

  const addTier = () => {
    update((book) => {
      const list = select(book);
      const prevBounded = list.length >= 2 ? Number(list[list.length - 2].up_to_input_tokens) : 0;
      const suggested = Number.isFinite(prevBounded) && prevBounded > 0 ? String(prevBounded * 2) : "200000";
      list.splice(list.length - 1, 0, { ...emptyTier(), up_to_input_tokens: suggested });
    });
  };

  return (
    <div class="pricing-tiers-box">
      <div class="pricing-tier-header">
        <span>{t("Input tokens up to")}</span>
        <span>{t("Input")}</span>
        <span>{t("Output")}</span>
        <span>{t("Cache Read")}</span>
        <span>{t("Cache Write")}</span>
        <span aria-hidden="true" />
      </div>
      {tiers.map((tier, i) => {
        const isLast = i === tiers.length - 1;
        const limitPath = `${path}.${i}.limit`;
        const limitErr = errors[limitPath];
        const limitNum = tier.up_to_input_tokens && /^\d+$/.test(tier.up_to_input_tokens)
          ? Number(tier.up_to_input_tokens)
          : null;
        return (
          <div key={i} class="pricing-tier-grid">
            <div class="pricing-tier-limit">
              <span class="pricing-mobile-label">{t("Input tokens up to")}</span>
              {isLast ? (
                <div class="pricing-unlimited-badge">
                  <span class="pill">{t("Unlimited")}</span>
                </div>
              ) : (
                <div class="pricing-limit-input-wrap">
                  <input
                    value={tier.up_to_input_tokens ?? ""}
                    placeholder="200000"
                    inputMode="numeric"
                    class={`mono ${limitErr ? "is-invalid" : ""}`}
                    data-price-field={limitPath}
                    aria-label={`${t("Input tokens up to")} (${t("Tier")} ${i + 1})`}
                    aria-invalid={!!limitErr}
                    onInput={(e) =>
                      update((book) => {
                        select(book)[i].up_to_input_tokens = e.currentTarget.value || null;
                      })
                    }
                  />
                  {limitNum != null && limitNum >= 1000 && (
                    <span class="pricing-limit-hint mono">{formatTokens(limitNum)}</span>
                  )}
                  {limitErr && <small class="err-text">{t(limitErr)}</small>}
                </div>
              )}
            </div>
            {rateKeys.map((key) => (
              <RateInput
                key={key}
                compact
                label={t(rateLabels[key])}
                path={`${path}.${i}.rates.${key}`}
                value={tier.rates[key] ?? ""}
                errors={errors}
                t={t}
                onInput={(val) =>
                  update((book) => {
                    select(book)[i].rates[key] = val || null;
                  })
                }
              />
            ))}
            <div class="pricing-tier-del">
              {!isLast && (
                <button
                  type="button"
                  class="btn-icon btn-xs"
                  title={t("Remove tier")}
                  aria-label={`${t("Remove tier")} ${i + 1}`}
                  onClick={() => update((book) => { select(book).splice(i, 1); })}
                >
                  <Icon n="trash" s={12} />
                </button>
              )}
            </div>
          </div>
        );
      })}
      <div class="pricing-tier-foot">
        <button type="button" class="btn-ghost btn-xs" onClick={addTier}>
          <Icon n="plus" s={12} />
          <span>{t("Add tier")}</span>
        </button>
      </div>
    </div>
  );
}

function CalendarChipEditor({
  calendar,
  path,
  context,
  select,
}: {
  calendar: DraftCalendar;
  path: string;
  context: EditorContext;
  select: (book: DraftBook) => DraftCalendar;
}) {
  const { t, errors, update } = context;
  const [newYear, setNewYear] = useState(String(new Date().getUTCFullYear()));
  const [newDate, setNewDate] = useState("");
  const years = calendar.covered_years || [];
  const dates = calendar.holiday_dates || [];

  const addYear = () => {
    const trimmed = newYear.trim();
    if (!/^\d{4}$/.test(trimmed)) return;
    if (years.includes(trimmed)) return;
    update((book) => {
      const target = select(book);
      target.covered_years = [...(target.covered_years || []), trimmed].sort();
    });
    setNewYear(String(Number(trimmed) + 1));
  };

  const addDate = () => {
    const trimmed = newDate.trim();
    if (!ISO_DATE_RE.test(trimmed)) return;
    const yearPart = trimmed.slice(0, 4);
    update((book) => {
      const target = select(book);
      const nextYears = new Set(target.covered_years || []);
      if (/^\d{4}$/.test(yearPart)) nextYears.add(yearPart);
      target.covered_years = [...nextYears].sort();
      const nextDates = new Set(target.holiday_dates || []);
      nextDates.add(trimmed);
      target.holiday_dates = [...nextDates].sort();
    });
    setNewDate("");
  };

  return (
    <div class="pricing-calendar-grid">
      <div class="field">
        <span>{t("Covered years")}</span>
        <div class="pricing-chip-list">
          {years.length === 0 && <span class="muted small">{t("None")}</span>}
          {years.map((year, i) => (
            <span key={`${year}-${i}`} class={`pricing-chip mono ${errors[`${path}.years.${i}`] ? "is-invalid" : ""}`}>
              <span>{year}</span>
              <button
                type="button"
                aria-label={`${t("Remove year")} ${year}`}
                onClick={() =>
                  update((book) => {
                    select(book).covered_years!.splice(i, 1);
                  })
                }
              >
                <Icon n="x" s={11} />
              </button>
            </span>
          ))}
        </div>
        <div class="row gap-1">
          <input
            value={newYear}
            inputMode="numeric"
            placeholder="2026"
            class="mono"
            style="width:92px"
            onInput={(e) => setNewYear(e.currentTarget.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter" && !e.isComposing) {
                e.preventDefault();
                addYear();
              }
            }}
          />
          <button type="button" class="btn-ghost btn-xs" onClick={addYear}>
            {t("+ Add")}
          </button>
        </div>
      </div>

      <div class="field">
        <span>{t("Holiday dates")}</span>
        <div class="pricing-chip-list">
          {dates.length === 0 && <span class="muted small">{t("None")}</span>}
          {dates.map((date, i) => (
            <span key={`${date}-${i}`} class={`pricing-chip mono ${errors[`${path}.dates.${i}`] ? "is-invalid" : ""}`}>
              <span>{date}</span>
              <button
                type="button"
                aria-label={`${t("Remove date")} ${date}`}
                onClick={() =>
                  update((book) => {
                    select(book).holiday_dates!.splice(i, 1);
                  })
                }
              >
                <Icon n="x" s={11} />
              </button>
            </span>
          ))}
        </div>
        <div class="row gap-1">
          <input
            type="date"
            value={newDate}
            class="mono"
            style="flex:1;min-width:136px"
            onInput={(e) => setNewDate(e.currentTarget.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter" && !e.isComposing) {
                e.preventDefault();
                addDate();
              }
            }}
          />
          <button type="button" class="btn-ghost btn-xs" disabled={!newDate} onClick={addDate}>
            {t("+ Add")}
          </button>
        </div>
      </div>
    </div>
  );
}

function PeriodCard({
  period,
  versionIndex,
  periodIndex,
  context,
  defaultOpen,
}: {
  period: DraftPeriod;
  versionIndex: number;
  periodIndex: number;
  context: EditorContext;
  defaultOpen: boolean;
}) {
  const { t, errors, update } = context;
  const path = `versions.${versionIndex}.periods.${periodIndex}`;
  const select = (book: DraftBook) => book.versions[versionIndex].periods![periodIndex];
  const errorId = useId();
  const timeListId = useId();
  const daysSummary = summarizeWeekdays(period.weekdays, t);

  const toggleDay = (day: number) => {
    update((book) => {
      const target = select(book);
      target.weekdays = target.weekdays.includes(day)
        ? target.weekdays.filter((d) => d !== day)
        : [...target.weekdays, day].sort((a, b) => a - b);
    });
  };

  const setPresetDays = (days: number[]) => {
    update((book) => {
      select(book).weekdays = days;
    });
  };

  return (
    <details class="pricing-period-card" open={defaultOpen}>
      <summary class="pricing-period-head">
        <Icon n="chevron" s={12} cls="chev" />
        <span class="pricing-period-title">{daysSummary}</span>
        <span class="pill mono">{period.start_minute}–{period.end_minute} UTC</span>
        {period.exclude_holidays && <span class="pill">{t("Exclude holidays")}</span>}
        <span class="card-spacer" />
        <button
          type="button"
          class="btn-icon btn-xs"
          title={t("Remove period")}
          aria-label={`${t("Remove period")} ${periodIndex + 1}`}
          onClick={(e) => {
            e.preventDefault();
            e.stopPropagation();
            update((book) => {
              book.versions[versionIndex].periods!.splice(periodIndex, 1);
            });
          }}
        >
          <Icon n="trash" s={12} />
        </button>
      </summary>
      <div class="pricing-period-body">
        <div class="field">
          <div class="row gap-1" style="justify-content:space-between;flex-wrap:wrap">
            <span>{t("Days of week")}</span>
            <div class="row gap-1">
              <button type="button" class="link-btn" onClick={() => setPresetDays([1, 2, 3, 4, 5])}>
                {t("Weekdays")}
              </button>
              <button type="button" class="link-btn" onClick={() => setPresetDays([6, 7])}>
                {t("Weekend")}
              </button>
              <button type="button" class="link-btn" onClick={() => setPresetDays([1, 2, 3, 4, 5, 6, 7])}>
                {t("Every day")}
              </button>
            </div>
          </div>
          <div class="weekday-pills" role="group" aria-label={t("Days of week")}>
            {weekdays.map((name, idx) => {
              const day = idx + 1;
              const active = period.weekdays.includes(day);
              return (
                <button
                  key={name}
                  type="button"
                  class={`weekday-pill ${active ? "active" : ""}`}
                  aria-pressed={active}
                  onClick={() => toggleDay(day)}
                >
                  {t(name)}
                </button>
              );
            })}
          </div>
          {errors[`${path}.weekdays`] && (
            <small id={errorId} class="err-text">{t(errors[`${path}.weekdays`])}</small>
          )}
        </div>

        <div class="pricing-time-row">
          <label class="field">
            <span>{t("Start (UTC)")}</span>
            <input
              value={period.start_minute}
              list={timeListId}
              placeholder="00:00"
              class={`mono ${errors[`${path}.start_minute`] ? "is-invalid" : ""}`}
              data-price-field={`${path}.start_minute`}
              onInput={(e) => update((book) => { select(book).start_minute = e.currentTarget.value; })}
            />
            {errors[`${path}.start_minute`] && (
              <small class="err-text">{t(errors[`${path}.start_minute`])}</small>
            )}
          </label>
          <label class="field">
            <span>{t("End (UTC)")}</span>
            <input
              value={period.end_minute}
              list={timeListId}
              placeholder="24:00"
              class={`mono ${errors[`${path}.end_minute`] ? "is-invalid" : ""}`}
              data-price-field={`${path}.end_minute`}
              onInput={(e) => update((book) => { select(book).end_minute = e.currentTarget.value; })}
            />
            {errors[`${path}.end_minute`] && (
              <small class="err-text">{t(errors[`${path}.end_minute`])}</small>
            )}
          </label>
          <datalist id={timeListId}>
            {Array.from({ length: 25 }, (_, h) => `${String(h).padStart(2, "0")}:00`).map((hh) => (
              <option key={hh} value={hh} />
            ))}
          </datalist>
        </div>

        <label class="check-row">
          <input
            type="checkbox"
            checked={Boolean(period.exclude_holidays)}
            onChange={(e) =>
              update((book) => {
                select(book).exclude_holidays = e.currentTarget.checked;
              })
            }
          />
          <span>{t("Exclude holidays")}</span>
        </label>

        <TierTable
          tiers={period.tiers}
          path={`${path}.tiers`}
          context={context}
          select={(book) => select(book).tiers}
        />
      </div>
    </details>
  );
}

export function PricingEditor({
  value,
  onChange,
}: {
  value: PriceBook | null;
  onChange: (value: PriceBook | null) => void;
}) {
  const { t } = useI18n();
  const [draft, setDraft] = useState<DraftBook>(() => (value ? toDraft(value) : emptyBook()));
  const [mode, setMode] = useState<"simple" | "advanced">(() =>
    value && isAdvancedBook(toDraft(value)) ? "advanced" : "simple"
  );
  const [activeVerIdx, setActiveVerIdx] = useState(0);
  const [showRawTs, setShowRawTs] = useState(false);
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
      setMode(isAdvancedBook(next) ? "advanced" : "simple");
      setActiveVerIdx(0);
      applyValidity(root.current, validate(next), t);
    }
  }, [value]);

  useLayoutEffect(() => {
    applyValidity(root.current, errors, t);
  });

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
    const simple = !isAdvancedBook(next);
    const result = clearIfEmpty && simple && noRates ? null : toBook(next);
    lastSent.current = JSON.stringify(result);
    onChange(result);
  };

  const context: EditorContext = { errors, t, update };
  const safeVerIdx = Math.min(activeVerIdx, draft.versions.length - 1);
  const activeVersion = draft.versions[safeVerIdx];
  const advanced = isAdvancedBook(draft);
  const effectiveMode = advanced ? "advanced" : mode;
  const anyHolidayExclusion = draft.versions.some((v) =>
    (v.periods || []).some((p) => p.exclude_holidays)
  );
  const hasSharedCalendar =
    Boolean(draft.covered_years?.length) || Boolean(draft.holiday_dates?.length);
  const hasVersionCalendar =
    activeVersion.covered_years != null || activeVersion.holiday_dates != null;
  const isEpoch =
    activeVersion.effective_from === 0 || String(activeVersion.effective_from).trim() === "0";
  const anyPriced = advanced || hasAnyRate(draft);

  return (
    <div ref={root} class="pricing-root">
      <div class="pricing-bar">
        <div class="row gap-1" style="min-width:0;flex-wrap:wrap">
          <strong>{t("Pricing (USD per 1M tokens)")}</strong>
        </div>
        <div class="row gap-1" style="flex-shrink:0">
          <div class="segmented" role="tablist" aria-label={t("Pricing mode")}>
            <button
              type="button"
              role="tab"
              aria-selected={effectiveMode === "simple"}
              class={`seg-btn ${effectiveMode === "simple" ? "active" : ""}`}
              disabled={advanced}
              title={advanced ? t("Clear extra tiers, periods, or versions to switch back to Simple") : undefined}
              onClick={() => setMode("simple")}
            >
              {t("Simple")}
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={effectiveMode === "advanced"}
              class={`seg-btn ${effectiveMode === "advanced" ? "active" : ""}`}
              onClick={() => setMode("advanced")}
            >
              {t("Advanced")}
            </button>
          </div>
          {anyPriced && (
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => {
                const next = emptyBook();
                draftRef.current = next;
                setDraft(next);
                setMode("simple");
                setActiveVerIdx(0);
                applyValidity(root.current, {}, t);
                lastSent.current = "null";
                onChange(null);
              }}
            >
              {t("Clear")}
            </button>
          )}
        </div>
      </div>

      {effectiveMode === "simple" ? (
        <div class="grid-2">
          {rateKeys.map((key) => (
            <RateInput
              key={key}
              label={t(rateLabels[key])}
              path={`versions.0.default_tiers.0.rates.${key}`}
              value={draft.versions[0].default_tiers[0].rates[key] ?? ""}
              errors={errors}
              t={t}
              onInput={(text) =>
                update((book) => {
                  book.versions[0].default_tiers[0].rates[key] = text || null;
                }, true)
              }
            />
          ))}
        </div>
      ) : (
        <div class="pricing-adv">
          {/* Version selector tabs */}
          <div class="pricing-ver-bar">
            <div class="pricing-ver-tabs" role="tablist" aria-label={t("Price version")}>
              {draft.versions.map((ver, idx) => (
                <button
                  key={idx}
                  type="button"
                  role="tab"
                  aria-selected={safeVerIdx === idx}
                  class={`pricing-ver-tab ${safeVerIdx === idx ? "active" : ""}`}
                  onClick={() => {
                    setActiveVerIdx(idx);
                    setShowRawTs(false);
                  }}
                >
                  <span class="mono">{formatVersionLabel(ver.effective_from, idx, t)}</span>
                </button>
              ))}
              <button
                type="button"
                class="pricing-ver-add"
                onClick={() => {
                  const nextIdx = draft.versions.length;
                  update((book) => {
                    const iso = new Date().toISOString().slice(0, 16) + ":00Z";
                    let candidate: string | number = iso;
                    const used = new Set(book.versions.map((v) => String(v.effective_from)));
                    if (used.has(candidate)) {
                      let ms = Date.now();
                      while (used.has(String(ms))) ms += 1000;
                      candidate = new Date(ms).toISOString();
                    }
                    book.versions.push({
                      effective_from: candidate,
                      default_tiers: [emptyTier()],
                      periods: [],
                    });
                  });
                  setActiveVerIdx(nextIdx);
                }}
              >
                <Icon n="plus" s={12} />
                <span>{t("Add version")}</span>
              </button>
            </div>
            {draft.versions.length > 1 && (
              <button
                type="button"
                class="btn-danger-muted btn-xs"
                onClick={() => {
                  const nextIdx = Math.max(0, safeVerIdx - 1);
                  update((book) => {
                    book.versions.splice(safeVerIdx, 1);
                  });
                  setActiveVerIdx(nextIdx);
                }}
              >
                <Icon n="trash" s={12} />
                <span>{t("Remove version")}</span>
              </button>
            )}
          </div>

          {/* Active version panel */}
          <div class="pricing-ver-card">
            <div class="pricing-eff-row">
              <div class="row gap-2" style="flex-wrap:wrap;align-items:center">
                <span class="small muted">{t("Effective from (UTC)")}</span>
                <label class="check-row">
                  <input
                    type="checkbox"
                    checked={isEpoch}
                    onChange={(e) => {
                      const checked = e.currentTarget.checked;
                      update((book) => {
                        book.versions[safeVerIdx].effective_from = checked
                          ? 0
                          : new Date().toISOString().slice(0, 16) + ":00Z";
                      });
                    }}
                  />
                  <span>{t("Always (from start)")}</span>
                </label>
              </div>
              {!isEpoch && (
                <div class="row gap-1" style="flex-wrap:wrap;align-items:center">
                  {showRawTs ? (
                    <input
                      value={String(activeVersion.effective_from)}
                      placeholder="2026-01-01T00:00:00Z"
                      class={`mono ${errors[`versions.${safeVerIdx}.effective_from`] ? "is-invalid" : ""}`}
                      style="flex:1;min-width:200px"
                      data-price-field={`versions.${safeVerIdx}.effective_from`}
                      onInput={(e) =>
                        update((book) => {
                          book.versions[safeVerIdx].effective_from = e.currentTarget.value;
                        })
                      }
                    />
                  ) : (
                    <input
                      type="datetime-local"
                      value={toUtcDatetimeLocal(activeVersion.effective_from)}
                      class={`mono ${errors[`versions.${safeVerIdx}.effective_from`] ? "is-invalid" : ""}`}
                      data-price-field={`versions.${safeVerIdx}.effective_from`}
                      onInput={(e) => {
                        const val = e.currentTarget.value;
                        update((book) => {
                          book.versions[safeVerIdx].effective_from = fromUtcDatetimeLocal(val);
                        });
                      }}
                    />
                  )}
                  <span class="pill mono">UTC</span>
                  <button
                    type="button"
                    class="link-btn"
                    onClick={() => setShowRawTs((v) => !v)}
                  >
                    {showRawTs ? t("Date picker") : t("Raw timestamp")}
                  </button>
                </div>
              )}
              {errors[`versions.${safeVerIdx}.effective_from`] && (
                <small class="err-text">{t(errors[`versions.${safeVerIdx}.effective_from`])}</small>
              )}
            </div>

            <div class="pricing-sub-block">
              <div class="pricing-sub-head">
                <strong class="small">{t("Default tiers")}</strong>
              </div>
              <TierTable
                tiers={activeVersion.default_tiers}
                path={`versions.${safeVerIdx}.default_tiers`}
                context={context}
                select={(book) => book.versions[safeVerIdx].default_tiers}
              />
            </div>

            <div class="pricing-sub-block">
              <div class="pricing-sub-head">
                <strong class="small">{t("Time periods")}</strong>
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  onClick={() =>
                    update((book) => {
                      const target = book.versions[safeVerIdx];
                      target.periods = [
                        ...(target.periods || []),
                        {
                          weekdays: [1, 2, 3, 4, 5],
                          start_minute: "00:00",
                          end_minute: "08:00",
                          exclude_holidays: false,
                          tiers: [emptyTier()],
                        },
                      ];
                    })
                  }
                >
                  <Icon n="plus" s={12} />
                  <span>{t("Add period")}</span>
                </button>
              </div>
              {(activeVersion.periods || []).length === 0 ? (
                <div class="muted small">{t("No time-based discounts configured.")}</div>
              ) : (
                <div class="pricing-period-list">
                  {(activeVersion.periods || []).map((period, j) => (
                    <PeriodCard
                      key={j}
                      period={period}
                      versionIndex={safeVerIdx}
                      periodIndex={j}
                      context={context}
                      defaultOpen={(activeVersion.periods || []).length === 1}
                    />
                  ))}
                </div>
              )}
            </div>

            {(anyHolidayExclusion || hasVersionCalendar || hasSharedCalendar) && (
              <details
                class="pricing-cal-details"
                open={anyHolidayExclusion || hasVersionCalendar || hasSharedCalendar}
              >
                <summary class="pricing-cal-summary">
                  <Icon n="chevron" s={12} cls="chev" />
                  <Icon n="calendar" s={13} />
                  <span>{t("Holiday calendar")}</span>
                  {(draft.holiday_dates?.length || activeVersion.holiday_dates?.length) ? (
                    <span class="pill mono">
                      {(hasVersionCalendar
                        ? activeVersion.holiday_dates?.length
                        : draft.holiday_dates?.length) || 0}
                    </span>
                  ) : null}
                </summary>
                <div class="pricing-cal-body">
                  <label class="check-row">
                    <input
                      type="checkbox"
                      checked={hasVersionCalendar}
                      onChange={(e) =>
                        update((book) => {
                          const target = book.versions[safeVerIdx];
                          if (e.currentTarget.checked) {
                            target.covered_years = [];
                            target.holiday_dates = [];
                          } else {
                            delete target.covered_years;
                            delete target.holiday_dates;
                          }
                        })
                      }
                    />
                    <span>{t("Override the shared holiday calendar for this version")}</span>
                  </label>
                  {hasVersionCalendar ? (
                    <CalendarChipEditor
                      calendar={activeVersion}
                      path={`versions.${safeVerIdx}`}
                      context={context}
                      select={(book) => book.versions[safeVerIdx]}
                    />
                  ) : (
                    <CalendarChipEditor
                      calendar={draft}
                      path="book"
                      context={context}
                      select={(book) => book}
                    />
                  )}
                </div>
              </details>
            )}
          </div>
        </div>
      )}
    </div>
  );
}
