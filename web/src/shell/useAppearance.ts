import { useCallback, useEffect, useMemo, useState } from "preact/hooks";
import { setStoreLocale } from "../app/appStore.ts";
import { getTranslator, readLocalePref, resolveLocale, saveLocalePref } from "../shared/i18n.ts";
import type { LocalePref } from "../shared/i18n.ts";
import type { ThemePref } from "../shared/types.ts";

function readThemePref(): ThemePref {
  try {
    const v = localStorage.getItem("mygo_theme");
    if (v === "light" || v === "dark") return v;
  } catch {}
  return "system";
}

function resolveTheme(pref: ThemePref): "light" | "dark" {
  if (pref === "light" || pref === "dark") return pref;
  return matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
}

export function useAppearance() {
  const [themePref, setThemePrefState] = useState<ThemePref>(readThemePref);
  const [localePref, setLocalePrefState] = useState<LocalePref>(readLocalePref);
  const locale = useMemo(() => resolveLocale(localePref), [localePref]);
  const t = getTranslator(locale);

  useEffect(() => {
    const apply = () => {
      const resolved = resolveTheme(themePref);
      document.documentElement.dataset.theme = resolved === "dark" ? "dark" : "";
      const meta = document.querySelector<HTMLMetaElement>('meta[name="color-scheme"]');
      if (meta) {
        meta.content = themePref === "system" ? "light dark" : themePref;
      }
    };
    apply();
    try {
      if (themePref === "system") localStorage.removeItem("mygo_theme");
      else localStorage.setItem("mygo_theme", themePref);
    } catch {}
    const onStorage = (e: StorageEvent) => {
      if (e.key === "mygo_theme") {
        setThemePrefState(readThemePref());
      }
    };
    window.addEventListener("storage", onStorage);
    if (themePref !== "system") {
      return () => window.removeEventListener("storage", onStorage);
    }
    const mq = matchMedia("(prefers-color-scheme: dark)");
    mq.addEventListener("change", apply);
    return () => {
      window.removeEventListener("storage", onStorage);
      mq.removeEventListener("change", apply);
    };
  }, [themePref]);

  useEffect(() => {
    saveLocalePref(localePref);
    setStoreLocale(locale);
    document.documentElement.lang = locale === "zh" ? "zh-CN" : "en";
  }, [localePref, locale]);

  const cycleTheme = useCallback(() => {
    setThemePrefState((cur) => (cur === "system" ? "light" : cur === "light" ? "dark" : "system"));
  }, []);

  const cycleLocale = useCallback(() => {
    setLocalePrefState((cur) => (cur === "auto" ? "zh" : cur === "zh" ? "en" : "auto"));
  }, []);

  const resolvedTheme = resolveTheme(themePref);
  return { themePref, setThemePrefState, localePref, setLocalePrefState, locale, t, resolvedTheme, cycleTheme, cycleLocale };
}
