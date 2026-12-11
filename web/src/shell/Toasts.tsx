import { ToastHost } from "../ui.tsx";
import { useAppSelector } from "../appStore.ts";

export function Toasts() {
  const toasts = useAppSelector(s => s.toasts);
  return <ToastHost toasts={toasts} />;
}
