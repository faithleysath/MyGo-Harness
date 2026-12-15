import { ToastHost } from "../ui/ui.tsx";
import { useAppSelector } from "../app/appStore.ts";

export function Toasts() {
  const toasts = useAppSelector(s => s.toasts);
  return <ToastHost toasts={toasts} />;
}
