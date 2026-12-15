import { useEffect, useRef, useState } from "preact/hooks";

export function usePanelResize(
  width: number,
  onChangeWidth: (width: number) => void,
  clamp: (width: number) => number,
  direction: 1 | -1,
  collapsed = false,
) {
  const [resizing, setResizing] = useState(false);
  const dragRef = useRef<{ pointerId: number; startX: number; startWidth: number } | null>(null);

  useEffect(() => {
    if (!resizing) return;
    document.body.classList.add("is-col-resizing");
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape" && dragRef.current) {
        const restore = dragRef.current.startWidth;
        dragRef.current = null;
        setResizing(false);
        onChangeWidth(restore);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => {
      document.body.classList.remove("is-col-resizing");
      window.removeEventListener("keydown", onKeyDown);
    };
  }, [resizing, onChangeWidth]);

  const onResizeStart = (e: PointerEvent) => {
    if (e.button !== 0 || collapsed) return;
    e.preventDefault();
    (e.currentTarget as HTMLElement).setPointerCapture?.(e.pointerId);
    dragRef.current = { pointerId: e.pointerId, startX: e.clientX, startWidth: width };
    setResizing(true);
  };

  const onResizeMove = (e: PointerEvent) => {
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    onChangeWidth(clamp(drag.startWidth + direction * (e.clientX - drag.startX)));
  };

  const onResizeEnd = (e: PointerEvent) => {
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    dragRef.current = null;
    setResizing(false);
    const el = e.currentTarget as HTMLElement;
    if (el.hasPointerCapture?.(e.pointerId)) el.releasePointerCapture(e.pointerId);
  };

  return { resizing, onResizeStart, onResizeMove, onResizeEnd };
}
