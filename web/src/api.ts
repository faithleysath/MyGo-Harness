export * from "./api/http.ts";
export * from "./api/sse.ts";
export * from "./api/media.ts";
export * from "./api/vfs.ts";
export * from "./api/system.ts";
export * from "./api/branches.ts";
export * from "./format.ts";

export async function copyText(text: string): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    return false;
  }
}
