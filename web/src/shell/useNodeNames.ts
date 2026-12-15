import { useMemo } from "preact/hooks";
import { useAppSelector } from "../app/appStore.ts";

export function useNodeNames() {
  const clusterStatus = useAppSelector(s => s.clusterStatus);
  return useMemo(() => {
    const map = new Map<string, string>();
    if (clusterStatus) {
      map.set(clusterStatus.self.node_id, clusterStatus.self.name);
      for (const p of clusterStatus.peers) {
        map.set(p.node_id, p.name);
      }
    }
    return map;
  }, [clusterStatus]);
}
