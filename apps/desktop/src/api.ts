// Thin typed wrappers over the Tauri commands. Rust owns all state; the UI
// only asks for snapshots and sends intents.

import { invoke } from "@tauri-apps/api/core";
import { listen, type UnlistenFn } from "@tauri-apps/api/event";
import type { Backend, RemoteCommand, Snapshot } from "./types";

export const getSnapshot = () => invoke<Snapshot>("get_snapshot");
export const becomePublisher = () => invoke<void>("become_publisher");
export const setLookupBackend = (backend: Backend) => invoke<void>("set_lookup_backend", { backend });
export const reloadRules = () => invoke<void>("reload_rules");
export const sendCommand = (target: string, command: RemoteCommand) => invoke<void>("send_command", { target, command });

/** The backend emits "changed" (no payload); the UI refetches. */
export const onChanged = (f: () => void): Promise<UnlistenFn> => listen("changed", f);
