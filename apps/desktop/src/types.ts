// Mirrors engine::Snapshot (serde output). Keep in sync with crates/engine/src/engine.rs.

export type Source = "live" | "snapshot" | "remote";
export type Backend = "terminal" | "http";

export interface TopicRow {
  topic: string;
  value: number;
  timestamp: number;
  age_ms: number;
  source: Source;
  stale: boolean;
}

export interface SentValue {
  topic: string;
  value: number;
  at: number;
}

export type FeedState =
  | { state: "starting" }
  | { state: "up"; since: number }
  | { state: "down"; since: number; reason: string; restarts: number };

export type HubState =
  | { state: "connecting"; attempt: number }
  | { state: "connected"; since: number; connects: number }
  | { state: "disconnected"; attempt: number; error: string };

export interface PublisherStatus {
  me: string;
  is_publisher: boolean;
  owner: string | null;
  epoch: number;
  sent: number;
  skipped: string[];
  last_sent: SentValue[];
}

export interface RulesStatus {
  path: string;
  loaded_at: number;
  mappings: number;
  recipes: number;
  errors: string[];
}

export type RowState = { state: "pending" } | { state: "active" } | { state: "failed"; detail: string };

export interface SubscriptionRow {
  corr_id: number;
  ticker: string;
  field: string;
  topic: string;
  state: RowState;
}

export interface LookupRow {
  topic: string;
  ticker: string;
  field: string;
  last_error: string | null;
  last_attempt: number;
}

export type RemoteCommand =
  | { cmd: "reload_rules" }
  | { cmd: "set_lookup_backend"; args: { backend: Backend } }
  | { cmd: "become_publisher" }
  | { cmd: "resubscribe" };

export interface CommandLog {
  at: number;
  from: string;
  command: RemoteCommand;
  result: string;
}

export interface Snapshot {
  me: string;
  topics: TopicRow[];
  built: SentValue[];
  feed: FeedState;
  feed_stalled: boolean;
  hub: HubState;
  publisher: PublisherStatus;
  rules: RulesStatus;
  subscriptions: SubscriptionRow[];
  lookups: LookupRow[];
  lookup_backend: Backend;
  commands: CommandLog[];
  late_ticks: number;
}
