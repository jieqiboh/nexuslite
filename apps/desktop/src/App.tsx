import { useCallback, useEffect, useRef, useState } from "react";
import * as api from "./api";
import type { Backend, RemoteCommand, Snapshot } from "./types";

const fmtAge = (ms: number) => (ms < 1000 ? `${ms} ms` : ms < 60_000 ? `${(ms / 1000).toFixed(1)} s` : `${Math.round(ms / 60_000)} min`);
const fmtTime = (ms: number) => (ms ? new Date(ms).toLocaleTimeString() : "never");

function Pill({ tone, children }: { tone: "ok" | "warn" | "bad" | "idle"; children: React.ReactNode }) {
  return <span className={`pill ${tone}`}>{children}</span>;
}

function useSnapshot() {
  const [snap, setSnap] = useState<Snapshot | null>(null);
  const [error, setError] = useState<string | null>(null);
  const inFlight = useRef(false);
  const refresh = useCallback(async () => {
    if (inFlight.current) return;
    inFlight.current = true;
    try {
      setSnap(await api.getSnapshot());
      setError(null);
    } catch (e) {
      setError(String(e));
    } finally {
      inFlight.current = false;
    }
  }, []);
  useEffect(() => {
    refresh();
    const un = api.onChanged(refresh);
    return () => {
      un.then((f) => f());
    };
  }, [refresh]);
  return { snap, error, refresh };
}

export default function App() {
  const { snap, error, refresh } = useSnapshot();
  const [notice, setNotice] = useState<string | null>(null);

  const run = async (label: string, f: () => Promise<unknown>) => {
    try {
      await f();
      setNotice(`${label}: done`);
    } catch (e) {
      setNotice(`${label}: ${Array.isArray(e) ? e.join("; ") : String(e)}`);
    }
    refresh();
  };

  if (!snap) return <div className="loading">{error ?? "Starting engine..."}</div>;

  const feedTone = snap.feed.state === "up" ? (snap.feed_stalled ? "warn" : "ok") : snap.feed.state === "down" ? "bad" : "idle";
  const feedText =
    snap.feed.state === "up"
      ? snap.feed_stalled
        ? "feed stalled"
        : "feed up"
      : snap.feed.state === "down"
        ? `feed down (${snap.feed.restarts} restarts)`
        : "feed starting";
  const hubTone = snap.hub.state === "connected" ? "ok" : snap.hub.state === "connecting" ? "idle" : "bad";

  return (
    <div className="app">
      <header>
        <div className="title">
          <h1>nexuslite</h1>
          <span className="me">{snap.me}</span>
        </div>
        <div className="status">
          <Pill tone={feedTone}>{feedText}</Pill>
          <Pill tone={hubTone}>hub {snap.hub.state}</Pill>
          <Pill tone={snap.publisher.is_publisher ? "ok" : "idle"}>
            {snap.publisher.is_publisher ? "publisher" : `standby, owner ${snap.publisher.owner ?? "none"}`} · epoch {snap.publisher.epoch}
          </Pill>
          <button disabled={snap.publisher.is_publisher || snap.hub.state !== "connected"} onClick={() => run("Become publisher", api.becomePublisher)}>
            Become publisher
          </button>
        </div>
      </header>

      {notice && (
        <div className="notice" onClick={() => setNotice(null)}>
          {notice}
        </div>
      )}

      <main>
        <section className="wide">
          <h2>Topics</h2>
          <table>
            <thead>
              <tr>
                <th>Topic</th>
                <th className="num">Value</th>
                <th className="num">Age</th>
                <th>Source</th>
              </tr>
            </thead>
            <tbody>
              {snap.topics.map((t) => (
                <tr key={t.topic} className={t.stale ? "stale" : ""}>
                  <td className="mono">{t.topic}</td>
                  <td className="num mono">{t.value.toFixed(3)}</td>
                  <td className="num">{fmtAge(t.age_ms)}</td>
                  <td>
                    <span className={`src ${t.source}`}>{t.source}</span>
                    {t.stale && <span className="src stale-tag">stale</span>}
                  </td>
                </tr>
              ))}
              {snap.built.map((b) => (
                <tr key={b.topic}>
                  <td className="mono">{b.topic}</td>
                  <td className="num mono">{b.value.toFixed(3)}</td>
                  <td className="num">{fmtAge(Date.now() - b.at)}</td>
                  <td>
                    <span className="src built">built</span>
                  </td>
                </tr>
              ))}
              {snap.topics.length + snap.built.length === 0 && (
                <tr>
                  <td colSpan={4} className="empty">
                    No values yet
                  </td>
                </tr>
              )}
            </tbody>
          </table>
          {snap.publisher.skipped.length > 0 && <p className="hint">Skipped (missing input): {snap.publisher.skipped.join(", ")}</p>}
          <p className="hint">
            Sent {snap.publisher.sent} values · {snap.late_ticks} late ticks dropped
          </p>
        </section>

        <section>
          <h2>Subscriptions</h2>
          <table>
            <thead>
              <tr>
                <th className="num">corr_id</th>
                <th>Ticker</th>
                <th>Field</th>
                <th>State</th>
              </tr>
            </thead>
            <tbody>
              {snap.subscriptions.map((r) => (
                <tr key={r.corr_id}>
                  <td className="num mono">{r.corr_id}</td>
                  <td>{r.ticker}</td>
                  <td className="mono">{r.field}</td>
                  <td title={r.state.state === "failed" ? r.state.detail : undefined} className={`state ${r.state.state}`}>
                    {r.state.state}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>

        <section>
          <h2>Lookups</h2>
          <div className="toggle">
            {(["terminal", "http"] as Backend[]).map((b) => (
              <button key={b} className={snap.lookup_backend === b ? "on" : ""} onClick={() => run(`Lookups via ${b}`, () => api.setLookupBackend(b))}>
                {b}
              </button>
            ))}
          </div>
          <table>
            <tbody>
              {snap.lookups.map((l) => (
                <tr key={l.topic}>
                  <td className="mono">{l.topic}</td>
                  <td>{fmtTime(l.last_attempt)}</td>
                  <td className={l.last_error ? "state failed" : "state active"}>{l.last_error ?? "ok"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>

        <section>
          <h2>Rulebook</h2>
          <p className="mono path">{snap.rules.path}</p>
          <p>
            {snap.rules.mappings} mapping{snap.rules.mappings === 1 ? "" : "s"}, {snap.rules.recipes} recipe{snap.rules.recipes === 1 ? "" : "s"} · loaded {fmtTime(snap.rules.loaded_at)}
          </p>
          <button onClick={() => run("Reload rulebook", api.reloadRules)}>Reload now</button>
          {snap.rules.errors.length > 0 && (
            <ul className="errors">
              {snap.rules.errors.map((e) => (
                <li key={e}>{e}</li>
              ))}
            </ul>
          )}
        </section>

        <RemoteCommands onSend={(target, cmd) => run(`Sent ${cmd.cmd} to ${target}`, () => api.sendCommand(target, cmd))} log={snap.commands} />
      </main>
    </div>
  );
}

function RemoteCommands({ onSend, log }: { onSend: (target: string, cmd: RemoteCommand) => void; log: Snapshot["commands"] }) {
  const [target, setTarget] = useState("*");
  const [cmd, setCmd] = useState("reload_rules");
  const build = (): RemoteCommand => {
    switch (cmd) {
      case "lookup_http":
        return { cmd: "set_lookup_backend", args: { backend: "http" } };
      case "lookup_terminal":
        return { cmd: "set_lookup_backend", args: { backend: "terminal" } };
      default:
        return { cmd } as RemoteCommand;
    }
  };
  return (
    <section>
      <h2>Remote commands</h2>
      <div className="row">
        <input value={target} onChange={(e) => setTarget(e.target.value)} placeholder="instance id or *" />
        <select value={cmd} onChange={(e) => setCmd(e.target.value)}>
          <option value="reload_rules">reload rules</option>
          <option value="lookup_http">lookups via http</option>
          <option value="lookup_terminal">lookups via terminal</option>
          <option value="become_publisher">become publisher</option>
          <option value="resubscribe">resubscribe</option>
        </select>
        <button onClick={() => onSend(target, build())}>Send</button>
      </div>
      <ul className="log">
        {log.map((c, i) => (
          <li key={i}>
            {fmtTime(c.at)} · {c.from}: {c.command.cmd} → {c.result}
          </li>
        ))}
        {log.length === 0 && <li className="empty">No commands received</li>}
      </ul>
    </section>
  );
}
