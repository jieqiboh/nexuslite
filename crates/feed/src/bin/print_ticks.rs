//! Step 1 demo: open a fake terminal session, subscribe to the stream rows,
//! look up the reference rows, and print every event.
//!
//! cargo run -p feed --bin print_ticks -- [--data PATH] [--secs N] [--fast]
//!     [--die-after-ms N] [--stall-after-ms N] [--quota N]

use std::collections::HashMap;
use std::time::{Duration, Instant};

use feed::{load_instruments, Event, Options, Session};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut data = String::from("data/data.json");
    let mut secs = 10u64;
    let mut opts = Options::default();

    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut val = || args.next().ok_or_else(|| format!("{a} needs a value"));
        match a.as_str() {
            "--data" => data = val()?,
            "--secs" => secs = val()?.parse()?,
            "--fast" => {
                opts.tick_min = Duration::from_millis(100);
                opts.tick_max = Duration::from_millis(300);
            }
            "--die-after-ms" => opts.die_after = Some(Duration::from_millis(val()?.parse()?)),
            "--stall-after-ms" => opts.stall_after = Some(Duration::from_millis(val()?.parse()?)),
            "--quota" => opts.lookup_quota = Some(val()?.parse()?),
            other => return Err(format!("unknown argument {other}").into()),
        }
    }

    opts.instruments = load_instruments(&data)?;
    let mut session = Session::new(&opts)?;

    // corr_id -> label, the way the subscription manager will map ids back to topics.
    let mut labels: HashMap<u64, String> = HashMap::new();
    let mut next_id = 1u64;
    let mut follow = |s: &mut Session, stream: bool, ticker: &str, field: &str| -> Result<(), feed::FeedError> {
        let id = next_id;
        next_id += 1;
        labels.insert(id, format!("{ticker} {field}"));
        if stream { s.subscribe(id, ticker, field) } else { s.request(id, ticker, field) }
    };
    follow(&mut session, true, "USSFVF1 TRSO Curncy", "LAST_PRICE")?;
    follow(&mut session, true, "USSFVF2 TRSO Curncy", "LAST_PRICE")?;
    follow(&mut session, true, "NOPE Curncy", "LAST_PRICE")?; // shows a subscription failure
    follow(&mut session, false, "USSFVF1 TRSO Curncy", "PX_YEST_CLOSE")?;
    follow(&mut session, false, "USSFVF1 TRSO Curncy", "MATURITY")?;

    let label = |id: &u64| labels.get(id).cloned().unwrap_or_else(|| format!("#{id}"));
    let stop = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < stop {
        match session.next_event(Duration::from_millis(500)) {
            Ok(Event::Data(t)) => println!("TICK     {:<36} {:>8.3}  ts={}", label(&t.corr_id), t.value, t.ts),
            Ok(Event::Response { corr_id, result: Ok(l) }) => {
                println!("RESPONSE {:<36} {:>8}  ts={}", label(&corr_id), l.text, l.ts)
            }
            Ok(Event::Response { corr_id, result: Err(e) }) => println!("RESPONSE {:<36} error: {e}", label(&corr_id)),
            Ok(Event::Status { corr_id, result, text, .. }) => {
                let who = corr_id.map_or_else(|| "session".to_string(), |id| label(&id));
                match result {
                    Ok(()) => println!("STATUS   {who:<36} {text}"),
                    Err(e) => println!("STATUS   {who:<36} {text}: {e}"),
                }
            }
            Ok(Event::Timeout) => println!("TIMEOUT  (no events in 500 ms)"),
            Err(e) => {
                println!("ERROR    {e}");
                if e.is_fatal() {
                    break;
                }
            }
        }
    }
    Ok(())
}
