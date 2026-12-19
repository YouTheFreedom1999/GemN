//! Local, synchronous, newline-framed JSON-RPC 2.0 subset for a paused session.
//! The embedding process chooses access once. No network listener or file paths.
use crate::{Error, Session};
use serde::{Deserialize, de};
use serde_json::{Value, json};
use std::io::{self, BufRead, Read, Write};

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    #[default]
    ReadOnly,
    /// Run, resize, and reconfigure trace, without field edits.
    Control,
    /// Only grant this in a private, disposable simulation process.
    Editable,
}

fn number(p: &Value, key: &str) -> Result<u64, Error> {
    p[key]
        .as_u64()
        .ok_or_else(|| Error::Invalid(format!("expected unsigned integer {key}")))
}
fn index(p: &Value, key: &str) -> Result<usize, Error> {
    usize::try_from(number(p, key)?).map_err(|_| Error::Overflow)
}
fn field(p: &Value) -> Result<&str, Error> {
    p["field"]
        .as_str()
        .ok_or_else(|| Error::Invalid("expected field name".into()))
}

fn status<M: Send>(s: &Session<M>) -> Value {
    json!({"now":s.now(),"next_due":s.next_due(),"idle":s.is_idle(),"workers":s.plan().workers,"failed":s.poisoned})
}

fn run<M: Send>(s: &mut Session<M>, method: &str, p: &Value) -> Result<Value, Error> {
    match method {
        "status" => return Ok(status(s)),
        "models" => return Ok(json!(s.plan().names)),
        "inspect" => {
            let mut result = json!({});
            for (name, f) in s.inspect(index(p, "node")?)? {
                result[name] = json!({"value":f.value,"writable":f.writable});
            }
            return Ok(result);
        }
        "modify" => s.modify(index(p, "node")?, field(p)?, number(p, "value")?)?,
        "step" => s.step()?,
        "run_until" => s.run_until(number(p, "end")?)?,
        "run_for" => s.run_for(number(p, "delta")?)?,
        "resize" => s.resize(index(p, "workers")?)?,
        #[cfg(feature = "trace")]
        "run_until_hit" => {
            let mut rule =
                crate::trigger::Trigger::when(index(p, "node")?, field(p)?, number(p, "value")?);
            rule.precision = crate::trigger::Precision::Exact;
            let hit = s.run_until_hit(number(p, "end")?, &rule)?;
            return Ok(json!({"tick":hit.map(|h|h.tick),"now":s.now()}));
        }
        #[cfg(feature = "trace")]
        "trace_ring" => {
            let n = index(p, "capacity")?;
            if !(1..=65536).contains(&n) {
                return Err(Error::Invalid("capacity outside 1..=65536".into()));
            }
            s.set_trace(crate::trace::TraceConfig::ring(n))?;
        }
        #[cfg(feature = "trace")]
        "trace_off" => s.close_trace()?,
        #[cfg(feature = "trace")]
        "trace_query" => {
            let (node, start, end) = (index(p, "node")?, number(p, "start")?, number(p, "end")?);
            if node >= s.plan().names.len() || end < start {
                return Err(Error::Invalid("unknown node or reversed range".into()));
            }
            let filter = crate::trace::Filter {
                nodes: vec![node],
                start,
                end: Some(end),
                ..Default::default()
            };
            let out = s.trace_snapshot()?;
            let rows = out.query(&filter)?;
            let event = |e: crate::trace::EventId| json!({"src":e.src,"seq":e.seq});
            let data:Vec<_>=rows.iter().take(256).map(|r|json!({
                "now":r.now,"at":r.at,"round":r.round,"order":r.order,"kind":r.kind,
                "node":r.node,"dst":r.dst,"input":r.input,"out":r.out,
                "event":r.event.map(event),"transaction":r.transaction.map(event),
                "parents":r.parents.iter().copied().map(event).collect::<Vec<_>>(),"fields":r.fields
            })).collect();
            return Ok(
                json!({"rows":data,"truncated":rows.len()>256,"dropped":out.stats.dropped,"overwritten":out.stats.overwritten}),
            );
        }
        _ => unreachable!(),
    }
    Ok(status(s))
}

fn fault(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

/// One request, one optional response. Only named parameters and non-batch
/// messages are supported. Notifications are ignored, never used to mutate.
pub fn request<M: Send>(s: &mut Session<M>, access: Access, msg: &Value) -> Option<Value> {
    let invalid = || Some(fault(&Value::Null, -32600, "invalid request"));
    let Some(method) = msg["method"].as_str() else {
        return invalid();
    };
    if msg["jsonrpc"] != "2.0" {
        return invalid();
    }
    let id = msg.get("id")?;
    if !id.is_string() && !id.is_number() && !id.is_null() {
        return invalid();
    }
    // A misplaced argument on a zero-argument command must not execute it.
    if msg.as_object().is_some_and(|obj| {
        obj.keys()
            .any(|k| !matches!(k.as_str(), "jsonrpc" | "id" | "method" | "params"))
    }) {
        return Some(fault(id, -32600, "unexpected top-level member"));
    }
    let (keys, permission): (&[&str], Access) = match method {
        "status" | "models" => (&[], Access::ReadOnly),
        "inspect" => (&["node"], Access::ReadOnly),
        "step" => (&[], Access::Control),
        "run_for" => (&["delta"], Access::Control),
        "run_until" => (&["end"], Access::Control),
        "resize" => (&["workers"], Access::Control),
        "modify" => (&["node", "field", "value"], Access::Editable),
        #[cfg(feature = "trace")]
        "run_until_hit" => (&["node", "field", "value", "end"], Access::Control),
        #[cfg(feature = "trace")]
        "trace_query" => (&["node", "start", "end"], Access::ReadOnly),
        #[cfg(feature = "trace")]
        "trace_ring" => (&["capacity"], Access::Control),
        #[cfg(feature = "trace")]
        "trace_off" => (&[], Access::Control),
        _ => return Some(fault(id, -32601, "method not found")),
    };
    if permission != Access::ReadOnly && access != Access::Editable && access != permission {
        return Some(fault(id, -32001, "permission denied"));
    }
    let empty = json!({});
    let p = msg.get("params").unwrap_or(&empty);
    if !p
        .as_object()
        .is_some_and(|obj| obj.len() == keys.len() && keys.iter().all(|&key| obj.contains_key(key)))
    {
        return Some(fault(id, -32602, "invalid named parameters"));
    }
    Some(match run(s, method, p) {
        Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
        Err(e) => {
            let code = if matches!(e, Error::Invalid(_) | Error::Overflow) && !s.poisoned {
                -32602
            } else {
                -32000
            };
            fault(id, code, &e.to_string())
        }
    })
}

// Decoding directly into Value would silently replace a duplicate method or
// argument with its last occurrence, possibly changing the operation.
struct Wire(Value);

impl<'de> Deserialize<'de> for Wire {
    fn deserialize<D: de::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(WireVisitor).map(Wire)
    }
}

struct WireVisitor;
impl<'de> de::Visitor<'de> for WireVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JSON with unique object keys")
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut fields = serde_json::Map::new();
        while let Some((key, Wire(value))) = map.next_entry::<String, Wire>()? {
            if fields.insert(key, value).is_some() {
                return Err(de::Error::custom("duplicate JSON key"));
            }
        }
        Ok(Value::Object(fields))
    }

    fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(Wire(value)) = seq.next_element()? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
}

/// Serve one trusted input stream. EOF returns the paused session to its owner.
pub fn serve<M: Send>(
    s: &mut Session<M>,
    access: Access,
    mut input: impl BufRead,
    mut output: impl Write,
) -> io::Result<()> {
    const LIMIT: u64 = 65536;
    let mut line = Vec::new();
    loop {
        line.clear();
        let n = input
            .by_ref()
            .take(LIMIT + 1)
            .read_until(b'\n', &mut line)?;
        if n == 0 {
            return Ok(());
        }
        if n as u64 > LIMIT {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "RPC line exceeds 64 KiB",
            ));
        }
        let reply = match serde_json::from_slice(&line) {
            Ok(Wire(msg)) => request(s, access, &msg),
            Err(_) => Some(fault(&Value::Null, -32700, "parse error")),
        };
        if let Some(reply) = reply {
            writeln!(output, "{reply}")?;
            output.flush()?;
        }
    }
}
