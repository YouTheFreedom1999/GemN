#![cfg(feature = "rpc")]
use gemn::{
    Context, Error, Event, Model, Options, Placement, Session, Simulation,
    rpc::{self, Access},
};
use serde_json::{Value, json};
struct Counter(u64);
impl Model<u8> for Counter {
    fn on_event(&mut self, _: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        self.0 += batch.len() as u64;
        Ok(())
    }
    fn inspect(&self, out: &mut dyn FnMut(&str, u64, bool)) {
        out("count", self.0, true);
    }
    fn debug_write(&mut self, _: &str, n: u64) -> Result<(), Error> {
        self.0 = n;
        Ok(())
    }
}
fn session() -> Session<u8> {
    let mut sim = Simulation::new();
    sim.add("a", Placement::new(0, 0), Counter(0));
    sim.add("b", Placement::new(1, 0), Counter(0));
    for t in [0, 3, 7] {
        sim.inject(0, 0, t, 0).unwrap();
    }
    sim.start(Options {
        workers: 2,
        ..Default::default()
    })
    .unwrap()
}
fn invoke(s: &mut Session<u8>, access: Access, method: &str, p: Value) -> Value {
    let r = rpc::request(
        s,
        access,
        &json!({"jsonrpc":"2.0","id":"x","method":method,"params":p}),
    )
    .unwrap();
    assert_eq!(r["id"], "x");
    assert_ne!(r.get("result").is_some(), r.get("error").is_some());
    r
}

#[test]
fn rights_are_granted_by_the_host_and_edits_are_logged() {
    let mut s = session();
    let p = json!({"node":0,"field":"count","value":41});
    for a in [Access::ReadOnly, Access::Control] {
        assert_eq!(
            invoke(&mut s, a, "modify", p.clone())["error"]["code"],
            -32001
        );
    }
    assert_eq!(
        invoke(&mut s, Access::ReadOnly, "step", json!({}))["error"]["code"],
        -32001
    );
    assert_eq!(s.now(), 0);
    assert!(s.edits().is_empty());
    assert_eq!(
        invoke(&mut s, Access::Editable, "modify", p)["result"]["now"],
        0
    );
    assert_eq!(s.edits()[0].after, 41);
    let mut call = |name: &str, p| invoke(&mut s, Access::Control, name, p);
    assert_eq!(call("resize", json!({"workers":1}))["result"]["workers"], 1);
    assert_eq!(call("step", json!({}))["result"]["now"], 1);
    assert_eq!(
        call("inspect", json!({"node":0}))["result"]["count"]["value"],
        42
    );
    for p in [
        json!({"delta":-1}),
        json!({"delta":"4"}),
        json!({"delta":1,"admin":true}),
        json!([]),
    ] {
        assert_eq!(call("run_for", p)["error"]["code"], -32602);
    }
    assert_eq!(call("system", json!({}))["error"]["code"], -32601);
    assert_eq!(s.now(), 1);
    assert_eq!(s.resume().unwrap().events, 3);
}

#[test]
fn framed_rpc_rejects_malformed_and_oversize_requests_without_advancing() {
    let mut s = session();
    let input = br#"{bad
[]
{"jsonrpc":"2.0","method":"step"}
{"jsonrpc":"2.0","method":"status","id":7}
"#;
    let mut out = Vec::new();
    rpc::serve(&mut s, Access::Control, &input[..], &mut out).unwrap();
    let replies = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(replies.len(), 3);
    assert_eq!(replies[0]["error"]["code"], -32700);
    assert_eq!(replies[1]["error"]["code"], -32600);
    assert_eq!(replies[2]["result"]["now"], 0);
    assert_eq!(replies[2]["id"], 7);
    assert!(rpc::serve(&mut s, Access::Control, &vec![b' '; 65537][..], Vec::new()).is_err());
    assert_eq!(s.now(), 0);
}

#[cfg(feature = "trace")]
#[test]
fn exact_breakpoint_and_query_can_share_one_session() {
    let mut s = session();
    let mut call = |name: &str, p| invoke(&mut s, Access::Control, name, p);
    assert!(
        call("trace_ring", json!({"capacity":65537}))
            .get("error")
            .is_some()
    );
    assert_eq!(
        call("trace_ring", json!({"capacity":32}))["result"]["now"],
        0
    );
    let hit = call(
        "run_until_hit",
        json!({"node":0,"field":"count","value":2,"end":8}),
    );
    assert_eq!(hit["result"], json!({"now":4,"tick":3}));
    assert_eq!(call("trace_off", json!({}))["result"]["now"], 4);
    assert_eq!(call("run_until", json!({"end":8}))["result"]["idle"], true);
    let r = invoke(
        &mut s,
        Access::ReadOnly,
        "trace_query",
        json!({"node":0,"start":3,"end":8}),
    );
    let rows = r["result"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r["now"] == 3));
    assert_eq!(s.resume().unwrap().events, 3);
}
