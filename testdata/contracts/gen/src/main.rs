//! Runs the test contracts in the SDK test host and prints the events they emit as JSON.
//! Usage: gen <events_v1.wasm> <events_v2.wasm>

use soroban_sdk::testutils::{Address as _, Events as _};
use soroban_sdk::xdr::{Limits, WriteXdr};
use soroban_sdk::{Address, BytesN, Env, IntoVal, Symbol, Val, vec};

fn events(env: &Env) -> Vec<String> {
    env.events()
        .all()
        .events()
        .iter()
        .map(|e| e.to_xdr_base64(Limits::none()).expect("encode event"))
        .collect()
}

fn hex(b: &BytesN<32>) -> String {
    b.to_array().iter().map(|x| format!("{x:02x}")).collect()
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let v1 = std::fs::read(&args[1]).expect("read v1 wasm");
    let v2 = std::fs::read(&args[2]).expect("read v2 wasm");

    let env = Env::default();
    let id = env.register(v1.as_slice(), ());
    let from = Address::generate(&env);
    let to = Address::generate(&env);
    let emit_args = vec![&env, from.into_val(&env), to.into_val(&env), 1000_i128.into_val(&env)];

    env.invoke_contract::<Val>(&id, &Symbol::new(&env, "emit"), emit_args.clone());
    let v1_events = events(&env);

    let v1_hash = env.deployer().upload_contract_wasm(v1.as_slice());
    let v2_hash = env.deployer().upload_contract_wasm(v2.as_slice());
    env.invoke_contract::<Val>(&id, &Symbol::new(&env, "upgrade"), vec![&env, v2_hash.into_val(&env)]);

    env.invoke_contract::<Val>(&id, &Symbol::new(&env, "emit"), emit_args);
    let v2_events = events(&env);

    let q = |v: &[String]| v.iter().map(|s| format!("\"{s}\"")).collect::<Vec<_>>().join(",\n    ");
    println!(
        "{{\n  \"contract_id\": \"{}\",\n  \"from\": \"{}\",\n  \"to\": \"{}\",\n  \"v1_wasm_hash\": \"{}\",\n  \"v2_wasm_hash\": \"{}\",\n  \"v1_events\": [\n    {}\n  ],\n  \"v2_events\": [\n    {}\n  ]\n}}",
        id.to_string(), from.to_string(), to.to_string(), hex(&v1_hash), hex(&v2_hash), q(&v1_events), q(&v2_events)
    );
}
