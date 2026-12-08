#![no_std]
use soroban_sdk::{Address, BytesN, Env, contract, contractevent, contractimpl};

/// v2 renames the event and adds a field, so decoding proves which spec was used.
#[contractevent(topics = ["transfer"])]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransferV2 {
    #[topic]
    pub from: Address,
    #[topic]
    pub to: Address,
    pub amount: i128,
    pub fee: u32,
}

#[contract]
pub struct Events;

#[contractimpl]
impl Events {
    pub fn emit(env: Env, from: Address, to: Address, amount: i128) {
        TransferV2 { from, to, amount, fee: 25 }.publish(&env);
    }

    pub fn upgrade(env: Env, wasm_hash: BytesN<32>) {
        env.deployer().update_current_contract_wasm(wasm_hash);
    }
}
