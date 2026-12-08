#![no_std]
use soroban_sdk::{
    Address, Bytes, BytesN, Env, Map, String, Symbol, U256, Vec, contract, contractevent,
    contractimpl, contracttype, symbol_short,
};

#[contracttype]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum Tier {
    Bronze = 1,
    Gold = 2,
}

#[contracttype]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    Pause,
    Limit(u128),
    Route(Address, u32),
}

#[contracttype]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Point(pub i32, pub i32);

#[contracttype]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Settings {
    pub owner: Address,
    pub tier: Tier,
    pub action: Action,
    pub cap: u128,
    pub delta: i128,
    pub big: U256,
    pub salt: BytesN<4>,
    pub note: Option<String>,
    pub tags: Vec<Symbol>,
    pub weights: Map<Symbol, u32>,
    pub origin: Point,
    pub at: u64,
}

#[contractevent]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Transfer {
    #[topic]
    pub from: Address,
    #[topic]
    pub to: Address,
    pub amount: i128,
    pub memo: Option<String>,
}

#[contractevent(topics = ["cfg", "set"], data_format = "single-value")]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConfigSet {
    #[topic]
    pub version: u32,
    pub settings: Settings,
}

#[contractevent(data_format = "vec")]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pair {
    pub a: i64,
    pub b: Bytes,
}

#[contract]
pub struct Events;

#[contractimpl]
impl Events {
    pub fn emit(env: Env, from: Address, to: Address, amount: i128) {
        Transfer { from: from.clone(), to: to.clone(), amount, memo: None }.publish(&env);
        Transfer {
            from: from.clone(),
            to: to.clone(),
            amount: -amount,
            memo: Some(String::from_str(&env, "refund")),
        }
        .publish(&env);
        let mut weights = Map::new(&env);
        weights.set(symbol_short!("a"), 1);
        weights.set(symbol_short!("b"), 2);
        ConfigSet {
            version: 3,
            settings: Settings {
                owner: from.clone(),
                tier: Tier::Gold,
                action: Action::Route(to.clone(), 9),
                cap: u128::MAX,
                delta: i128::MIN,
                big: U256::from_parts(&env, u64::MAX, u64::MAX, u64::MAX, u64::MAX),
                salt: BytesN::from_array(&env, &[1, 2, 3, 4]),
                note: None,
                tags: Vec::from_array(&env, [symbol_short!("x"), symbol_short!("y")]),
                weights,
                origin: Point(-1, 2),
                at: u64::MAX,
            },
        }
        .publish(&env);
        Pair { a: -5, b: Bytes::from_array(&env, &[0xde, 0xad]) }.publish(&env);
        Self::legacy(&env, &to, amount);
    }

    /// Calls the deployed contract's own upgrade.
    pub fn upgrade(env: Env, wasm_hash: BytesN<32>) {
        env.deployer().update_current_contract_wasm(wasm_hash);
    }
}

impl Events {
    /// Events published without a spec, as pre-v23 SDKs did.
    #[allow(deprecated)]
    fn legacy(env: &Env, to: &Address, amount: i128) {
        // SEP-41 mint, post-CAP-67 shape: no admin topic.
        env.events().publish((symbol_short!("mint"), to.clone()), amount);
        // Not a token event and not in the spec.
        env.events().publish((symbol_short!("misc"),), 7u32);
    }
}
