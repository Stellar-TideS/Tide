//! Types shared by every Tide crate.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// A Stellar network Tide can index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Network {
    Mainnet,
    Testnet,
    /// A standalone network, e.g. `stellar/quickstart --local`.
    Local,
}

impl Network {
    pub const ALL: [Network; 3] = [Network::Mainnet, Network::Testnet, Network::Local];

    /// Stable identifier used in the database and the API.
    pub fn as_str(self) -> &'static str {
        match self {
            Network::Mainnet => "mainnet",
            Network::Testnet => "testnet",
            Network::Local => "local",
        }
    }

    /// Network passphrase, used to confirm an RPC endpoint serves this network.
    pub fn passphrase(self) -> &'static str {
        match self {
            Network::Mainnet => "Public Global Stellar Network ; September 2015",
            Network::Testnet => "Test SDF Network ; September 2015",
            Network::Local => "Standalone Network ; February 2017",
        }
    }
}

impl fmt::Display for Network {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("unknown network {0:?}, expected mainnet, testnet or local")]
pub struct UnknownNetwork(pub String);

impl FromStr for Network {
    type Err = UnknownNetwork;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "mainnet" | "pubnet" | "public" => Ok(Network::Mainnet),
            "testnet" => Ok(Network::Testnet),
            "local" | "standalone" => Ok(Network::Local),
            other => Err(UnknownNetwork(other.to_owned())),
        }
    }
}

/// Where an event was emitted relative to its transaction (CAP-67 stages).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventStage {
    /// Fee charged before any transaction in the ledger applied.
    BeforeAllTxs,
    /// Emitted by an operation.
    Operation,
    /// Emitted after the transaction applied, e.g. fee refunds.
    AfterTx,
    /// Emitted after every transaction in the ledger applied.
    AfterAllTxs,
}

impl EventStage {
    pub fn as_str(self) -> &'static str {
        match self {
            EventStage::BeforeAllTxs => "before_all_txs",
            EventStage::Operation => "operation",
            EventStage::AfterTx => "after_tx",
            EventStage::AfterAllTxs => "after_all_txs",
        }
    }
}

/// The code a contract runs, as recorded in its instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Executable {
    Wasm {
        hash: [u8; 32],
    },
    /// Built-in Stellar Asset Contract; it has no wasm.
    StellarAsset,
    /// CAP-85: the wasm hash is stored by `owner` under the executable tag `tag`.
    /// `hash` is the resolved value, if known.
    ExternalRef {
        owner: String,
        tag: String,
        hash: Option<[u8; 32]>,
    },
    /// No instance was found (not deployed yet, or archived).
    Missing,
}

impl Executable {
    pub fn kind(&self) -> &'static str {
        match self {
            Executable::Wasm { .. } => "wasm",
            Executable::StellarAsset => "stellar_asset",
            Executable::ExternalRef { .. } => "external_ref",
            Executable::Missing => "missing",
        }
    }

    /// The wasm hash that runs, if any.
    pub fn wasm_hash(&self) -> Option<[u8; 32]> {
        match self {
            Executable::Wasm { hash } => Some(*hash),
            Executable::ExternalRef { hash, .. } => *hash,
            Executable::StellarAsset | Executable::Missing => None,
        }
    }
}

/// A contract address (`C...` strkey) validated on construction.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ContractAddress {
    text: String,
    bytes: [u8; 32],
}

impl ContractAddress {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        let text = stellar_strkey::Contract(bytes)
            .to_string()
            .as_str()
            .to_owned();
        Self { text, bytes }
    }

    pub fn as_str(&self) -> &str {
        &self.text
    }

    pub fn bytes(&self) -> &[u8; 32] {
        &self.bytes
    }
}

impl fmt::Display for ContractAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid contract address {0:?}: expected a C... strkey")]
pub struct InvalidContractAddress(pub String);

impl FromStr for ContractAddress {
    type Err = InvalidContractAddress;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let c = stellar_strkey::Contract::from_string(s.trim())
            .map_err(|_| InvalidContractAddress(s.to_owned()))?;
        Ok(Self::from_bytes(c.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contract_address_validates() {
        let a: ContractAddress = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4"
            .parse()
            .unwrap();
        assert_eq!(a.bytes(), &[0; 32]);
        assert!(
            "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF"
                .parse::<ContractAddress>()
                .is_err()
        );
        assert!("nope".parse::<ContractAddress>().is_err());
    }

    #[test]
    fn network_round_trips() {
        for n in Network::ALL {
            assert_eq!(n.as_str().parse::<Network>().unwrap(), n);
        }
        assert!("futurenet".parse::<Network>().is_err());
    }
}
