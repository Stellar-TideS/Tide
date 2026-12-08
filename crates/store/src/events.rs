//! Event queries with keyset pagination.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Postgres, QueryBuilder};
use tide_core::{ContractAddress, EventPosition, MAX_TOPICS, Network};

use crate::{Result, Store, StoredEvent, stored_event};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    Asc,
    Desc,
}

/// Filters for [`Store::query_events`]. All set filters must match.
#[derive(Debug, Clone)]
pub struct EventQuery {
    pub network: Network,
    pub contract: Option<ContractAddress>,
    /// Only these contracts (a tenant's); empty matches nothing.
    pub contracts: Option<Vec<ContractAddress>>,
    /// First topic text (`events.name`).
    pub name: Option<String>,
    /// Exact match on a topic position, compared in generic JSON form.
    pub topics: [Option<Value>; MAX_TOPICS],
    pub from_ledger: Option<u32>,
    pub to_ledger: Option<u32>,
    pub from_time: Option<DateTime<Utc>>,
    pub to_time: Option<DateTime<Utc>>,
    /// Exclusive start: events after this position (before it when descending).
    pub after: Option<EventPosition>,
    pub order: Order,
    pub limit: u32,
    pub include_xdr: bool,
}

impl EventQuery {
    pub fn new(network: Network) -> Self {
        Self {
            network,
            contract: None,
            contracts: None,
            name: None,
            topics: Default::default(),
            from_ledger: None,
            to_ledger: None,
            from_time: None,
            to_time: None,
            after: None,
            order: Order::Asc,
            limit: 100,
            include_xdr: false,
        }
    }
}

impl Store {
    pub async fn query_events(&self, q: &EventQuery) -> Result<Vec<StoredEvent>> {
        query_events_in(self.pool(), q).await
    }

    /// Position of the newest stored event on a network.
    pub async fn latest_position(&self, network: Network) -> Result<Option<EventPosition>> {
        let q = EventQuery {
            order: Order::Desc,
            limit: 1,
            ..EventQuery::new(network)
        };
        Ok(self
            .query_events(&q)
            .await?
            .first()
            .map(StoredEvent::position))
    }
}

/// Runs an event query on any connection or transaction.
pub(crate) async fn query_events_in<'e, E>(exec: E, q: &EventQuery) -> Result<Vec<StoredEvent>>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let mut b: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT network, ledger, tx_index, event_index, op_index, stage, contract_id,
                tx_hash, tx_successful, close_time, event_type, name, topics, data,
                decode_mode, fields, spec_event, wasm_hash, ",
    );
    b.push(if q.include_xdr {
        "event_xdr"
    } else {
        "NULL::bytea AS event_xdr"
    });
    b.push(" FROM events WHERE network = ");
    b.push_bind(q.network.as_str());
    if let Some(c) = &q.contract {
        b.push(" AND contract_id = ")
            .push_bind(c.as_str().to_owned());
    }
    if let Some(cs) = &q.contracts {
        let ids: Vec<String> = cs.iter().map(|c| c.as_str().to_owned()).collect();
        b.push(" AND contract_id = ANY(").push_bind(ids).push(")");
    }
    if let Some(n) = &q.name {
        b.push(" AND name = ").push_bind(n.clone());
    }
    for (i, t) in q.topics.iter().enumerate() {
        if let Some(t) = t {
            // `i` is a loop index, never user input.
            b.push(format_args!(" AND topics -> {i} = "))
                .push_bind(t.clone());
        }
    }
    if let Some(l) = q.from_ledger {
        b.push(" AND ledger >= ").push_bind(i64::from(l));
    }
    if let Some(l) = q.to_ledger {
        b.push(" AND ledger <= ").push_bind(i64::from(l));
    }
    if let Some(t) = q.from_time {
        b.push(" AND close_time >= ").push_bind(t);
    }
    if let Some(t) = q.to_time {
        b.push(" AND close_time <= ").push_bind(t);
    }
    let (cmp, dir) = match q.order {
        Order::Asc => (">", "ASC"),
        Order::Desc => ("<", "DESC"),
    };
    if let Some(p) = q.after {
        b.push(format_args!(" AND (ledger, tx_index, event_index) {cmp} ("))
            .push_bind(i64::from(p.ledger))
            .push(", ")
            .push_bind(i32::try_from(p.tx_index).unwrap_or(i32::MAX))
            .push(", ")
            .push_bind(i32::try_from(p.event_index).unwrap_or(i32::MAX))
            .push(")");
    }
    b.push(format_args!(
        " ORDER BY ledger {dir}, tx_index {dir}, event_index {dir} LIMIT "
    ))
    .push_bind(i64::from(q.limit));
    let rows = b.build().fetch_all(exec).await?;
    rows.iter().map(stored_event).collect()
}
