//! The Concepts pages' code: a small warehouse, specified with stories.
//!
//! Items (one per SKU) receive and reserve stock. Placing an order reserves stock through a
//! policy; a view summarises each SKU from both aggregates; a projection keeps a stock table in
//! D1; a policy asks for a restock on a queue; old history is archived to R2.

use gesta_core::{
    Address, Command, CommandIdError, Cx, DefinitionError, Effects, Envelope, Event, Handles, Json,
    Keys, Millis, Model, Policy, PolicyOf, Projection, ProjectionOf, Queued, SendMeta, Sql,
    Statement, StreamId, View, ViewOf, aggregate,
    bindings::{Binding, BlobStore, Queue, Sqlite},
    check_command_id, derive_id,
};
use gesta_host::{
    CommandRequest, CommandResponse, Domain, HostError, Limits, Receipt, Token,
    watch::{Cursor, Frame, Mode},
};
use gesta_memory::{Faults, Memory, Story};
use gesta_sqlite_migrations::Migration;
use serde::{Deserialize, Serialize};
use serde_json::json;

use ItemEvent::{Received, Reserved};
use OrderEvent::Placed;

// ---------------------------------------------------------------------------------------------
// Bindings
// ---------------------------------------------------------------------------------------------

// ANCHOR: bindings
/// The SQLite database the `StockTable` projection writes to.
pub const WAREHOUSE: Binding<Sqlite> = Binding::new("WAREHOUSE");
/// The queue `LowStock` sends restock requests to.
pub const RESTOCK: Binding<Queue<Restock>> = Binding::new("RESTOCK");
/// The blob store for archived history.
pub const ARCHIVE: Binding<BlobStore> = Binding::new("ARCHIVE");
// ANCHOR_END: bindings

// ---------------------------------------------------------------------------------------------
// Item aggregate
// ---------------------------------------------------------------------------------------------

// ANCHOR: item-events
/// What happens to one SKU's stock.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
#[serde(tag = "type")]
pub enum ItemEvent {
    Received { quantity: u32 },
    Reserved { order: String, quantity: u32, remaining: u32 },
}
// ANCHOR_END: item-events

// ANCHOR: item-commands
#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Available, rejection = StockRejection)]
pub struct Receive {
    pub quantity: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Available, rejection = StockRejection)]
pub struct Reserve {
    pub order: String,
    pub quantity: u32,
}

/// The reply to both: the stock left to reserve.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Available {
    pub available: u32,
}

/// Why an item refused a command.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum StockRejection {
    NoQuantity,
    NotEnough { available: u32, requested: u32 },
}
// ANCHOR_END: item-commands

// ANCHOR: item
/// One SKU's stock. Its id is the SKU.
pub struct Item;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ItemState {
    pub available: u32,
}

#[aggregate(state = ItemState, event = ItemEvent)]
impl Item {
    fn evolve(state: &mut ItemState, event: &ItemEvent) {
        match event {
            ItemEvent::Received { quantity } => {
                state.available = state.available.saturating_add(*quantity);
            }
            ItemEvent::Reserved { remaining, .. } => state.available = *remaining,
        }
    }

    #[handles(reply = available)]
    fn receive(_: &ItemState, command: &Receive) -> Result<Vec<ItemEvent>, StockRejection> {
        if command.quantity == 0 {
            return Err(StockRejection::NoQuantity);
        }
        Ok(vec![ItemEvent::Received { quantity: command.quantity }])
    }

    #[handles(reply = available)]
    fn reserve(state: &ItemState, command: &Reserve) -> Result<Vec<ItemEvent>, StockRejection> {
        if command.quantity == 0 {
            return Err(StockRejection::NoQuantity);
        }
        let Some(remaining) = state.available.checked_sub(command.quantity) else {
            return Err(StockRejection::NotEnough {
                available: state.available,
                requested: command.quantity,
            });
        };
        let order = command.order.clone();
        Ok(vec![ItemEvent::Reserved { order, quantity: command.quantity, remaining }])
    }

    /// The reply to both commands, from the state after their events.
    fn available(state: &ItemState, _: &[ItemEvent]) -> Available {
        Available { available: state.available }
    }
}
// ANCHOR_END: item

// ---------------------------------------------------------------------------------------------
// Order aggregate
// ---------------------------------------------------------------------------------------------

// ANCHOR: order
/// A customer's order for one SKU.
pub struct Order;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
#[serde(tag = "type")]
pub enum OrderEvent {
    Placed { sku: String, quantity: u32, placed_at: Millis },
}

#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(rejection = OrderRejection)]
pub struct Place {
    pub sku: String,
    pub quantity: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum OrderRejection {
    AlreadyPlaced,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct OrderState {
    pub placed: bool,
}

#[aggregate(state = OrderState, event = OrderEvent)]
impl Order {
    fn evolve(state: &mut OrderState, event: &OrderEvent) {
        match event {
            OrderEvent::Placed { .. } => state.placed = true,
        }
    }

    #[handles]
    fn place(
        state: &OrderState,
        command: &Place,
        cx: &Cx,
    ) -> Result<Vec<OrderEvent>, OrderRejection> {
        if state.placed {
            return Err(OrderRejection::AlreadyPlaced);
        }
        // The host's clock, passed in: `decide` never reads one itself.
        let placed_at = cx.now;
        Ok(vec![OrderEvent::Placed {
            sku: command.sku.clone(),
            quantity: command.quantity,
            placed_at,
        }])
    }
}
// ANCHOR_END: order

// ---------------------------------------------------------------------------------------------
// SkuSummary view
// ---------------------------------------------------------------------------------------------

// ANCHOR: view
/// Stock and orders per SKU, from two aggregates' events.
pub struct SkuSummary;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Sku {
    pub available: u32,
    pub orders: u32,
}

impl View for SkuSummary {
    const NAME: &'static str = "SkuSummary";
    type State = Sku;

    fn initial(_sku: &str) -> Sku {
        Sku::default()
    }
}

/// An item's events go to the key of the item's id (the default `keys`): its SKU.
impl ViewOf<Item> for SkuSummary {
    fn evolve(sku: &mut Sku, envelope: &Envelope<ItemEvent>) {
        match &envelope.event {
            ItemEvent::Received { quantity } => {
                sku.available = sku.available.saturating_add(*quantity)
            }
            ItemEvent::Reserved { remaining, .. } => sku.available = *remaining,
        }
    }
}

/// An order's events go to the key of the SKU it orders.
impl ViewOf<Order> for SkuSummary {
    fn keys(envelope: &Envelope<OrderEvent>) -> Keys {
        match &envelope.event {
            OrderEvent::Placed { sku, .. } => Keys::one(sku),
        }
    }

    fn evolve(sku: &mut Sku, envelope: &Envelope<OrderEvent>) {
        match &envelope.event {
            OrderEvent::Placed { .. } => sku.orders = sku.orders.saturating_add(1),
        }
    }
}
// ANCHOR_END: view

// ---------------------------------------------------------------------------------------------
// Policies
// ---------------------------------------------------------------------------------------------

// ANCHOR: fulfilment
/// Reserves stock for every order placed.
pub struct Fulfilment;

impl Policy for Fulfilment {
    const NAME: &'static str = "Fulfilment";
}

impl PolicyOf<Order> for Fulfilment {
    fn react(envelope: &Envelope<OrderEvent>, effects: &mut Effects) {
        match &envelope.event {
            OrderEvent::Placed { sku, quantity, .. } => {
                let order = envelope.stream.id.clone();
                effects.send::<Item, Reserve>(sku, Reserve { order, quantity: *quantity });
            }
        }
    }
}
// ANCHOR_END: fulfilment

// ANCHOR: low-stock
/// Below this many, a reservation asks for a restock.
pub const REORDER_LEVEL: u32 = 3;

/// A message for whoever restocks the warehouse.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Restock {
    pub sku: String,
    pub remaining: u32,
}

pub struct LowStock;

impl Policy for LowStock {
    const NAME: &'static str = "LowStock";
}

impl PolicyOf<Item> for LowStock {
    fn react(envelope: &Envelope<ItemEvent>, effects: &mut Effects) {
        if let ItemEvent::Reserved { remaining, .. } = envelope.event
            && remaining < REORDER_LEVEL
        {
            let sku = envelope.stream.id.clone();
            effects.enqueue(RESTOCK, &Restock { sku, remaining });
        }
    }
}
// ANCHOR_END: low-stock

// ---------------------------------------------------------------------------------------------
// StockTable projection
// ---------------------------------------------------------------------------------------------

// ANCHOR: migrations
/// The warehouse database's schema, applied by the deployment in name order.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        name: "0001_stock.sql",
        sql: "CREATE TABLE stock (sku TEXT PRIMARY KEY, available INTEGER NOT NULL);",
    },
    Migration {
        name: "0002_restocks.sql",
        sql: "CREATE TABLE restocks (id TEXT PRIMARY KEY, sku TEXT NOT NULL, remaining INTEGER NOT NULL);",
    },
];
// ANCHOR_END: migrations

// ANCHOR: projection
/// Every SKU's stock in one table, for listing and searching.
pub struct StockTable;

impl Projection for StockTable {
    const NAME: &'static str = "StockTable";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = WAREHOUSE;
}

impl ProjectionOf<Item> for StockTable {
    fn project(envelope: &Envelope<ItemEvent>, sql: &mut Sql) {
        let sku = envelope.stream.id.as_str();
        match &envelope.event {
            // Not idempotent, and need not be: each event is applied exactly once.
            ItemEvent::Received { quantity } => sql.exec(
                "INSERT INTO stock (sku, available) VALUES (?1, ?2)
                 ON CONFLICT (sku) DO UPDATE SET available = available + ?2",
                [sku.into(), (*quantity).into()],
            ),
            ItemEvent::Reserved { remaining, .. } => sql.exec(
                "UPDATE stock SET available = ?2 WHERE sku = ?1",
                [sku.into(), (*remaining).into()],
            ),
        }
    }
}
// ANCHOR_END: projection

// ANCHOR: record-restock
/// How a queue consumer records a restock request: once, however often the queue delivers it.
pub fn record_restock(message: &Queued<Restock>) -> Statement {
    Statement::new(
        "INSERT INTO restocks (id, sku, remaining) VALUES (?1, ?2, ?3)
         ON CONFLICT (id) DO NOTHING",
        [
            message.id.as_str().into(),
            message.body.sku.as_str().into(),
            message.body.remaining.into(),
        ],
    )
}
// ANCHOR_END: record-restock

// ---------------------------------------------------------------------------------------------
// The model
// ---------------------------------------------------------------------------------------------

// ANCHOR: define-model
/// The warehouse's model, with every definition error. Hosts load this.
pub fn definition() -> Result<Model, Vec<DefinitionError>> {
    Model::builder("Warehouse")
        .archive(ARCHIVE)
        .aggregate::<Item>(Item::handles_all)
        .aggregate::<Order>(Order::handles_all)
        .view::<SkuSummary>(|v| v.of::<Item>().of::<Order>())
        .policy::<Fulfilment>(|p| p.of::<Order>().sends::<Item, Reserve>())
        .policy::<LowStock>(|p| p.of::<Item>().enqueues(RESTOCK))
        .projection::<StockTable>(|p| p.of::<Item>())
        .build()
}
// ANCHOR_END: define-model

/// The model, for tests.
fn model() -> Model {
    definition().unwrap_or_else(|errors| panic!("invalid Warehouse model: {errors:?}"))
}

/// The clock stories run at: 2026-01-01T09:00:00Z.
const NOW: Millis = 1_767_258_000_000;

// ANCHOR: story-helper
/// A story over the warehouse, with its database migrated, at a fixed time (`NOW`).
fn warehouse() -> Story {
    Story::new(model()).with_database(WAREHOUSE, MIGRATIONS).at(NOW)
}
// ANCHOR_END: story-helper

// ANCHOR: helpers
/// The warehouse on the in-memory platform, with its database migrated.
fn memory() -> Memory {
    let memory = Memory::new(model());
    memory.migrate(WAREHOUSE.name(), MIGRATIONS).unwrap();
    memory
}

/// A command as a client sends it, under `command_id`.
fn request<C: Command>(command_id: &str, command: C) -> CommandRequest {
    CommandRequest {
        command: C::NAME.into(),
        payload: serde_json::to_value(command).unwrap(),
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

/// Send `command` to aggregate `A`'s instance `id` under `command_id`, as a client would, and
/// return the receipt of the accepted command.
fn send<A: Handles<C>, C: Command>(
    memory: &Memory,
    id: &str,
    command_id: &str,
    command: C,
) -> Receipt {
    match memory.send(&Address::aggregate(A::NAME, id), &request(command_id, command)).unwrap() {
        CommandResponse::Accepted { receipt } => receipt,
        other => panic!("{command_id} was not accepted: {other:?}"),
    }
}
// ANCHOR_END: helpers

// ---------------------------------------------------------------------------------------------
// Models and objects
// ---------------------------------------------------------------------------------------------

#[test]
fn the_model_is_valid() {
    assert!(definition().is_ok());
}

#[test]
fn definition_errors_are_reported_together() {
    // ANCHOR: definition-errors
    let errors = Model::builder("Warehouse")
        .aggregate::<Item>(|a| a) // handles no commands
        .view::<SkuSummary>(|v| v.of::<Item>().of::<Order>()) // Order is not registered
        .policy::<Fulfilment>(|p| p.of::<Order>().sends::<Item, Reserve>())
        .build()
        .unwrap_err();
    let errors: Vec<String> = errors.iter().map(ToString::to_string).collect();
    assert_eq!(
        errors,
        [
            "aggregate Item handles no commands",
            "view SkuSummary consumes Order, which is not registered in the model",
            "policy Fulfilment consumes Order, which is not registered in the model",
            "policy Fulfilment declares it sends Reserve to Item, which does not handle it",
        ]
    );
    // ANCHOR_END: definition-errors
}

#[test]
fn the_manifest_says_what_a_deployment_needs() {
    // ANCHOR: manifest
    let manifest = model().manifest();
    assert_eq!(manifest.class_name, "WarehouseDomain");
    assert_eq!(manifest.binding, "DOMAIN");
    assert_eq!(
        serde_json::to_value(&manifest.aggregates).unwrap(),
        json!([
            { "name": "Item", "state_rev": 1, "commands": ["Receive", "Reserve"] },
            { "name": "Order", "state_rev": 1, "commands": ["Place"] },
        ])
    );
    assert_eq!(manifest.views, ["SkuSummary"]);
    assert_eq!(manifest.policies, ["Fulfilment", "LowStock"]);
    assert_eq!(manifest.projections, ["StockTable"]);
    // ANCHOR_END: manifest
}

#[test]
fn every_object_has_a_name() {
    // ANCHOR: object-names
    let model = model();
    let item = Address::aggregate("Item", "sku-1");
    assert_eq!(model.object_name(&item), "Warehouse.agg:Item/sku-1");
    let summary = Address::view("SkuSummary", "sku-1");
    assert_eq!(model.object_name(&summary), "Warehouse.view:SkuSummary/sku-1");
    let fulfilment = Address::policy("Fulfilment", "o-1");
    assert_eq!(model.object_name(&fulfilment), "Warehouse.policy:Fulfilment/o-1");
    // A key may contain `/`.
    let order = Address::aggregate("Order", "2026/o-7");
    assert_eq!(model.object_name(&order), "Warehouse.agg:Order/2026/o-7");
    assert_eq!(model.parse_object_name("Warehouse.agg:Order/2026/o-7"), Some(order));
    // ANCHOR_END: object-names
}

// ---------------------------------------------------------------------------------------------
// Aggregates
// ---------------------------------------------------------------------------------------------

#[test]
fn an_item_reserves_what_it_has() {
    // ANCHOR: aggregate-story
    warehouse()
        .given::<Item>("sku-1", [Received { quantity: 5 }])
        .when::<Item, Reserve>("sku-1", Reserve { order: "o-1".into(), quantity: 2 })
        .then_reply(Available { available: 3 })
        .then_events::<Item>("sku-1", [Reserved { order: "o-1".into(), quantity: 2, remaining: 3 }])
        .when::<Item, Reserve>("sku-1", Reserve { order: "o-2".into(), quantity: 4 })
        .then_rejected(StockRejection::NotEnough { available: 3, requested: 4 })
        .then_events::<Item>("sku-1", []);
    // ANCHOR_END: aggregate-story
}

#[test]
fn a_command_id_takes_effect_once() {
    // ANCHOR: resend
    let reserve = |quantity| Reserve { order: "o-1".into(), quantity };
    warehouse()
        .given::<Item>("sku-1", [Received { quantity: 5 }])
        .when_as::<Item, Reserve>("reserve-o-1", "sku-1", reserve(2))
        .then_reply(Available { available: 3 })
        .then_events::<Item>("sku-1", [Reserved { order: "o-1".into(), quantity: 2, remaining: 3 }])
        // The same command under the same id: the first receipt, and no new event.
        .when_as::<Item, Reserve>("reserve-o-1", "sku-1", reserve(2))
        .then_duplicate()
        .then_events::<Item>("sku-1", [])
        // A different command under the same id: refused.
        .when_as::<Item, Reserve>("reserve-o-1", "sku-1", reserve(3))
        .then_command_id_reused();
    // ANCHOR_END: resend
}

#[test]
fn a_rejected_command_is_decided_again() {
    // Rejections are not stored: the same id, resent once there is stock, is accepted.
    warehouse()
        .given::<Item>("sku-1", [Received { quantity: 1 }])
        .when_as::<Item, Reserve>("r-1", "sku-1", Reserve { order: "o-1".into(), quantity: 2 })
        .then_rejected(StockRejection::NotEnough { available: 1, requested: 2 })
        .when::<Item, Receive>("sku-1", Receive { quantity: 1 })
        .then_reply(Available { available: 2 })
        .then_events::<Item>("sku-1", [Received { quantity: 1 }])
        .when_as::<Item, Reserve>("r-1", "sku-1", Reserve { order: "o-1".into(), quantity: 2 })
        .then_reply(Available { available: 0 })
        .then_events::<Item>("sku-1", [Reserved { order: "o-1".into(), quantity: 2, remaining: 0 }])
        .then_enqueued(RESTOCK, [Restock { sku: "sku-1".into(), remaining: 0 }]);
}

#[test]
fn callers_cannot_use_the_reserved_prefix() {
    // ANCHOR: command-ids
    assert_eq!(check_command_id("checkout-42/reserve"), Ok(()));
    assert_eq!(check_command_id("~mine"), Err(CommandIdError::Reserved));
    assert_eq!(check_command_id("two words"), Err(CommandIdError::BadCharacter));
    assert_eq!(check_command_id(&"x".repeat(129)), Err(CommandIdError::TooLong(129)));
    // ANCHOR_END: command-ids

    // The object checks them too, before anything else.
    let memory = memory();
    let refused = memory
        .send(&Address::aggregate("Item", "sku-1"), &request("~mine", Receive { quantity: 1 }))
        .unwrap_err();
    assert_eq!(refused, HostError::InvalidCommandId(CommandIdError::Reserved));
}

// ---------------------------------------------------------------------------------------------
// Views
// ---------------------------------------------------------------------------------------------

#[test]
fn a_view_folds_events_from_two_aggregates() {
    // ANCHOR: view-story
    warehouse()
        .given::<Item>("sku-1", [Received { quantity: 5 }])
        .when::<Order, Place>("o-1", Place { sku: "sku-1".into(), quantity: 2 })
        .then_events::<Order>("o-1", [Placed { sku: "sku-1".into(), quantity: 2, placed_at: NOW }])
        // Fulfilment reserved the stock (see Policies).
        .then_events::<Item>("sku-1", [Reserved { order: "o-1".into(), quantity: 2, remaining: 3 }])
        .then_view::<SkuSummary>("sku-1", Sku { available: 3, orders: 1 });
    // ANCHOR_END: view-story
}

#[test]
fn reading_a_view_key() {
    let memory = memory();
    send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    send::<Item, _>(&memory, "sku-1", "receive-2", Receive { quantity: 2 });
    memory.settle().unwrap();
    // ANCHOR: read-view
    let snapshot = memory.read(&Address::view("SkuSummary", "sku-1")).unwrap();
    assert_eq!(snapshot.version, 2); // events applied
    assert_eq!(snapshot.state, json!({ "available": 7, "orders": 0 }));
    // A key no event has reached reads as its initial state.
    let unknown = memory.read(&Address::view("SkuSummary", "sku-9")).unwrap();
    assert_eq!((unknown.version, unknown.state), (0, json!({ "available": 0, "orders": 0 })));
    // ANCHOR_END: read-view
}

// ---------------------------------------------------------------------------------------------
// Policies
// ---------------------------------------------------------------------------------------------

#[test]
fn a_reservation_the_item_refuses() {
    // ANCHOR: policy-rejected
    warehouse()
        .given::<Item>("sku-1", [Received { quantity: 1 }])
        .when::<Order, Place>("o-1", Place { sku: "sku-1".into(), quantity: 2 })
        .then_events::<Order>("o-1", [Placed { sku: "sku-1".into(), quantity: 2, placed_at: NOW }])
        .then_rejected_by::<Item, Reserve>(
            "sku-1",
            StockRejection::NotEnough { available: 1, requested: 2 },
        )
        .then_events::<Item>("sku-1", []);
    // ANCHOR_END: policy-rejected
}

#[test]
fn history_never_triggers_policies() {
    // ANCHOR: history-does-not-react
    // Recorded history: the view counts the order, the policy does not react to it.
    warehouse()
        .given::<Item>("sku-1", [Received { quantity: 5 }])
        .given::<Order>("o-1", [Placed { sku: "sku-1".into(), quantity: 2, placed_at: NOW }])
        .when::<Item, Receive>("sku-1", Receive { quantity: 1 })
        .then_reply(Available { available: 6 })
        .then_events::<Item>("sku-1", [Received { quantity: 1 }])
        .then_view::<SkuSummary>("sku-1", Sku { available: 6, orders: 1 });

    // History made by a command: the policy reacts, and reserves the stock.
    warehouse()
        .given::<Item>("sku-1", [Received { quantity: 5 }])
        .given_command::<Order, Place>("o-1", Place { sku: "sku-1".into(), quantity: 2 })
        .when::<Item, Receive>("sku-1", Receive { quantity: 1 })
        .then_reply(Available { available: 4 })
        .then_events::<Item>("sku-1", [Received { quantity: 1 }])
        .then_view::<SkuSummary>("sku-1", Sku { available: 4, orders: 1 });
    // ANCHOR_END: history-does-not-react
}

#[test]
fn a_policys_commands_have_derived_ids() {
    let memory = memory();
    send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    // ANCHOR: policy-ids
    let mut place = request("place-o-1", Place { sku: "sku-1".into(), quantity: 2 });
    place.meta.correlation_id = "checkout-42".into();
    memory.send(&Address::aggregate("Order", "o-1"), &place).unwrap();
    memory.settle().unwrap();

    let events = memory.events(&StreamId::new("Item", "sku-1")).unwrap();
    let reserved = &events[1].meta;
    // An id in the reserved namespace, derived from the policy, its key and the event.
    assert!(reserved.command_id.starts_with('~'));
    // The correlation id travels from the order to the reservation.
    assert_eq!(reserved.correlation_id, "checkout-42");
    // ANCHOR_END: policy-ids
    assert_eq!(reserved.command_id.len(), 33);
}

#[test]
fn a_redelivered_reaction_takes_effect_once() {
    // Lost acknowledgements make deliveries repeat; the reservation still happens once.
    for seed in 1..=8 {
        warehouse()
            .given::<Item>("sku-1", [Received { quantity: 5 }])
            .with_faults(Faults { seed, fail_delivery: 0.3, lose_ack: 0.4, ..Faults::default() })
            .with_limits(Limits { max_attempts: 100, ..Limits::default() })
            .when::<Order, Place>("o-1", Place { sku: "sku-1".into(), quantity: 2 })
            .then_events::<Order>(
                "o-1",
                [Placed { sku: "sku-1".into(), quantity: 2, placed_at: NOW }],
            )
            .then_events::<Item>(
                "sku-1",
                [Reserved { order: "o-1".into(), quantity: 2, remaining: 3 }],
            );
    }
}

// ---------------------------------------------------------------------------------------------
// Projections
// ---------------------------------------------------------------------------------------------

#[test]
fn the_stock_table_follows_the_items() {
    // ANCHOR: projection-story
    warehouse()
        .given::<Item>("sku-1", [Received { quantity: 5 }])
        .given::<Item>("sku-2", [Received { quantity: 7 }])
        .when::<Item, Reserve>("sku-1", Reserve { order: "o-1".into(), quantity: 2 })
        .then_reply(Available { available: 3 })
        .then_events::<Item>("sku-1", [Reserved { order: "o-1".into(), quantity: 2, remaining: 3 }])
        .then_rows(
            WAREHOUSE,
            "SELECT sku, available FROM stock ORDER BY sku",
            [json!({ "sku": "sku-1", "available": 3 }), json!({ "sku": "sku-2", "available": 7 })],
        );
    // ANCHOR_END: projection-story
}

#[test]
fn the_stock_table_is_right_through_lost_acknowledgements() {
    // ANCHOR: projection-faults
    for seed in 1..=8 {
        warehouse()
            .with_faults(Faults { seed, fail_delivery: 0.3, lose_ack: 0.4, ..Faults::default() })
            .with_limits(Limits { max_attempts: 100, ..Limits::default() })
            .given::<Item>("sku-1", [Received { quantity: 2 }, Received { quantity: 3 }])
            .when::<Item, Receive>("sku-1", Receive { quantity: 4 })
            .then_reply(Available { available: 9 })
            .then_events::<Item>("sku-1", [Received { quantity: 4 }])
            .then_rows(
                WAREHOUSE,
                "SELECT sku, available FROM stock",
                [json!({ "sku": "sku-1", "available": 9 })],
            );
    }
    // ANCHOR_END: projection-faults
}

// ---------------------------------------------------------------------------------------------
// Queues
// ---------------------------------------------------------------------------------------------

#[test]
fn a_low_stock_reservation_asks_for_a_restock() {
    // ANCHOR: enqueue-story
    warehouse()
        .given::<Item>("sku-1", [Received { quantity: 5 }])
        .when::<Item, Reserve>("sku-1", Reserve { order: "o-1".into(), quantity: 3 })
        .then_reply(Available { available: 2 })
        .then_events::<Item>("sku-1", [Reserved { order: "o-1".into(), quantity: 3, remaining: 2 }])
        .then_enqueued(RESTOCK, [Restock { sku: "sku-1".into(), remaining: 2 }]);
    // ANCHOR_END: enqueue-story
}

/// A message as the queue delivered it, decoded as a consumer would.
fn decode(message: &Queued) -> Queued<Restock> {
    serde_json::from_value(serde_json::to_value(message).unwrap()).unwrap()
}

#[test]
fn a_consumer_dedupes_by_message_id() {
    let mut redelivered = false;
    for seed in 1..=8 {
        let memory = memory();
        memory.set_faults(Faults { seed, fail_delivery: 0.3, lose_ack: 0.4, ..Faults::default() });
        memory.set_limits(Limits { max_attempts: 100, ..Limits::default() }).unwrap();
        send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
        send::<Item, _>(
            &memory,
            "sku-1",
            "reserve-1",
            Reserve { order: "o-1".into(), quantity: 4 },
        );
        memory.settle().unwrap();
        // ANCHOR: dedupe
        // The queue may deliver a message more than once, always with the same id.
        let delivered = memory.queue("RESTOCK");
        assert!(delivered.iter().all(|message| message.id == delivered[0].id));
        for message in &delivered {
            let statement = record_restock(&decode(message));
            memory.query("WAREHOUSE", &statement.sql, statement.params).unwrap();
        }
        let rows = memory.query("WAREHOUSE", "SELECT sku, remaining FROM restocks", []).unwrap();
        assert_eq!(rows, [json!({ "sku": "sku-1", "remaining": 1 })]);
        // ANCHOR_END: dedupe
        redelivered |= delivered.len() > 1;
    }
    assert!(redelivered, "no seed redelivered a message");
}

#[test]
fn a_consumer_derives_its_command_ids_from_the_message_id() {
    let memory = memory();
    send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    send::<Item, _>(&memory, "sku-1", "reserve-1", Reserve { order: "o-1".into(), quantity: 4 });
    memory.settle().unwrap();
    let message = decode(&memory.queue("RESTOCK")[0]);
    let sku = Address::aggregate("Item", &message.body.sku);
    // ANCHOR: consumer-command-id
    // A message id is in the reserved namespace: a client may not send it as a command id.
    let refused = memory.send(&sku, &request(&message.id, Receive { quantity: 10 }));
    assert_eq!(refused.unwrap_err(), HostError::InvalidCommandId(CommandIdError::Reserved));
    // Derive one from it instead: the same message always gives the same command id.
    let command_id = derive_id(&[&message.id, "restock"]);
    let first = memory.send(&sku, &request(&command_id, Receive { quantity: 10 })).unwrap();
    let again = memory.send(&sku, &request(&command_id, Receive { quantity: 10 })).unwrap();
    assert!(matches!(again, CommandResponse::Accepted { receipt } if receipt.duplicate));
    // ANCHOR_END: consumer-command-id
    assert!(matches!(first, CommandResponse::Accepted { receipt } if !receipt.duplicate));
}

// ---------------------------------------------------------------------------------------------
// Bindings
// ---------------------------------------------------------------------------------------------

#[test]
fn the_model_lists_the_bindings_it_needs() {
    // ANCHOR: required-bindings
    assert_eq!(
        serde_json::to_value(model().manifest().bindings).unwrap(),
        json!([
            { "name": "ARCHIVE", "kind": "r2", "used_by": ["the history archive"] },
            { "name": "GESTA_TOKEN_KEY", "kind": "store_secret", "used_by": ["consistency tokens"] },
            { "name": "RESTOCK", "kind": "queue", "used_by": ["policy LowStock"] },
            { "name": "WAREHOUSE", "kind": "d1", "used_by": ["projection StockTable"] },
        ])
    );
    // ANCHOR_END: required-bindings
}

#[test]
fn one_name_binds_one_kind_of_resource() {
    // ANCHOR: binding-conflict
    // A queue, misnamed after the database.
    const MISNAMED: Binding<Queue<Restock>> = Binding::new("WAREHOUSE");
    let errors = Model::builder("Warehouse")
        .aggregate::<Item>(Item::handles_all)
        .policy::<LowStock>(|p| p.of::<Item>().enqueues(MISNAMED))
        .projection::<StockTable>(|p| p.of::<Item>())
        .build()
        .unwrap_err();
    assert_eq!(
        errors[0].to_string(),
        "binding WAREHOUSE is used as a queue and as a SQLite database"
    );
    // ANCHOR_END: binding-conflict
}

mod infra {
    use gesta_deploy_cloudflare::DomainWorker;
    use gesta_iac::{Stack, StageAddress};
    use gesta_iac_cloudflare::{Bundle, D1Database, Module, Queue, R2Bucket};

    use super::{ARCHIVE, MIGRATIONS, RESTOCK, WAREHOUSE, model};

    fn signing_key() -> gesta_iac::Secret {
        gesta_iac::Secret::new("WAREHOUSE_TOKEN_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
    }

    /// A stand-in for the Worker's build output, so the test needs no worker-build.
    fn bundle() -> Bundle {
        Bundle {
            main_module: "index.js".into(),
            modules: vec![Module::text("index.js", "export class WarehouseDomain {}")],
            exports: vec!["WarehouseDomain".into()],
        }
    }

    #[test]
    fn a_deployment_must_bind_what_the_model_needs() {
        let mut stack = Stack::new(StageAddress::in_default("warehouse", "dev").unwrap());
        // ANCHOR: bind-in-stack
        let database = stack.add("database", D1Database::default().migrations(MIGRATIONS));
        let restock = stack.add("restock", Queue::default());
        DomainWorker::from_bundle(model().manifest(), bundle())
            .secret("GESTA_TOKEN_KEY", signing_key())
            .d1(WAREHOUSE, &database)
            .queue(RESTOCK, &restock)
            .add(&mut stack, "api");
        assert_eq!(
            stack.errors(),
            [
                "api: the model needs R2 bucket binding ARCHIVE (the history archive); bind it with .r2(..)"
            ]
        );
        // ANCHOR_END: bind-in-stack

        // Bound under the right name, but to the wrong kind of resource.
        let mut stack = Stack::new(StageAddress::in_default("warehouse", "dev").unwrap());
        let database = stack.add("database", D1Database::default().migrations(MIGRATIONS));
        let restock = stack.add("restock", Queue::default());
        DomainWorker::from_bundle(model().manifest(), bundle())
            .secret("GESTA_TOKEN_KEY", signing_key())
            .d1(WAREHOUSE, &database)
            .queue(RESTOCK, &restock)
            .queue("ARCHIVE", &restock)
            .add(&mut stack, "api");
        assert_eq!(
            stack.errors(),
            [
                "api: binding ARCHIVE must be a R2 bucket (the history archive); bind it with .r2(..)"
            ]
        );

        // Everything bound: no errors.
        let mut stack = Stack::new(StageAddress::in_default("warehouse", "dev").unwrap());
        let database = stack.add("database", D1Database::default().migrations(MIGRATIONS));
        let restock = stack.add("restock", Queue::default());
        let archive = stack.add("archive", R2Bucket::default());
        DomainWorker::from_bundle(model().manifest(), bundle())
            .secret("GESTA_TOKEN_KEY", signing_key())
            .d1(WAREHOUSE, &database)
            .queue(RESTOCK, &restock)
            .r2(ARCHIVE, &archive)
            .add(&mut stack, "api");
        assert!(stack.errors().is_empty(), "{:?}", stack.errors());
    }
}

// ---------------------------------------------------------------------------------------------
// Consistency tokens
// ---------------------------------------------------------------------------------------------

#[test]
fn a_read_after_a_token_sees_the_write() {
    let memory = memory();
    // ANCHOR: token
    let receipt = send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    let summary = Address::view("SkuSummary", "sku-1");
    // The view has not applied the event yet...
    assert_eq!(memory.read(&summary).unwrap().version, 0);
    // ...and a read after the receipt's token waits until it has.
    let token = Token::decode(&receipt.token).unwrap();
    let read = memory.read_after(&summary, &token).unwrap();
    assert!(read.caught_up);
    assert_eq!(read.snapshot.state, json!({ "available": 5, "orders": 0 }));
    // ANCHOR_END: token
    assert!(receipt.token.starts_with("ct3."));
}

#[tokio::test]
async fn merged_tokens_wait_for_every_command() {
    let memory = memory();
    // ANCHOR: merge-tokens
    let received = send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    let place = Place { sku: "sku-1".into(), quantity: 2 };
    let placed = send::<Order, _>(&memory, "o-1", "place-o-1", place);
    let left = Token::decode(&received.token).unwrap();
    let right = Token::decode(&placed.token).unwrap();
    let token = memory.merge_tokens(&left, &right).await.unwrap();
    let read = memory.read_after(&Address::view("SkuSummary", "sku-1"), &token).unwrap();
    assert!(read.caught_up);
    assert_eq!(read.snapshot.state["orders"], 1);
    // ANCHOR_END: merge-tokens
}

#[test]
fn a_token_covers_the_commands_own_events_only() {
    let memory = memory();
    send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    memory.settle().unwrap();
    let placed =
        send::<Order, _>(&memory, "o-1", "place-o-1", Place { sku: "sku-1".into(), quantity: 2 });
    let token = Token::decode(&placed.token).unwrap();
    // One mark: SkuSummary/sku-1 must apply Order/o-1's first event. The reservation Fulfilment
    // makes in response is another command, with its own receipt the client never sees.
    let marks: Vec<_> =
        token.marks().map(|m| (m.view, m.key, m.source.to_string(), m.seq)).collect();
    assert_eq!(marks, [("SkuSummary".into(), "sku-1".into(), "Order/o-1".to_string(), 1)]);
    assert_eq!(token.hlc(), placed.hlc);

    // A command whose events reach no view still gets a token: its stamp, with no marks.
    let memory = Memory::new(model_v2());
    let receipt = send::<ItemV2, _>(&memory, "sku-1", "receive-1", Receive { quantity: 1 });
    let token = Token::decode(&receipt.token).unwrap();
    assert_eq!((token.marks().count(), token.hlc()), (0, receipt.hlc));
}

#[test]
fn a_token_over_512_marks_is_issued_overflowed() {
    use gesta_host::{MAX_MARKS, Mark};
    let mut token = Token::new().with_hlc(42);
    for n in 0..=MAX_MARKS {
        let source = StreamId::new("Item", format!("sku-{n}"));
        token.add(Mark { view: "SkuSummary".into(), key: format!("sku-{n}"), source, seq: 1 });
    }
    // Encoding never makes what decoding refuses: the marks that do not fit are dropped, and the
    // token keeps its stamp, flagged as overflowed.
    let read = Token::decode(&token.encode()).expect("an issued token always decodes");
    assert!(read.overflowed());
    assert_eq!(read.hlc(), 42);
    assert_eq!(read.marks().count(), 0);

    assert!(matches!(
        memory().read_after(&Address::view("SkuSummary", "sku-1"), &read),
        Err(gesta_memory::MemoryError::Host(HostError::InvalidToken))
    ));
}

// ---------------------------------------------------------------------------------------------
// Live views
// ---------------------------------------------------------------------------------------------

#[test]
fn a_state_watch_shows_each_state_the_key_reaches() {
    let memory = memory();
    // ANCHOR: watch-state
    let summary = Address::view("SkuSummary", "sku-1");
    let mut watcher = memory.watch(&summary, Mode::State, None, None).unwrap();
    // A key never written opens at its initial state, version 0.
    let first = watcher.next_frame().unwrap().unwrap();
    assert!(matches!(first, Frame::State { version: 0, .. }));
    send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    // The transaction that applies the delivery moves the key: one frame.
    let Some(Frame::State { version, state, .. }) = watcher.next_frame().unwrap() else {
        panic!("a state frame")
    };
    assert_eq!((version, state), (1, json!({ "available": 5, "orders": 0 })));
    // ANCHOR_END: watch-state
}

#[test]
fn an_events_watch_replays_the_log_then_follows() {
    let memory = memory();
    send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    send::<Item, _>(&memory, "sku-1", "receive-2", Receive { quantity: 3 });
    // ANCHOR: watch-events
    let item = Address::aggregate("Item", "sku-1");
    let mut watcher = memory.watch(&item, Mode::Events, None, None).unwrap();
    // The log so far, then `Live` at its end...
    let Some(Frame::Events { entries }) = watcher.next_frame().unwrap() else { panic!() };
    let positions: Vec<u64> = entries.iter().map(|entry| entry.position).collect();
    assert_eq!(positions, [1, 2]);
    assert_eq!(watcher.next_frame().unwrap(), Some(Frame::Live { position: 2 }));
    // ...then each event as it commits.
    send::<Item, _>(&memory, "sku-1", "receive-3", Receive { quantity: 1 });
    let Some(Frame::Events { entries }) = watcher.next_frame().unwrap() else { panic!() };
    assert_eq!(entries.iter().map(|entry| entry.position).collect::<Vec<_>>(), [3]);
    // ANCHOR_END: watch-events
}

#[test]
fn a_watch_resumes_from_its_cursor() {
    let memory = memory();
    let summary = Address::view("SkuSummary", "sku-1");
    // ANCHOR: watch-resume
    let mut watcher = memory.watch(&summary, Mode::State, None, None).unwrap();
    watcher.next_frame().unwrap();
    let cursor = watcher.cursor();
    assert_eq!(cursor, Some(Cursor::State { rev: 1, version: 0, rewrites: 0 }));
    drop(watcher);
    send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    memory.settle().unwrap();
    // A watch opened from the cursor shows only what came after it.
    let mut again = memory.watch(&summary, Mode::State, cursor, None).unwrap();
    let Some(Frame::State { version, .. }) = again.next_frame().unwrap() else { panic!() };
    assert_eq!(version, 1);
    // ANCHOR_END: watch-resume
}

#[test]
fn a_watch_after_a_token_opens_caught_up() {
    let memory = memory();
    // ANCHOR: watch-after
    let receipt = send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    let token = Token::decode(&receipt.token).unwrap();
    let summary = Address::view("SkuSummary", "sku-1");
    let mut watcher = memory.watch(&summary, Mode::State, None, Some(&token)).unwrap();
    // The first frame says whether the key applied what the token lists.
    let Some(Frame::State { caught_up, state, .. }) = watcher.next_frame().unwrap() else {
        panic!("a state frame")
    };
    assert_eq!((caught_up, state["available"].clone()), (Some(true), json!(5)));
    // ANCHOR_END: watch-after
}

// ---------------------------------------------------------------------------------------------
// Revisions and upcasters
// ---------------------------------------------------------------------------------------------

// ANCHOR: state-rev
/// The item, now also counting deliveries: a new state shape, so a new `STATE_REV`.
pub struct ItemV2;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ItemStateV2 {
    pub available: u32,
    pub deliveries: u32,
}

#[aggregate(name = "Item", state = ItemStateV2, event = ItemEvent, state_rev = 2)]
impl ItemV2 {
    fn evolve(state: &mut ItemStateV2, event: &ItemEvent) {
        match event {
            ItemEvent::Received { quantity } => {
                state.available = state.available.saturating_add(*quantity);
                state.deliveries = state.deliveries.saturating_add(1);
            }
            ItemEvent::Reserved { remaining, .. } => state.available = *remaining,
        }
    }

    #[handles(reply = available)]
    fn receive(_: &ItemStateV2, command: &Receive) -> Result<Vec<ItemEvent>, StockRejection> {
        if command.quantity == 0 {
            return Err(StockRejection::NoQuantity);
        }
        Ok(vec![ItemEvent::Received { quantity: command.quantity }])
    }

    fn available(state: &ItemStateV2, _: &[ItemEvent]) -> Available {
        Available { available: state.available }
    }
}
// ANCHOR_END: state-rev

/// The warehouse after the upgrade (only what the revision examples need).
fn model_v2() -> Model {
    Model::builder("Warehouse").aggregate::<ItemV2>(ItemV2::handles_all).build().unwrap()
}

#[test]
fn a_state_rev_bump_refolds_the_state_from_history() {
    // ANCHOR: refold-story
    warehouse()
        .given::<Item>("sku-1", [Received { quantity: 5 }, Received { quantity: 2 }])
        .upgrade(model_v2())
        .when::<ItemV2, Receive>("sku-1", Receive { quantity: 1 })
        .then_reply(Available { available: 8 })
        .then_events::<ItemV2>("sku-1", [Received { quantity: 1 }])
        .then_state::<ItemV2>("sku-1", ItemStateV2 { available: 8, deliveries: 3 });
    // ANCHOR_END: refold-story
}

#[test]
fn a_long_history_refolds_in_the_background() {
    // ANCHOR: background-refold
    let memory = memory();
    // A page of history is `segment_rows` rows: 10 here, 10,000 by default.
    memory.set_limits(Limits { segment_rows: 10, ..Limits::default() }).unwrap();
    for n in 1..=12 {
        send::<Item, _>(&memory, "sku-1", &format!("receive-{n}"), Receive { quantity: 1 });
    }
    memory.settle().unwrap();

    memory.upgrade(model_v2());
    let item = Address::aggregate("Item", "sku-1");
    // More than a page: not refolded within the request. "Not yet" (503), retry in 5 s.
    let refused = memory.read(&item).unwrap_err();
    assert_eq!(refused, HostError::Refolding { through: 0, of: 12 });
    assert_eq!(refused.defer(), Some(5_000));
    // The object's alarm refolds it, a few pages at a time.
    memory.settle().unwrap();
    assert_eq!(memory.read(&item).unwrap().state, json!({ "available": 12, "deliveries": 12 }));
    // ANCHOR_END: background-refold
}

/// The warehouse once `Received` names its supplier.
mod supplied {
    use super::*;

    // ANCHOR: upcaster
    /// Revision 2 of `Received` names the supplier; revision 1 did not.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
    #[serde(tag = "type")]
    pub enum ItemEvent {
        #[event(rev = 2, upcast = [received_v1])]
        Received {
            quantity: u32,
            supplier: String,
        },
        Reserved {
            order: String,
            quantity: u32,
            remaining: u32,
        },
    }

    /// Rev 1 to rev 2: stock received before suppliers were recorded came from an unknown one.
    fn received_v1(mut payload: Json) -> Result<Json, String> {
        let fields = payload.as_object_mut().ok_or("not an object")?;
        fields.insert("supplier".into(), "unknown".into());
        Ok(payload)
    }
    // ANCHOR_END: upcaster

    #[derive(Debug, Clone, Serialize, Deserialize, Command)]
    #[command(rejection = StockRejection)]
    pub struct Deliver {
        pub quantity: u32,
        pub supplier: String,
    }

    #[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
    pub struct Stock {
        pub available: u32,
        pub suppliers: Vec<String>,
    }

    pub struct Item;

    #[aggregate(state = Stock, event = ItemEvent)]
    impl Item {
        fn evolve(stock: &mut Stock, event: &ItemEvent) {
            match event {
                ItemEvent::Received { quantity, supplier } => {
                    stock.available = stock.available.saturating_add(*quantity);
                    stock.suppliers.push(supplier.clone());
                }
                ItemEvent::Reserved { remaining, .. } => stock.available = *remaining,
            }
        }

        #[handles]
        fn deliver(_: &Stock, command: &Deliver) -> Result<Vec<ItemEvent>, StockRejection> {
            let (quantity, supplier) = (command.quantity, command.supplier.clone());
            Ok(vec![ItemEvent::Received { quantity, supplier }])
        }
    }

    pub fn model() -> Model {
        Model::builder("Warehouse").aggregate::<Item>(Item::handles_all).build().unwrap()
    }
}

#[test]
fn history_stored_at_an_older_revision_is_read_in_the_current_shape() {
    use supplied::{Deliver, Item, ItemEvent, Stock};
    // ANCHOR: given-stored
    let then = Story::new(supplied::model())
        // Stored by the old code, at revision 1.
        .given_stored::<Item>("sku-1", "Received", 1, json!({ "type": "Received", "quantity": 5 }))
        .when::<Item, Deliver>("sku-1", Deliver { quantity: 2, supplier: "acme".into() })
        .then_events::<Item>(
            "sku-1",
            [ItemEvent::Received { quantity: 2, supplier: "acme".into() }],
        )
        .then_state::<Item>(
            "sku-1",
            Stock { available: 7, suppliers: vec!["unknown".into(), "acme".into()] },
        );
    // ANCHOR_END: given-stored

    // Storage is never rewritten: the old event is still stored as it was written.
    let stored = then.memory().events(&StreamId::new("Item", "sku-1")).unwrap();
    assert_eq!(
        (stored[0].rev, &stored[0].payload),
        (1, &json!({ "type": "Received", "quantity": 5 }))
    );
    assert_eq!(stored[1].rev, 2);
}

// ---------------------------------------------------------------------------------------------
// History and storage
// ---------------------------------------------------------------------------------------------

#[test]
fn old_history_is_archived_and_read_back() {
    // ANCHOR: archive
    let memory = memory();
    // Keep 5 rows; seal segments of 10 (defaults: 1,000 and 10,000).
    memory.set_limits(Limits { archive_keep: 5, segment_rows: 10, ..Limits::default() }).unwrap();
    for n in 1..=57 {
        send::<Item, _>(&memory, "sku-1", &format!("receive-{n}"), Receive { quantity: 1 });
    }
    memory.settle().unwrap();

    let segments = memory.segments(&Address::aggregate("Item", "sku-1")).unwrap();
    let sealed: Vec<(u64, u64)> = segments.iter().map(|s| (s.first, s.last)).collect();
    assert_eq!(sealed, [(1, 10), (11, 20), (21, 30), (31, 40), (41, 50)]);
    // The whole history reads back in order: the segments, then the rows kept locally.
    let events = memory.events(&StreamId::new("Item", "sku-1")).unwrap();
    assert_eq!(events.iter().map(|e| e.seq).collect::<Vec<_>>(), (1..=57).collect::<Vec<_>>());
    // ANCHOR_END: archive

    let first = &segments[0].key;
    assert!(first.starts_with("Warehouse/"), "{first}");
    assert!(first.ends_with("/events-00000000000000000001-00000000000000000010.jsonl"), "{first}");
    // The view's inbox is archived the same way.
    assert_eq!(memory.segments(&Address::view("SkuSummary", "sku-1")).unwrap().len(), 5);
}

#[test]
fn a_full_object_refuses_writes() {
    // ANCHOR: storage-full
    let memory = memory();
    let item = Address::aggregate("Item", "sku-1");
    send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    // A budget the item is already over.
    memory.set_limits(Limits { storage_budget: 1, ..Limits::default() }).unwrap();
    let refused = memory.send(&item, &request("receive-2", Receive { quantity: 1 })).unwrap_err();
    assert!(matches!(refused, HostError::StorageFull { .. }));
    assert_eq!(refused.defer(), Some(30_000)); // 507, retry in 30 s
    // A command it already accepted is still answered, and reads still work.
    let resent = memory.send(&item, &request("receive-1", Receive { quantity: 5 })).unwrap();
    assert!(matches!(resent, CommandResponse::Accepted { receipt } if receipt.duplicate));
    assert_eq!(memory.read(&item).unwrap().version, 1);
    // ANCHOR_END: storage-full
}

#[test]
fn a_value_over_the_limit_is_refused_whole() {
    // ANCHOR: too-large
    let memory = memory();
    let item = Address::aggregate("Item", "sku-1");
    // 16 bytes: smaller than the event `{"type":"Received","quantity":1}`.
    memory.set_limits(Limits { max_value_bytes: 16, ..Limits::default() }).unwrap();
    let refused = memory.send(&item, &request("receive-1", Receive { quantity: 1 })).unwrap_err();
    assert!(matches!(refused, HostError::TooLarge { .. })); // 413
    assert_eq!(memory.read(&item).unwrap().version, 0); // nothing written
    // ANCHOR_END: too-large
}

// ---------------------------------------------------------------------------------------------
// Ordering
// ---------------------------------------------------------------------------------------------

#[test]
fn an_effect_is_stamped_after_its_cause() {
    let memory = memory();
    // ANCHOR: stamps
    // The item's clock runs 30 s behind the order's.
    memory.set_skew(&Address::aggregate("Item", "sku-1"), -30_000);
    send::<Item, _>(&memory, "sku-1", "receive-1", Receive { quantity: 5 });
    send::<Order, _>(&memory, "o-1", "place-o-1", Place { sku: "sku-1".into(), quantity: 2 });
    memory.settle().unwrap();

    let placed = memory.events(&StreamId::new("Order", "o-1")).unwrap().remove(0).meta;
    let reserved = memory.events(&StreamId::new("Item", "sku-1")).unwrap().remove(1).meta;
    // By wall clock, the reservation happened before the order that caused it...
    assert!(reserved.at < placed.at);
    // ...but its stamp is larger: a cause is always stamped before its effect.
    assert!(reserved.hlc > placed.hlc);
    // ANCHOR_END: stamps
}

#[test]
fn a_client_orders_its_next_command_after_a_receipt() {
    let memory = memory();
    memory.set_skew(&Address::aggregate("Item", "sku-2"), -30_000);
    // ANCHOR: after-receipt
    let place = Place { sku: "sku-1".into(), quantity: 2 };
    let placed = send::<Order, _>(&memory, "o-1", "place-o-1", place);
    // The next command carries the receipt's stamp (over HTTP, the `gesta-after` header).
    let mut receive = request("receive-1", Receive { quantity: 1 });
    receive.meta.after = placed.token;
    let sku_2 = Address::aggregate("Item", "sku-2");
    let CommandResponse::Accepted { receipt } = memory.send(&sku_2, &receive).unwrap() else {
        panic!("expected the command to be accepted")
    };
    assert!(receipt.hlc > placed.hlc);
    // A stamp more than `max_drift` (60 s) ahead of the object's clock is refused.
    memory.set_skew(&sku_2, -120_000);
    receive.meta.command_id = "receive-2".into();
    let refused = memory.send(&sku_2, &receive).unwrap_err();
    assert!(matches!(refused, HostError::ClockDrift { .. })); // 400
    // ANCHOR_END: after-receipt
}

// ---------------------------------------------------------------------------------------------
// A saga that deletes
// ---------------------------------------------------------------------------------------------

mod erasure {
    use std::cell::Cell;

    use gesta_core::{
        Aggregate, Binding, Cx, Envelope, Event, Handles, Keys, Model, ObjectKind, Projection,
        ProjectionOf, RewriteDone, RewriteFailure, RewriteOf, Sql, Steps, When, bindings::Sqlite,
        saga,
    };
    use serde::{Deserialize, Serialize};

    use super::{Address, Memory, request};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
    pub enum Joined {
        Joined { name: String },
    }

    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct Person;

    /// A member, or a request to erase one: the request's `name` is the member's id.
    macro_rules! named {
        ($aggregate:ident, $command:ident) => {
            pub struct $aggregate;

            #[derive(Debug, Serialize, Deserialize, gesta_core::Command)]
            pub struct $command {
                pub name: String,
            }

            impl Aggregate for $aggregate {
                const NAME: &'static str = stringify!($aggregate);
                type State = Person;
                type Event = Joined;

                fn initial() -> Person {
                    Person
                }

                fn evolve(_: &mut Person, _: &Joined) {}
            }

            impl Handles<$command> for $aggregate {
                fn decide(_: &Person, c: &$command, _: &Cx<'_>) -> Result<Vec<Joined>, ()> {
                    Ok(vec![Joined::Joined { name: c.name.clone() }])
                }

                fn reply(_: &Person, _: &[Joined]) {}
            }
        };
    }
    named!(Member, Join);
    named!(Request, Erase);

    const DB: Binding<Sqlite> = Binding::new("DB");

    thread_local! {
        /// Whether [`Directory`]'s bug is still there.
        static BUG: Cell<bool> = const { Cell::new(true) };
    }

    /// Reads members, and panics when one is deleted, until it is fixed.
    struct Directory;

    impl Projection for Directory {
        const NAME: &'static str = "Directory";
        type Database = Sqlite;
        const DATABASE: Binding<Sqlite> = DB;
    }

    impl ProjectionOf<Member> for Directory {
        fn project(_: &Envelope<Joined>, _: &mut Sql) {}
    }

    impl RewriteOf<Member> for Directory {
        fn rewrite(_: &Envelope<Joined>, _: Option<&Envelope<Joined>>, _: &mut Sql) {
            assert!(!BUG.get(), "a bug in Directory");
        }
    }

    // ANCHOR: saga-delete
    /// Deletes the member that a request names.
    pub struct Erasure;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct Erasing {
        member: String,
        failures: u32,
    }

    #[saga(state = Erasing)]
    impl Erasure {
        #[keys(Request)]
        fn keys(e: &Envelope<Joined>) -> Keys {
            Keys::one(&e.stream.id)
        }

        #[start(Request)]
        fn start(e: &Envelope<Joined>, steps: &mut Steps) -> Option<Erasing> {
            let Joined::Joined { name } = &e.event;
            steps.delete::<Member>(name);
            Some(Erasing { member: name.clone(), failures: 0 })
        }

        #[reply(delete = Member)]
        fn deleted(_: &mut Erasing, _: &str, _: &RewriteDone, steps: &mut Steps) {
            steps.finish();
        }

        #[rejected(delete = Member)]
        fn not_deleted(state: &mut Erasing, _: &str, _: &RewriteFailure, steps: &mut Steps) {
            state.failures += 1;
            if state.failures < 5 {
                steps.schedule("again", When::After(600_000));
            }
        }

        #[timeout]
        fn again(state: &mut Erasing, _: &str, steps: &mut Steps) {
            steps.delete::<Member>(&state.member);
        }
    }
    // ANCHOR_END: saga-delete

    fn memory() -> Memory {
        let model = Model::builder("Club")
            .aggregate::<Member>(|a| a.handles::<Join>().deletable())
            .aggregate::<Request>(|a| a.handles::<Erase>())
            .projection::<Directory>(|p| p.of::<Member>().rewrites::<Member>())
            .saga::<Erasure>(Erasure::wire)
            .build()
            .unwrap();
        let memory = Memory::new(model);
        let member = Address::aggregate("Member", "ann");
        memory.send(&member, &request("c1", Join { name: "Ann".into() })).unwrap();
        let asked = Address::aggregate("Request", "r1");
        memory.send(&asked, &request("c2", Erase { name: "ann".into() })).unwrap();
        memory
    }

    fn erasing(memory: &Memory) -> (Erasing, bool) {
        let saga = memory.read(&Address::new(ObjectKind::Saga, "Erasure", "r1")).unwrap();
        (serde_json::from_value(saga.state).unwrap(), saga.finished)
    }

    #[test]
    fn a_saga_deletes_again_until_it_gives_up() {
        BUG.set(true);
        let memory = memory();
        for _ in 0..8 {
            memory.settle().unwrap();
            memory.advance(600_000);
        }
        let (state, finished) = erasing(&memory);
        assert_eq!((state.failures, finished), (5, false));
    }

    #[test]
    fn a_saga_finishes_once_a_delete_does() {
        BUG.set(true);
        let memory = memory();
        memory.settle().unwrap();
        assert_eq!(erasing(&memory).0.failures, 1);
        BUG.set(false);
        memory.advance(600_000);
        memory.settle().unwrap();
        assert_eq!((erasing(&memory).0.failures, erasing(&memory).1), (1, true));
    }
}
