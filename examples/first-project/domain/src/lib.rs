// ANCHOR: seat
use gesta_core::{Command, DefinitionError, Envelope, Event, Model, View, ViewOf, aggregate};
use serde::{Deserialize, Serialize};

pub struct Seat;

#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(rejection = Rejection)]
pub struct Book {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Rejection {
    AlreadyBooked,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
#[serde(tag = "type")]
pub enum SeatEvent {
    Booked,
}

#[aggregate(state = bool, event = SeatEvent)]
impl Seat {
    fn evolve(booked: &mut bool, event: &SeatEvent) {
        match event {
            SeatEvent::Booked => *booked = true,
        }
    }

    #[handles]
    fn book(booked: &bool, _: &Book) -> Result<Vec<SeatEvent>, Rejection> {
        if *booked {
            return Err(Rejection::AlreadyBooked);
        }
        Ok(vec![SeatEvent::Booked])
    }
}
// ANCHOR_END: seat

// ANCHOR: model
pub struct Availability;

impl View for Availability {
    const NAME: &'static str = "Availability";
    type State = bool;

    fn initial(_: &str) -> bool {
        true
    }
}

impl ViewOf<Seat> for Availability {
    fn evolve(available: &mut bool, envelope: &Envelope<SeatEvent>) {
        match &envelope.event {
            SeatEvent::Booked => *available = false,
        }
    }
}

pub fn definition() -> Result<Model, Vec<DefinitionError>> {
    Model::builder("Booking")
        .aggregate::<Seat>(Seat::handles_all)
        .view::<Availability>(|view| view.of::<Seat>().keyed_by_source())
        .build()
}
// ANCHOR_END: model

pub const ACCESS_KEY: &str = "FIRST_ACCESS_KEY";
