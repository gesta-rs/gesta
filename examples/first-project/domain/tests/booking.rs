// ANCHOR: story
use first_domain::{Availability, Book, Rejection, Seat, SeatEvent, definition};
use gesta_memory::Story;

#[test]
fn a_seat_can_only_be_booked_once() {
    Story::new(definition().unwrap())
        .when::<Seat, Book>("A1", Book {})
        .then_events::<Seat>("A1", [SeatEvent::Booked])
        .then_view::<Availability>("A1", false)
        .then_view::<Availability>("A2", true)
        .when::<Seat, Book>("A1", Book {})
        .then_rejected(Rejection::AlreadyBooked)
        .then_events::<Seat>("A1", []);
}
// ANCHOR_END: story
