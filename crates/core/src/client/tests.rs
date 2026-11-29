//! Unit tests of the engine: one client against a server played by hand.

use std::collections::BTreeSet;
use std::sync::Arc;

use super::{Engine, ToClient};
use crate::{Op, Path, Refusal, Value};

fn path(segments: &[&str]) -> Path {
    segments.iter().map(|s| Arc::from(*s)).collect()
}

fn doc() -> Value {
    Value::Map(
        [
            (Arc::from("a"), Value::Int(0)),
            (Arc::from("b"), Value::Int(0)),
        ]
        .into_iter()
        .collect(),
    )
}

fn set(key: &str, n: i64) -> Vec<Op> {
    vec![Op::Set {
        path: path(&[key]),
        value: Value::Int(n),
    }]
}

fn get(doc: &Value, key: &str) -> Value {
    let Value::Map(m) = doc else { panic!("a map") };
    m.get(key).expect("the key").clone()
}

#[test]
fn an_edit_shows_at_once_and_waits_for_its_answer() {
    let mut e = Engine::new("u1.c1", doc(), 3);
    assert_eq!(e.client_id(), "u1.c1");
    let change = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    assert_eq!(&*change.change_id, "u1.c1#1");
    assert_eq!(&*change.command, "edit");
    assert_eq!(change.base, 3);
    assert_eq!(get(e.live(), "a"), Value::Int(1));
    assert_eq!(get(e.confirmed(), "a"), Value::Int(0));
    assert!(e.has_pending());
    assert_eq!(e.pending_count(), 1);

    e.receive_simple(ToClient::Accepted {
        change_id: change.change_id.clone(),
        seq: 4,
    });
    assert!(!e.has_pending());
    assert_eq!(e.seq(), 4);
    assert_eq!(get(e.confirmed(), "a"), Value::Int(1));
    assert_eq!(e.live(), e.confirmed());
}

#[test]
fn someone_elses_change_goes_under_the_pending_ones() {
    let mut e = Engine::new("u1.c1", doc(), 0);
    e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    e.receive_simple(ToClient::Change {
        seq: 1,
        ops: set("b", 7),
    });
    assert_eq!(get(e.live(), "a"), Value::Int(1));
    assert_eq!(get(e.live(), "b"), Value::Int(7));
    assert_eq!(get(e.confirmed(), "a"), Value::Int(0));
    assert_eq!(e.live(), &e.expected_live());
}

#[test]
fn a_refusal_takes_the_change_and_its_dependants_out() {
    let mut e = Engine::new("u1.c1", doc(), 0);
    let first = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    // Builds on the first (it writes the same path), so it goes with it.
    let second = e.edit(set("a", 2), BTreeSet::new(), "u1.c1#2", "edit");
    let third = e.edit(set("b", 5), BTreeSet::new(), "u1.c1#3", "edit");
    assert_eq!(second.depends, vec![first.change_id.clone()]);
    assert!(third.depends.is_empty());

    e.receive_simple(ToClient::Refused {
        change_id: first.change_id,
        refusal: Refusal::Dependency(Arc::from("x")),
    });
    assert_eq!(get(e.live(), "a"), Value::Int(0));
    assert_eq!(get(e.live(), "b"), Value::Int(5));
    // The server will refuse the dependant too; until then it counts as unanswered.
    assert!(e.has_pending());
    e.receive_simple(ToClient::Refused {
        change_id: second.change_id,
        refusal: Refusal::Dependency(Arc::from("x")),
    });
    assert_eq!(e.pending_count(), 1);
    e.receive_simple(ToClient::Accepted {
        change_id: third.change_id,
        seq: 1,
    });
    assert!(!e.has_pending());
    assert_eq!(e.live(), e.confirmed());
}
