//! Unit tests of the engine: one client against a server played by hand.

use std::collections::BTreeSet;
use std::sync::Arc;

use super::{Engine, ToClient};
use crate::{Op, Path, Plain, Refusal, Value};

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

fn plain_doc(features: &[(&str, i64)]) -> Plain {
    let items = features
        .iter()
        .map(|(id, x)| {
            Plain::Map(vec![
                (Plain::from("id"), Plain::from(*id)),
                (Plain::from("name"), Plain::from("Sketch")),
                (
                    Plain::from("params"),
                    Plain::Map(vec![(Plain::from("x"), Plain::from(*x))]),
                ),
            ])
        })
        .collect();
    Plain::Map(vec![(Plain::from("features"), Plain::Array(items))])
}

fn feature_engine(features: &[(&str, i64)]) -> Engine {
    Engine::new(
        "u.c",
        Value::from_plain(&plain_doc(features)).expect("a document"),
        0,
    )
}

fn change(e: &mut Engine, after: &[(&str, i64)], id: &str) -> super::LocalChange {
    e.local_change(&plain_doc(after), BTreeSet::new(), id, "edit", false, 7)
        .expect("a document")
        .expect("a difference")
}

#[test]
fn local_change_diffs_against_live_and_queues() {
    let mut e = feature_engine(&[]);
    let after = plain_doc(&[("u.c.1", 1)]);
    let lc = e
        .local_change(&after, BTreeSet::new(), "u.c#1", "Sketch", true, 42)
        .unwrap()
        .expect("a change");
    assert_eq!(lc.change.ops.len(), 1);
    assert!(matches!(lc.change.ops[0], Op::Insert { .. }));
    assert_eq!(lc.frame, crate::ClientMsg::Change(lc.change.clone()));
    assert_eq!(e.pending_count(), 1);
    assert_eq!(e.live().to_plain(), after);
    assert_eq!(e.live(), &e.expected_live());
}

#[test]
fn an_unchanged_document_makes_no_change() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let same = e.live().to_plain();
    let out = e
        .local_change(&same, BTreeSet::new(), "u.c#1", "edit", false, 0)
        .unwrap();
    assert!(out.is_none());
    assert_eq!(e.pending_count(), 0);
}

#[test]
fn a_second_change_depends_on_the_first_it_overlaps() {
    let mut e = feature_engine(&[("u.c.1", 1), ("u.c.2", 1)]);
    let first = change(&mut e, &[("u.c.1", 2), ("u.c.2", 1)], "u.c#1");
    let second = change(&mut e, &[("u.c.1", 3), ("u.c.2", 1)], "u.c#2");
    assert_eq!(second.change.depends, vec![first.change.change_id.clone()]);
    let third = change(&mut e, &[("u.c.1", 3), ("u.c.2", 9)], "u.c#3");
    assert!(third.change.depends.is_empty());
}

#[test]
fn undo_sends_the_kept_inverse_with_undo_of() {
    let before = [("u.c.1", 1), ("u.c.2", 1)];
    let mut e = feature_engine(&before);
    let older = change(&mut e, &[("u.c.1", 1), ("u.c.2", 5)], "u.c#1");
    let newer = change(&mut e, &[("u.c.1", 2), ("u.c.2", 5)], "u.c#2");

    let (ops, lc) = e.undo("u.c#3", false, 9).expect("something to undo");
    assert_eq!(lc.change.undo_of, Some(newer.change.change_id.clone()));
    assert_eq!(lc.change.ops, ops);
    assert_eq!(
        e.live().to_plain(),
        plain_doc(&[("u.c.1", 1), ("u.c.2", 5)])
    );

    // The newer change is undone; the next undo takes the older one.
    let (_, lc) = e.undo("u.c#4", false, 9).expect("the older change");
    assert_eq!(lc.change.undo_of, Some(older.change.change_id.clone()));
    assert_eq!(e.live().to_plain(), plain_doc(&before));
    assert!(e.undo("u.c#5", false, 9).is_none());
    assert_eq!(e.live(), &e.expected_live());
}

#[test]
fn redo_is_an_undo_of_the_undo() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    change(&mut e, &[("u.c.1", 2)], "u.c#1");
    let (_, undo) = e.undo("u.c#2", false, 0).unwrap();
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 1)]));
    let (_, redo) = e.redo("u.c#3", false, 0).expect("something to redo");
    assert_eq!(redo.change.undo_of, Some(undo.change.change_id.clone()));
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 2)]));
    assert!(e.redo("u.c#4", false, 0).is_none());
    // The redone edit can be undone again.
    let (_, again) = e.undo("u.c#5", false, 0).unwrap();
    assert_eq!(again.change.undo_of, Some(redo.change.change_id.clone()));
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 1)]));
}

#[test]
fn a_new_change_ends_the_redo_side() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    change(&mut e, &[("u.c.1", 2)], "u.c#1");
    e.undo("u.c#2", false, 0).unwrap();
    change(&mut e, &[("u.c.1", 4)], "u.c#3");
    assert!(e.redo("u.c#4", false, 0).is_none());
}

#[test]
fn the_undo_history_keeps_a_hundred_changes() {
    let mut e = feature_engine(&[("u.c.1", 0)]);
    for n in 1..=105 {
        change(&mut e, &[("u.c.1", n)], &format!("u.c#{n}"));
    }
    let mut undone = 0;
    while e.undo(&format!("u.c#u{undone}"), false, 0).is_some() {
        undone += 1;
    }
    assert_eq!(undone, 100);
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 5)]));
}

#[test]
fn undoing_a_pending_change_then_its_refusal_rolls_back_both() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    let (_, u) = e.undo("u.c#2", false, 0).unwrap();
    assert_eq!(u.change.depends, vec![a.change.change_id.clone()]);

    e.receive_simple(ToClient::Refused {
        change_id: a.change.change_id.clone(),
        refusal: Refusal::TooOld,
    });
    assert_eq!(e.pending_count(), 0);
    assert_eq!(e.live(), e.confirmed());
    // Neither is left in the history; the dropped undo's answer is still expected.
    assert!(e.undo("u.c#3", false, 0).is_none());
    assert!(e.redo("u.c#3", false, 0).is_none());
    e.receive_simple(ToClient::Refused {
        change_id: u.change.change_id,
        refusal: Refusal::Dependency(Arc::from("u.c#1")),
    });
    assert!(!e.has_pending());
}

#[test]
fn a_refused_undo_gives_its_change_back_to_the_history() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    e.receive_simple(ToClient::Accepted {
        change_id: a.change.change_id.clone(),
        seq: 1,
    });
    let (_, u) = e.undo("u.c#2", false, 0).unwrap();
    e.receive_simple(ToClient::Refused {
        change_id: u.change.change_id,
        refusal: Refusal::TooOld,
    });
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 2)]));
    let (_, again) = e.undo("u.c#3", false, 0).expect("undoable again");
    assert_eq!(again.change.undo_of, Some(a.change.change_id));
}

fn accept(e: &mut Engine, c: &super::LocalChange, seq: u64) {
    e.receive_simple(ToClient::Accepted {
        change_id: c.change.change_id.clone(),
        seq,
    });
}

#[test]
fn a_chained_refusal_still_leaves_the_original_undoable() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    accept(&mut e, &a, 1);
    let (_, u) = e.undo("u.c#2", false, 0).unwrap();
    let (_, r) = e.redo("u.c#3", false, 0).unwrap();
    assert_eq!(r.change.command.as_ref(), "redo");
    assert_eq!(r.change.depends, vec![u.change.change_id.clone()]);

    e.receive_simple(ToClient::Refused {
        change_id: u.change.change_id,
        refusal: Refusal::TooOld,
    });
    assert_eq!(e.live(), e.confirmed());
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 2)]));
    let (_, again) = e.undo("u.c#4", false, 0).expect("A is undoable again");
    assert_eq!(again.change.undo_of, Some(a.change.change_id));
}

#[test]
fn a_new_change_during_an_undo_does_not_lose_its_source() {
    let mut e = feature_engine(&[("u.c.1", 1), ("u.c.2", 1), ("u.c.3", 1)]);
    let a = change(&mut e, &[("u.c.1", 2), ("u.c.2", 1), ("u.c.3", 1)], "u.c#1");
    let b = change(&mut e, &[("u.c.1", 2), ("u.c.2", 2), ("u.c.3", 1)], "u.c#2");
    accept(&mut e, &a, 1);
    accept(&mut e, &b, 2);
    let (_, u) = e.undo("u.c#3", false, 0).unwrap();
    // A change made now ends the redo side, where the undo of B was kept.
    change(&mut e, &[("u.c.1", 2), ("u.c.2", 1), ("u.c.3", 9)], "u.c#4");
    e.receive_simple(ToClient::Refused {
        change_id: u.change.change_id,
        refusal: Refusal::TooOld,
    });
    assert_eq!(e.live(), &e.expected_live());
    let (_, again) = e.undo("u.c#5", false, 0).expect("B is undoable again");
    assert_eq!(again.change.undo_of, Some(b.change.change_id));
}

#[test]
fn restoring_entries_never_leaves_a_history_over_the_cap() {
    let mut e = feature_engine(&[("u.c.1", 0), ("u.c.2", 0)]);
    for n in 1..=100 {
        let c = change(&mut e, &[("u.c.1", n), ("u.c.2", 0)], &format!("u.c#{n}"));
        accept(&mut e, &c, n as u64);
    }
    let (_, u1) = e.undo("u.c#u1", false, 0).unwrap();
    e.undo("u.c#u2", false, 0).unwrap();
    // Two changes on something else fill the undo side again to 100.
    change(&mut e, &[("u.c.1", 98), ("u.c.2", 1)], "u.c#101");
    change(&mut e, &[("u.c.1", 98), ("u.c.2", 2)], "u.c#102");
    // The refused undo takes its dependant with it: two entries come back at once.
    e.receive_simple(ToClient::Refused {
        change_id: u1.change.change_id,
        refusal: Refusal::TooOld,
    });
    let mut undone = 0;
    while e.undo(&format!("u.c#x{undone}"), false, 0).is_some() {
        undone += 1;
    }
    assert_eq!(undone, 100);
}
