//! Unit tests of the engine: one client against a server played by hand.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::{Engine, Event, RolledBack};
use crate::wire::Peer;
use crate::{
    Change, ChangeEvent, ClientMsg, Op, Path, Plain, RejectCode, Rules, Seq, ServerMsg, Value,
    apply,
};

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

fn accepted(change_id: &str, seq: Seq) -> ServerMsg {
    ServerMsg::Accepted {
        change_id: Arc::from(change_id),
        seq,
    }
}

fn rejected(change_id: &str, code: RejectCode) -> ServerMsg {
    rejected_with(change_id, code, "")
}

fn rejected_with(change_id: &str, code: RejectCode, message: &str) -> ServerMsg {
    ServerMsg::Rejected {
        change_id: Arc::from(change_id),
        code,
        message: message.to_owned(),
        conflicts: Vec::new(),
        list: None,
    }
}

/// A change event of `client_id`.
fn event(seq: Seq, client_id: &str, change_id: &str, ops: Vec<Op>) -> ChangeEvent {
    ChangeEvent {
        seq,
        client_id: Arc::from(client_id),
        author: client_id.split('.').next().unwrap().to_owned(),
        author_name: "Bob".to_owned(),
        change_id: Arc::from(change_id),
        ops,
        command: Arc::from("edit"),
        undo_of: None,
        reverts: None,
    }
}

/// Someone else's change, as `seq`.
fn remote(seq: Seq, ops: Vec<Op>) -> ServerMsg {
    ServerMsg::Change(event(seq, "u2.c1", &format!("u2.c1#{seq}"), ops))
}

fn welcome(seq: Seq, content: Option<Value>, changes: Option<Vec<ChangeEvent>>) -> ServerMsg {
    ServerMsg::Welcome {
        seq,
        project_id: "p1".to_owned(),
        role: "editor".to_owned(),
        read_only: false,
        read_only_reason: None,
        format_version: None,
        upgradable: false,
        you: Peer {
            client_id: Arc::from("u1.c1"),
            user_id: "u1".to_owned(),
            name: "Ada".to_owned(),
            colour: "#123456".to_owned(),
            read_only: false,
            presence: None,
            draft: None,
        },
        peers: Vec::new(),
        locks: Vec::new(),
        broken: BTreeMap::new(),
        content,
        changes,
    }
}

/// An engine on `doc` at `seq`, after the welcome that gave it (so its changes go out at once).
fn engine(client_id: &str, doc: Value, seq: Seq) -> Engine {
    let mut e = Engine::new(client_id, doc.clone(), seq);
    e.receive(welcome(seq, Some(doc), None));
    e
}

/// Applying `ops` to `before` shows what `after` shows.
fn assert_turns_into(before: &Value, ops: &[Op], after: &Value) {
    let applied = apply(before, ops, &Rules::default(), None).expect("the ops apply");
    assert_eq!(applied.doc.to_plain(), after.to_plain());
}

fn map(pairs: &[(&str, i64)]) -> Value {
    Value::Map(
        pairs
            .iter()
            .map(|(k, v)| (Arc::from(*k), Value::Int(*v)))
            .collect(),
    )
}

#[test]
fn an_edit_shows_at_once_and_waits_for_its_answer() {
    let mut e = engine("u1.c1", doc(), 3);
    assert_eq!(e.client_id(), "u1.c1");
    let change = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    assert_eq!(&*change.change_id, "u1.c1#1");
    assert_eq!(&*change.command, "edit");
    assert_eq!(change.base, 3);
    assert_eq!(get(e.live(), "a"), Value::Int(1));
    assert_eq!(get(e.confirmed(), "a"), Value::Int(0));
    assert!(e.has_pending());
    assert_eq!(e.pending_count(), 1);

    e.receive(accepted(&change.change_id, 4));
    assert!(!e.has_pending());
    assert_eq!(e.seq(), 4);
    assert_eq!(get(e.confirmed(), "a"), Value::Int(1));
    assert_eq!(e.live(), e.confirmed());
}

#[test]
fn someone_elses_change_goes_under_the_pending_ones() {
    let mut e = engine("u1.c1", doc(), 0);
    e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    e.receive(remote(1, set("b", 7)));
    assert_eq!(get(e.live(), "a"), Value::Int(1));
    assert_eq!(get(e.live(), "b"), Value::Int(7));
    assert_eq!(get(e.confirmed(), "a"), Value::Int(0));
    assert_eq!(e.live(), &e.expected_live());
}

#[test]
fn a_refusal_takes_the_change_and_its_dependants_out() {
    let mut e = engine("u1.c1", doc(), 0);
    let first = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    // Builds on the first (it writes the same path), so it goes with it.
    let second = e.edit(set("a", 2), BTreeSet::new(), "u1.c1#2", "edit");
    let third = e.edit(set("b", 5), BTreeSet::new(), "u1.c1#3", "edit");
    assert_eq!(second.depends, vec![first.change_id.clone()]);
    assert!(third.depends.is_empty());

    e.receive(rejected(&first.change_id, RejectCode::Dependency));
    assert_eq!(get(e.live(), "a"), Value::Int(0));
    assert_eq!(get(e.live(), "b"), Value::Int(5));
    // The server will refuse the dependant too; until then it counts as unanswered.
    assert!(e.has_pending());
    e.receive(rejected(&second.change_id, RejectCode::Dependency));
    assert_eq!(e.pending_count(), 1);
    e.receive(accepted(&third.change_id, 1));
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
    engine(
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
    assert_eq!(lc.frame, Some(ClientMsg::Change(lc.change.clone())));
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
fn a_change_of_only_per_user_keys_makes_no_change() {
    let mut e = feature_engine(&[]);
    let mut after = e.live().to_plain();
    let Plain::Map(pairs) = &mut after else {
        panic!("a map")
    };
    for (k, v) in [
        ("mate_counter", Plain::from(4)),
        ("large_assembly_mode", Plain::Boolean(true)),
        ("active_alternate_position", Plain::from("p")),
    ] {
        pairs.push((Plain::from(k), v));
    }
    let out = e
        .local_change(&after, BTreeSet::new(), "u.c#1", "edit", false, 0)
        .unwrap();
    assert!(out.is_none(), "{out:?}");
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

    let (ops, lc) = e
        .undo("u.c#3", false, 9)
        .unwrap()
        .expect("something to undo");
    assert_eq!(lc.change.undo_of, Some(newer.change.change_id.clone()));
    assert_eq!(lc.change.ops, ops);
    assert_eq!(
        e.live().to_plain(),
        plain_doc(&[("u.c.1", 1), ("u.c.2", 5)])
    );

    // The newer change is undone; the next undo takes the older one.
    let (_, lc) = e
        .undo("u.c#4", false, 9)
        .unwrap()
        .expect("the older change");
    assert_eq!(lc.change.undo_of, Some(older.change.change_id.clone()));
    assert_eq!(e.live().to_plain(), plain_doc(&before));
    assert!(e.undo("u.c#5", false, 9).unwrap().is_none());
    assert_eq!(e.live(), &e.expected_live());
}

#[test]
fn redo_is_an_undo_of_the_undo() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    change(&mut e, &[("u.c.1", 2)], "u.c#1");
    let (_, undo) = e.undo("u.c#2", false, 0).unwrap().unwrap();
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 1)]));
    let (_, redo) = e
        .redo("u.c#3", false, 0)
        .unwrap()
        .expect("something to redo");
    assert_eq!(redo.change.undo_of, Some(undo.change.change_id.clone()));
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 2)]));
    assert!(e.redo("u.c#4", false, 0).unwrap().is_none());
    // The redone edit can be undone again.
    let (_, again) = e.undo("u.c#5", false, 0).unwrap().unwrap();
    assert_eq!(again.change.undo_of, Some(redo.change.change_id.clone()));
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 1)]));
}

#[test]
fn a_new_change_ends_the_redo_side() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    change(&mut e, &[("u.c.1", 2)], "u.c#1");
    e.undo("u.c#2", false, 0).unwrap().unwrap();
    change(&mut e, &[("u.c.1", 4)], "u.c#3");
    assert!(e.redo("u.c#4", false, 0).unwrap().is_none());
}

#[test]
fn the_undo_history_keeps_a_hundred_changes() {
    let mut e = feature_engine(&[("u.c.1", 0)]);
    for n in 1..=105 {
        change(&mut e, &[("u.c.1", n)], &format!("u.c#{n}"));
    }
    let mut undone = 0;
    while e
        .undo(&format!("u.c#u{undone}"), false, 0)
        .unwrap()
        .is_some()
    {
        undone += 1;
    }
    assert_eq!(undone, 100);
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 5)]));
}

#[test]
fn undoing_a_pending_change_then_its_refusal_rolls_back_both() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    let (_, u) = e.undo("u.c#2", false, 0).unwrap().unwrap();
    assert_eq!(u.change.depends, vec![a.change.change_id.clone()]);

    e.receive(rejected(&a.change.change_id, RejectCode::Stale));
    assert_eq!(e.pending_count(), 0);
    assert_eq!(e.live(), e.confirmed());
    // Neither is left in the history; the dropped undo's answer is still expected.
    assert!(e.undo("u.c#3", false, 0).unwrap().is_none());
    assert!(e.redo("u.c#3", false, 0).unwrap().is_none());
    e.receive(rejected(&u.change.change_id, RejectCode::Dependency));
    assert!(!e.has_pending());
}

#[test]
fn a_refused_undo_gives_its_change_back_to_the_history() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    e.receive(accepted(&a.change.change_id, 1));
    let (_, u) = e.undo("u.c#2", false, 0).unwrap().unwrap();
    e.receive(rejected(&u.change.change_id, RejectCode::Stale));
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 2)]));
    let (_, again) = e.undo("u.c#3", false, 0).unwrap().expect("undoable again");
    assert_eq!(again.change.undo_of, Some(a.change.change_id));
}

fn accept(e: &mut Engine, c: &super::LocalChange, seq: u64) {
    e.receive(accepted(&c.change.change_id, seq));
}

#[test]
fn a_chained_refusal_still_leaves_the_original_undoable() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    accept(&mut e, &a, 1);
    let (_, u) = e.undo("u.c#2", false, 0).unwrap().unwrap();
    let (_, r) = e.redo("u.c#3", false, 0).unwrap().unwrap();
    assert_eq!(r.change.command.as_ref(), "redo");
    assert_eq!(r.change.depends, vec![u.change.change_id.clone()]);

    e.receive(rejected(&u.change.change_id, RejectCode::Stale));
    assert_eq!(e.live(), e.confirmed());
    assert_eq!(e.live().to_plain(), plain_doc(&[("u.c.1", 2)]));
    let (_, again) = e
        .undo("u.c#4", false, 0)
        .unwrap()
        .expect("A is undoable again");
    assert_eq!(again.change.undo_of, Some(a.change.change_id));
}

#[test]
fn a_new_change_during_an_undo_does_not_lose_its_source() {
    let mut e = feature_engine(&[("u.c.1", 1), ("u.c.2", 1), ("u.c.3", 1)]);
    let a = change(&mut e, &[("u.c.1", 2), ("u.c.2", 1), ("u.c.3", 1)], "u.c#1");
    let b = change(&mut e, &[("u.c.1", 2), ("u.c.2", 2), ("u.c.3", 1)], "u.c#2");
    accept(&mut e, &a, 1);
    accept(&mut e, &b, 2);
    let (_, u) = e.undo("u.c#3", false, 0).unwrap().unwrap();
    // A change made now ends the redo side, where the undo of B was kept.
    change(&mut e, &[("u.c.1", 2), ("u.c.2", 1), ("u.c.3", 9)], "u.c#4");
    e.receive(rejected(&u.change.change_id, RejectCode::Stale));
    assert_eq!(e.live(), &e.expected_live());
    let (_, again) = e
        .undo("u.c#5", false, 0)
        .unwrap()
        .expect("B is undoable again");
    assert_eq!(again.change.undo_of, Some(b.change.change_id));
}

#[test]
fn restoring_entries_never_leaves_a_history_over_the_cap() {
    let mut e = feature_engine(&[("u.c.1", 0), ("u.c.2", 0)]);
    for n in 1..=100 {
        let c = change(&mut e, &[("u.c.1", n), ("u.c.2", 0)], &format!("u.c#{n}"));
        accept(&mut e, &c, n as u64);
    }
    let (_, u1) = e.undo("u.c#u1", false, 0).unwrap().unwrap();
    e.undo("u.c#u2", false, 0).unwrap().unwrap();
    // Two changes on something else fill the undo side again to 100.
    change(&mut e, &[("u.c.1", 98), ("u.c.2", 1)], "u.c#101");
    change(&mut e, &[("u.c.1", 98), ("u.c.2", 2)], "u.c#102");
    // The refused undo takes its dependant with it: two entries come back at once.
    e.receive(rejected(&u1.change.change_id, RejectCode::Stale));
    let mut undone = 0;
    while e
        .undo(&format!("u.c#x{undone}"), false, 0)
        .unwrap()
        .is_some()
    {
        undone += 1;
    }
    assert_eq!(undone, 100);
}

#[test]
fn welcome_with_content_replaces_and_resends_pending() {
    let mut e = Engine::new("u1.c1", doc(), 0);
    assert_eq!(e.hello_last_seq(), None);
    let a = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let b = e.edit(set("b", 2), BTreeSet::new(), "u1.c1#2", "edit");
    let before = e.live().clone();

    let content = map(&[("a", 0), ("b", 0), ("c", 9)]);
    let out = e.receive(welcome(7, Some(content.clone()), None));
    assert_eq!(e.confirmed(), &content);
    assert_eq!(e.seq(), 7);
    assert_eq!(e.hello_last_seq(), Some(7));
    assert_eq!(e.live(), &map(&[("a", 1), ("b", 2), ("c", 9)]));
    assert_eq!(e.live(), &e.expected_live());
    assert_eq!(
        out.send,
        vec![ClientMsg::Change(a.clone()), ClientMsg::Change(b.clone())]
    );
    assert_eq!(out.send, e.resends());
    assert_eq!(
        out.events,
        vec![Event::Welcome {
            replaced: true,
            read_only: false,
            upgradable: false,
            pending: 2
        }]
    );
    assert_turns_into(&before, &out.apply, e.live());
    // The rest of the welcome (peers, locks, ...) is the caller's, without the document.
    let Some(ServerMsg::Welcome {
        content, changes, ..
    }) = out.other
    else {
        panic!("the welcome comes back: {:?}", out.other);
    };
    assert_eq!((content, changes), (None, None));
}

#[test]
fn own_change_in_catch_up_is_settled_once() {
    let mut e = Engine::new("u1.c1", doc(), 4);
    let a = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let out = e.receive(welcome(
        5,
        None,
        Some(vec![event(5, "u1.c1", &a.change_id, a.ops.clone())]),
    ));
    assert_eq!(e.pending_count(), 0);
    assert_eq!(e.seq(), 5);
    assert_eq!(get(e.confirmed(), "a"), Value::Int(1));
    assert_eq!(e.live(), e.confirmed());
    assert!(out.send.is_empty());
    assert!(out.apply.is_empty());
    assert!(out.events.contains(&Event::Accepted {
        change_id: a.change_id.clone(),
        seq: 5
    }));

    // The resend from before the reconnect is answered too: already settled.
    let out = e.receive(accepted(&a.change_id, 5));
    assert_eq!(e.pending_count(), 0);
    assert_eq!(e.seq(), 5);
    assert!(out.apply.is_empty());
    assert!(out.events.is_empty());
    assert_eq!(get(e.confirmed(), "a"), Value::Int(1));
}

#[test]
fn server_error_resends_and_dependents_are_rolled_back() {
    let mut e = engine("u1.c1", doc(), 0);
    let a = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let b = e.edit(set("a", 2), BTreeSet::new(), "u1.c1#2", "edit");
    assert_eq!(b.depends, vec![a.change_id.clone()]);

    let out = e.receive(rejected(&a.change_id, RejectCode::ServerError));
    assert_eq!(out.send, vec![ClientMsg::Change(a.clone())]);
    assert!(out.apply.is_empty());
    assert_eq!(e.pending_count(), 2);
    assert_eq!(get(e.live(), "a"), Value::Int(2));

    let before = e.live().clone();
    let out = e.receive(rejected(&b.change_id, RejectCode::Dependency));
    assert_eq!(e.pending_count(), 1);
    assert_eq!(get(e.live(), "a"), Value::Int(1));
    assert_eq!(e.resends(), vec![ClientMsg::Change(a.clone())]);
    assert_turns_into(&before, &out.apply, e.live());
    assert_eq!(
        out.events,
        vec![Event::Refused {
            change_id: b.change_id.clone(),
            code: RejectCode::Dependency,
            message: String::new(),
            conflicts: Vec::new(),
            rolled_back: vec![RolledBack {
                change_id: b.change_id.clone(),
                command: Arc::from("edit"),
                offline: false,
                at_ms: 0,
            }],
            before,
        }]
    );

    // The resend of A goes in.
    e.receive(accepted(&a.change_id, 1));
    assert!(!e.has_pending());
    assert_eq!(get(e.confirmed(), "a"), Value::Int(1));
}

fn named_doc(features: &[(&str, &str)]) -> Plain {
    let items = features
        .iter()
        .map(|(id, name)| {
            Plain::Map(vec![
                (Plain::from("id"), Plain::from(*id)),
                (Plain::from("name"), Plain::from(*name)),
            ])
        })
        .collect();
    Plain::Map(vec![(Plain::from("features"), Plain::Array(items))])
}

#[test]
fn name_taken_reports_the_name_and_the_document_before() {
    let start = named_doc(&[("f1", "Sketch1")]);
    let mut e = engine("u1.c1", Value::from_plain(&start).unwrap(), 0);
    let mine = named_doc(&[("f1", "Sketch1"), ("u1.c1.1", "Sketch2")]);
    let lc = e
        .local_change(&mine, BTreeSet::new(), "u1.c1#1", "Sketch", true, 42)
        .unwrap()
        .unwrap();
    // Someone else's Sketch2 got in first.
    let theirs = named_doc(&[("f1", "Sketch1"), ("u2.c1.1", "Sketch2")]);
    let insert = crate::diff(e.confirmed(), &theirs).unwrap();
    e.receive(remote(1, insert));
    let before = e.live().clone();

    let out = e.receive(rejected_with(
        &lc.change.change_id,
        RejectCode::NameTaken,
        "the name Sketch2 is taken",
    ));
    assert_eq!(
        out.events,
        vec![Event::NameTaken {
            list: Arc::from("features"),
            name: Arc::from("Sketch2"),
            rolled_back: vec![RolledBack {
                change_id: lc.change.change_id.clone(),
                command: Arc::from("Sketch"),
                offline: true,
                at_ms: 42,
            }],
            before: before.clone(),
        }]
    );
    assert_eq!(e.pending_count(), 0);
    assert_eq!(e.live().to_plain(), theirs);
    assert_turns_into(&before, &out.apply, e.live());
}

/// A document with the lists `features`, `components` and `mates`, holding the items (list, id,
/// name) of `items`.
fn lists_doc(items: &[(&str, &str, &str)]) -> Plain {
    Plain::Map(
        ["features", "components", "mates"]
            .into_iter()
            .map(|key| {
                let items = items
                    .iter()
                    .filter(|(list, _, _)| *list == key)
                    .map(|(_, id, name)| {
                        Plain::Map(vec![
                            (Plain::from("id"), Plain::from(*id)),
                            (Plain::from("name"), Plain::from(*name)),
                        ])
                    })
                    .collect();
                (Plain::from(key), Plain::Array(items))
            })
            .collect(),
    )
}

#[test]
fn name_taken_on_components_and_mates_reports_the_list() {
    for (list, name) in [("components", "Part1"), ("mates", "Coincident1")] {
        let start = lists_doc(&[]);
        let mut e = engine("u1.c1", Value::from_plain(&start).unwrap(), 0);
        let mine = lists_doc(&[(list, "u1.c1.1", name)]);
        let lc = e
            .local_change(&mine, BTreeSet::new(), "u1.c1#1", "Add", false, 1)
            .unwrap()
            .unwrap();
        // Someone else's got in first.
        let theirs = lists_doc(&[(list, "u2.c1.1", name)]);
        let insert = crate::diff(e.confirmed(), &theirs).unwrap();
        e.receive(remote(1, insert));

        let message = format!("the name {name} is taken");
        let out = e.receive(rejected_with(
            &lc.change.change_id,
            RejectCode::NameTaken,
            &message,
        ));
        let [
            Event::NameTaken {
                list: got, name: n, ..
            },
        ] = &out.events[..]
        else {
            panic!("{:?}", out.events)
        };
        assert_eq!((&**got, &**n), (list, name));
    }
}

#[test]
fn name_taken_falls_back_to_the_frames_list() {
    // `confirmed` is not the document the server judged: the change applies there, and there is
    // nothing to find, so the rejection's own list and message are all there is.
    for (frame_list, expect) in [(Some("mates"), "mates"), (None, "features")] {
        let start = lists_doc(&[]);
        let mut e = engine("u1.c1", Value::from_plain(&start).unwrap(), 0);
        let mine = lists_doc(&[("mates", "u1.c1.1", "Coincident1")]);
        let lc = e
            .local_change(&mine, BTreeSet::new(), "u1.c1#1", "Add", false, 1)
            .unwrap()
            .unwrap();
        let mut msg = rejected_with(
            &lc.change.change_id,
            RejectCode::NameTaken,
            "the name Coincident1 is taken",
        );
        if let ServerMsg::Rejected { list, .. } = &mut msg {
            *list = frame_list.map(Arc::from);
        }
        let out = e.receive(msg);
        let [Event::NameTaken { list, name, .. }] = &out.events[..] else {
            panic!("{:?}", out.events)
        };
        assert_eq!((&**list, &**name), (expect, "Coincident1"));
    }
}

#[test]
fn too_old_rolls_back_everything_from_that_change() {
    let mut e = engine("u1.c1", doc(), 0);
    let a = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let b = e.edit(set("b", 2), BTreeSet::new(), "u1.c1#2", "edit");
    let c = e.edit(set("a", 3), BTreeSet::new(), "u1.c1#3", "edit");
    assert!(b.depends.is_empty());
    let before = e.live().clone();

    let out = e.receive(rejected(&a.change_id, RejectCode::TooOld));
    assert_eq!(e.pending_count(), 0);
    assert_eq!(e.live(), e.confirmed());
    assert_turns_into(&before, &out.apply, e.live());
    let rolled = |c: &crate::Change| RolledBack {
        change_id: c.change_id.clone(),
        command: Arc::from("edit"),
        offline: false,
        at_ms: 0,
    };
    assert_eq!(
        out.events,
        vec![Event::TooOld {
            rolled_back: vec![rolled(&a), rolled(&b), rolled(&c)],
            before,
        }]
    );
    // Their answers are still on the way.
    assert!(e.has_pending());
    // B did not build on A, and the server took it after all: it is in the document.
    let out = e.receive(accepted(&b.change_id, 1));
    assert_eq!(e.seq(), 1);
    assert_eq!(get(e.live(), "b"), Value::Int(2));
    assert_eq!(e.live(), e.confirmed());
    assert_eq!(out.apply, set("b", 2));
    let out = e.receive(rejected(&c.change_id, RejectCode::Dependency));
    assert!(out.events.is_empty());
    assert!(!e.has_pending());
}

#[test]
fn remote_change_rebases_pending_and_returns_ops_to_apply() {
    let mut e = feature_engine(&[("u.c.1", 1), ("u.c.2", 1)]);
    change(&mut e, &[("u.c.1", 2), ("u.c.2", 1)], "u.c#1");
    let old = e.live().clone();
    let theirs = plain_doc(&[("u.c.1", 1), ("u.c.2", 8), ("u2.c.3", 5)]);
    let ops = crate::diff(e.confirmed(), &theirs).unwrap();
    let out = e.receive(remote(1, ops));
    assert_eq!(
        e.live().to_plain(),
        plain_doc(&[("u.c.1", 2), ("u.c.2", 8), ("u2.c.3", 5)])
    );
    assert!(!out.apply.is_empty());
    assert_turns_into(&old, &out.apply, e.live());
    assert_eq!(
        out.events,
        vec![Event::Remote {
            seq: 1,
            client_id: Arc::from("u2.c1"),
            change_id: Arc::from("u2.c1#1"),
            author_name: "Bob".to_owned(),
            command: Arc::from("edit"),
            undo_of: None,
            reverts: None,
        }]
    );

    // With nothing pending, what to apply is the event's own operations.
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let ops = crate::diff(e.confirmed(), &plain_doc(&[("u.c.1", 4)])).unwrap();
    let out = e.receive(remote(1, ops.clone()));
    assert_eq!(out.apply, ops);
}

#[test]
fn a_frame_the_engine_does_not_own_comes_back_in_other() {
    let mut e = engine("u1.c1", doc(), 3);
    let msg = ServerMsg::Presence {
        client_id: Arc::from("u2.c1"),
        data: Plain::from("here"),
    };
    let out = e.receive(msg.clone());
    assert_eq!(out.other, Some(msg));
    assert!(out.apply.is_empty() && out.send.is_empty() && out.events.is_empty());
    assert_eq!(e.seq(), 3);
}

#[test]
fn a_change_made_before_the_welcome_waits_for_it() {
    let mut e = feature_engine(&[]);
    let mut e2 = Engine::new("u.c", e.confirmed().clone(), 0);
    let lc = e2
        .local_change(
            &plain_doc(&[("u.c.1", 1)]),
            BTreeSet::new(),
            "u.c#1",
            "x",
            true,
            0,
        )
        .unwrap()
        .unwrap();
    assert_eq!(lc.frame, None);
    let out = e2.receive(welcome(0, Some(e.live().clone()), None));
    assert_eq!(out.send, vec![ClientMsg::Change(lc.change)]);
    // After a welcome, a change goes out at once.
    let lc = change(&mut e, &[("u.c.1", 1)], "u.c#1");
    assert!(lc.frame.is_some());
}

#[test]
fn at_most_a_thousand_changes_are_in_flight_and_the_rest_wait_their_turn() {
    let keys: Vec<String> = (0..1003).map(|n| format!("k{n}")).collect();
    let start = Value::Map(
        keys.iter()
            .map(|k| (Arc::from(k.as_str()), Value::Int(0)))
            .collect(),
    );
    let mut e = Engine::new("u1.c1", start.clone(), 0);
    let changes: Vec<Change> = (0..1002)
        .map(|n| {
            e.edit(
                set(&keys[n], 1),
                BTreeSet::new(),
                &format!("u1.c1#{n}"),
                "edit",
            )
        })
        .collect();
    let out = e.receive(welcome(0, Some(start), None));
    assert_eq!(out.send.len(), 1000);
    assert_eq!(out.send, e.resends());
    assert_eq!(out.send[999], ClientMsg::Change(changes[999].clone()));

    // Made while two wait: it waits behind them.
    let mut after = e.live().to_plain();
    let Plain::Map(pairs) = &mut after else {
        panic!("a map")
    };
    for (k, v) in pairs {
        if k.as_str() == Some("k1002") {
            *v = Plain::from(1);
        }
    }
    let lc = e
        .local_change(&after, BTreeSet::new(), "u1.c1#x", "edit", false, 0)
        .unwrap()
        .unwrap();
    assert_eq!(lc.frame, None);

    // Each answer frees room for the next, in the order they were made.
    let out = e.receive(accepted(&changes[0].change_id, 1));
    assert_eq!(out.send, vec![ClientMsg::Change(changes[1000].clone())]);
    let out = e.receive(accepted(&changes[1].change_id, 2));
    assert_eq!(out.send, vec![ClientMsg::Change(changes[1001].clone())]);
    let out = e.receive(accepted(&changes[2].change_id, 3));
    assert_eq!(out.send, vec![ClientMsg::Change(lc.change.clone())]);
    let out = e.receive(accepted(&changes[3].change_id, 4));
    assert!(out.send.is_empty());
    // 999 in flight: the next change goes out at once.
    let next = e.edit(set("k0", 2), BTreeSet::new(), "u1.c1#y", "edit");
    assert_eq!(e.resends().last(), Some(&ClientMsg::Change(next)));
}

#[test]
fn an_answer_for_a_change_the_welcome_content_already_holds_only_settles_it() {
    let mut e = engine("u1.c1", doc(), 0);
    let a = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    // A reconnect: the change was stored before the old connection went.
    let content = map(&[("a", 1), ("b", 0)]);
    let out = e.receive(welcome(5, Some(content.clone()), None));
    assert_eq!(out.send, vec![ClientMsg::Change(a.clone())]);
    assert_eq!(e.live(), &content);

    let before = e.live().clone();
    let out = e.receive(accepted(&a.change_id, 3));
    assert_eq!(e.pending_count(), 0);
    assert_eq!(e.seq(), 5);
    assert_eq!(e.confirmed(), &content);
    assert_eq!(e.live(), &content);
    assert!(out.apply.is_empty());
    assert_turns_into(&before, &out.apply, e.live());
    assert_eq!(
        out.events,
        vec![Event::Accepted {
            change_id: a.change_id.clone(),
            seq: 3
        }]
    );
}

fn revert_result(ok: bool, seq: Option<Seq>, ops: Vec<Op>) -> ServerMsg {
    ServerMsg::RevertResult {
        request_id: "r1".to_owned(),
        ok,
        seq,
        ops,
        code: (!ok).then(|| "stale".to_owned()),
        message: (!ok).then(|| "someone changed it".to_owned()),
    }
}

#[test]
fn a_revert_result_moves_confirmed_and_rebuilds_live() {
    let mut e = engine("u1.c1", doc(), 0);
    e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let reverted = |ok: bool| Event::Reverted {
        request_id: "r1".to_owned(),
        ok,
        code: (!ok).then(|| "stale".to_owned()),
        message: (!ok).then(|| "someone changed it".to_owned()),
    };

    let before = e.live().clone();
    let out = e.receive(revert_result(true, Some(1), set("b", 4)));
    assert_eq!(e.seq(), 1);
    assert_eq!(e.confirmed(), &map(&[("a", 0), ("b", 4)]));
    assert_eq!(e.live(), &map(&[("a", 1), ("b", 4)]));
    assert_turns_into(&before, &out.apply, e.live());
    assert_eq!(out.events, vec![reverted(true)]);

    let out = e.receive(revert_result(false, None, Vec::new()));
    assert!(out.apply.is_empty());
    assert_eq!(e.seq(), 1);
    assert_eq!(out.events, vec![reverted(false)]);

    // An answer at or below the seq reached changes nothing.
    let out = e.receive(revert_result(true, Some(1), set("b", 9)));
    assert!(out.apply.is_empty());
    assert_eq!(e.confirmed(), &map(&[("a", 0), ("b", 4)]));
    assert_eq!(out.events, vec![reverted(true)]);
}

#[test]
fn an_own_event_in_a_catch_up_for_a_dropped_change_brings_it_in() {
    let mut e = engine("u1.c1", doc(), 0);
    let a = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let b = e.edit(set("b", 2), BTreeSet::new(), "u1.c1#2", "edit");
    e.receive(rejected(&a.change_id, RejectCode::TooOld));
    assert_eq!(e.live(), &doc());
    assert!(e.has_pending());

    let before = e.live().clone();
    let out = e.receive(welcome(
        1,
        None,
        Some(vec![event(1, "u1.c1", &b.change_id, b.ops.clone())]),
    ));
    assert_eq!(
        out.events,
        vec![
            Event::Welcome {
                replaced: false,
                read_only: false,
                upgradable: false,
                pending: 0
            },
            Event::Accepted {
                change_id: b.change_id.clone(),
                seq: 1
            }
        ]
    );
    assert!(!e.has_pending());
    assert!(out.send.is_empty());
    assert_eq!(e.confirmed(), &map(&[("a", 0), ("b", 2)]));
    assert_eq!(e.live(), e.confirmed());
    assert_turns_into(&before, &out.apply, e.live());
}

#[test]
fn a_dropped_undo_accepted_after_all_is_undone_once_and_can_be_redone() {
    let mut e = feature_engine(&[("u.c.1", 1), ("u.c.2", 1)]);
    let a = change(&mut e, &[("u.c.1", 2), ("u.c.2", 1)], "u.c#1");
    accept(&mut e, &a, 1);
    let r = change(&mut e, &[("u.c.1", 2), ("u.c.2", 5)], "u.c#2");
    let (_, ur) = e.undo("u.c#3", false, 0).unwrap().unwrap();
    let (_, ua) = e.undo("u.c#4", false, 0).unwrap().unwrap();
    assert_eq!(ua.change.undo_of, Some(a.change.change_id.clone()));

    e.receive(rejected(&r.change.change_id, RejectCode::TooOld));
    assert_eq!(
        e.live().to_plain(),
        plain_doc(&[("u.c.1", 2), ("u.c.2", 1)])
    );
    e.receive(rejected(&ur.change.change_id, RejectCode::Dependency));
    // The server took the undo of A after all.
    let before = e.live().clone();
    let out = e.receive(accepted(&ua.change.change_id, 2));
    assert_eq!(
        e.live().to_plain(),
        plain_doc(&[("u.c.1", 1), ("u.c.2", 1)])
    );
    assert_turns_into(&before, &out.apply, e.live());
    assert!(!e.has_pending());

    // A is undone already: nothing is left to undo, and the undo can be redone.
    assert!(e.undo("u.c#5", false, 0).unwrap().is_none());
    let (_, redo) = e
        .redo("u.c#6", false, 0)
        .unwrap()
        .expect("the undo of A can be redone");
    assert_eq!(redo.change.undo_of, Some(ua.change.change_id));
    assert_eq!(
        e.live().to_plain(),
        plain_doc(&[("u.c.1", 2), ("u.c.2", 1)])
    );
}

#[test]
fn a_dropped_edit_accepted_after_all_can_be_undone() {
    let mut e = feature_engine(&[("u.c.1", 1), ("u.c.2", 1)]);
    let r = change(&mut e, &[("u.c.1", 2), ("u.c.2", 1)], "u.c#1");
    let b = change(&mut e, &[("u.c.1", 2), ("u.c.2", 7)], "u.c#2");
    e.receive(rejected(&r.change.change_id, RejectCode::TooOld));
    assert_eq!(
        e.live().to_plain(),
        plain_doc(&[("u.c.1", 1), ("u.c.2", 1)])
    );
    // While its answer is on the way, undo passes over it.
    assert!(e.undo("u.c#x", false, 0).unwrap().is_none());
    accept(&mut e, &b, 1);
    assert_eq!(
        e.live().to_plain(),
        plain_doc(&[("u.c.1", 1), ("u.c.2", 7)])
    );

    let (_, u) = e.undo("u.c#3", false, 0).unwrap().expect("B can be undone");
    assert_eq!(u.change.undo_of, Some(b.change.change_id));
    assert_eq!(
        e.live().to_plain(),
        plain_doc(&[("u.c.1", 1), ("u.c.2", 1)])
    );
    assert!(e.undo("u.c#4", false, 0).unwrap().is_none());
}

// ---------------------------------------------------------------------------- saving and loading

#[test]
fn save_then_load_gives_the_same_engine() {
    let mut e = feature_engine(&[("u.c.1", 1), ("u.c.2", 1)]);
    e.receive(remote(1, set_feature_free(&e)));
    let a = change(&mut e, &[("u.c.1", 2), ("u.c.2", 1)], "u.c#1");
    let _b = change(&mut e, &[("u.c.1", 3), ("u.c.2", 1)], "u.c#2");
    accept(&mut e, &a, 2);
    let (_, undone) = e
        .undo("u.c#3", true, 11)
        .unwrap()
        .expect("something to undo");
    assert_eq!(undone.change.undo_of.as_deref(), Some("u.c#2"));

    let bytes = e.save();
    let loaded = Engine::load(&bytes).expect("a saved engine loads");
    assert_eq!(loaded.client_id(), e.client_id());
    assert_eq!(loaded.seq(), e.seq());
    assert_eq!(loaded.confirmed(), e.confirmed());
    assert_eq!(loaded.live(), e.live());
    assert_eq!(loaded.pending_count(), e.pending_count());
    assert_eq!(loaded.resends(), e.resends());
    assert_eq!(loaded.hello_last_seq(), e.hello_last_seq());
    // The undo history, the redo side and the rest come out the same: saving again gives the
    // same bytes.
    assert_eq!(loaded.save(), bytes);
    // And the history works: the undo can be undone.
    let mut loaded = loaded;
    assert!(loaded.redo("u.c#4", false, 12).unwrap().is_some());
}

/// The operations of a remote change that adds a feature of someone else's.
fn set_feature_free(e: &Engine) -> Vec<Op> {
    let mut features = vec![("u.c.1", 1), ("u.c.2", 1), ("u2.c.3", 5)];
    features.truncate(3);
    crate::diff(e.confirmed(), &plain_doc(&features)).unwrap()
}

#[test]
fn a_crash_after_a_change_resends_it_with_its_original_fields() {
    let mut e = feature_engine(&[("u.c.1", 1), ("u.c.2", 1)]);
    let first = change(&mut e, &[("u.c.1", 2), ("u.c.2", 1)], "u.c#1");
    let snapshot = e.save();
    // Something arrives, then a change is made on top of it; only its record reaches the disk.
    let free = set_feature_free(&e);
    e.receive(remote(1, free.clone()));
    let second = change(
        &mut e,
        &[("u.c.1", 3), ("u.c.2", 1), ("u2.c.3", 5)],
        "u.c#2",
    );
    assert_eq!(second.change.base, 1);
    assert_eq!(second.change.depends, vec![first.change.change_id.clone()]);

    let mut loaded = Engine::load_with_tail(&snapshot, &[second.record.as_slice()])
        .expect("the snapshot and its tail load");
    assert_eq!(loaded.seq(), 0);
    assert_eq!(
        loaded.resends(),
        vec![
            ClientMsg::Change(first.change.clone()),
            ClientMsg::Change(second.change.clone()),
        ]
    );
    assert_eq!(loaded.live(), &loaded.expected_live());

    // A record the snapshot already holds is skipped.
    let again = Engine::load_with_tail(&snapshot, &[first.record.as_slice()]).unwrap();
    assert_eq!(again.pending_count(), 1);

    // The welcome catches up on what arrived before the crash; the server settles each once.
    let missed = event(1, "u2.c1", "u2.c1#1", free);
    loaded.receive(welcome(0, None, Some(vec![missed])));
    loaded.receive(accepted("u.c#1", 2));
    loaded.receive(accepted("u.c#2", 3));
    loaded.receive(accepted("u.c#2", 3));
    assert_eq!(loaded.pending_count(), 0);
    assert_eq!(loaded.seq(), 3);
    assert_eq!(loaded.live(), loaded.confirmed());
}

#[test]
fn a_tail_of_undo_and_redo_rebuilds_the_history() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    accept(&mut e, &a, 1);
    let snapshot = e.save();
    let (_, undo) = e.undo("u.c#2", false, 5).unwrap().expect("undo");
    let (_, redo) = e.redo("u.c#3", false, 6).unwrap().expect("redo");
    let loaded =
        Engine::load_with_tail(&snapshot, &[undo.record.as_slice(), redo.record.as_slice()])
            .unwrap();
    assert_eq!(loaded.live(), e.live());
    assert_eq!(loaded.save(), e.save());
}

#[test]
fn dropped_changes_survive_a_save() {
    let mut e = feature_engine(&[("u.c.1", 1), ("u.c.2", 1)]);
    let _a = change(&mut e, &[("u.c.1", 2), ("u.c.2", 1)], "u.c#1");
    let _b = change(&mut e, &[("u.c.1", 3), ("u.c.2", 1)], "u.c#2");
    e.receive(rejected("u.c#1", RejectCode::Stale));
    assert!(e.has_pending());
    let loaded = Engine::load(&e.save()).unwrap();
    assert!(loaded.has_pending());
    assert_eq!(loaded.save(), e.save());
}

#[test]
fn a_newer_state_version_is_refused() {
    let bytes = rmp(Plain::Map(vec![(Plain::from("v"), Plain::from(2))]));
    assert!(matches!(
        Engine::load(&bytes),
        Err(super::StateError::Version(2))
    ));
    let e = feature_engine(&[("u.c.1", 1)]);
    let mut lc = feature_engine(&[("u.c.1", 1)]);
    let c = change(&mut lc, &[("u.c.1", 2)], "u.c#1");
    assert!(
        matches!(
            Engine::load_with_tail(&bytes, &[]),
            Err(super::StateError::Version(2))
        ) && matches!(
            Engine::load_with_tail(&e.save(), &[bytes.as_slice()]),
            Err(super::StateError::Version(2))
        )
    );
    assert!(Engine::load_with_tail(&e.save(), &[c.record.as_slice()]).is_ok());
}

fn rmp(p: Plain) -> Vec<u8> {
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &p).unwrap();
    buf
}

#[test]
fn a_truncated_record_is_malformed_not_a_panic() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let snapshot = e.save();
    let c = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    for n in 0..c.record.len() {
        assert!(matches!(
            Engine::load_with_tail(&snapshot, &[&c.record[..n]]),
            Err(super::StateError::Malformed(_))
        ));
    }
    for n in 0..snapshot.len() {
        assert!(matches!(
            Engine::load(&snapshot[..n]),
            Err(super::StateError::Malformed(_))
        ));
    }
    // Garbage and wrong shapes.
    for junk in [
        vec![],
        vec![0xc1],
        rmp(Plain::from(1)),
        rmp(Plain::Map(vec![])),
        rmp(Plain::Map(vec![(Plain::from("v"), Plain::from("x"))])),
        rmp(Plain::Map(vec![(Plain::from("v"), Plain::from(1))])),
        [snapshot.clone(), vec![0]].concat(),
    ] {
        assert!(matches!(
            Engine::load(&junk),
            Err(super::StateError::Malformed(_))
        ));
    }
}

// A crash between rewriting the snapshot and starting the file of records anew leaves records
// the snapshot already covers.

#[test]
fn a_tail_record_for_an_accepted_change_is_not_made_again() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    accept(&mut e, &a, 1);
    let snapshot = e.save();
    let loaded = Engine::load_with_tail(&snapshot, &[a.record.as_slice()]).unwrap();
    assert_eq!(loaded.pending_count(), 0);
    assert!(loaded.resends().is_empty());
    assert_eq!(loaded.save(), snapshot);
    // The history holds the change once, and the redo side is not cleared.
    let mut e = loaded;
    assert!(e.undo("u.c#2", false, 1).unwrap().is_some());
    assert!(e.undo("u.c#3", false, 1).unwrap().is_none());
    assert!(e.redo("u.c#4", false, 1).unwrap().is_some());
}

#[test]
fn a_tail_record_for_a_dropped_change_is_not_resent() {
    let mut e = feature_engine(&[("u.c.1", 1), ("u.c.2", 1)]);
    let _a = change(&mut e, &[("u.c.1", 2), ("u.c.2", 1)], "u.c#1");
    let b = change(&mut e, &[("u.c.1", 3), ("u.c.2", 1)], "u.c#2");
    e.receive(rejected("u.c#1", RejectCode::Stale));
    let snapshot = e.save();
    let mut loaded = Engine::load_with_tail(&snapshot, &[b.record.as_slice()]).unwrap();
    assert_eq!(loaded.pending_count(), 0);
    let out = loaded.receive(welcome(0, None, None));
    assert!(out.send.is_empty());
    assert_eq!(loaded.pending_count(), 0);
}

#[test]
fn a_snapshot_covering_part_of_the_tail_skips_only_that_part() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    let b = change(&mut e, &[("u.c.1", 3)], "u.c#2");
    let snapshot = e.save(); // covers a and b
    let c = change(&mut e, &[("u.c.1", 4)], "u.c#3");
    let tail = [
        a.record.as_slice(),
        b.record.as_slice(),
        c.record.as_slice(),
    ];
    let loaded = Engine::load_with_tail(&snapshot, &tail).unwrap();
    assert_eq!(loaded.pending_count(), 3);
    assert_eq!(loaded.save(), e.save());
    // A snapshot that covers nothing of the tail applies all of it.
    let fresh = feature_engine(&[("u.c.1", 1)]);
    let loaded = Engine::load_with_tail(&fresh.save(), &tail).unwrap();
    assert_eq!(loaded.pending_count(), 3);
}

/// A document whose `features` are `n` items `{"id": "f<i>", "v": v}`, and `extra` top-level keys.
fn big_doc(n: usize, v: i64, extra: &[(&str, i64)]) -> Plain {
    let items = (0..n)
        .map(|i| {
            Plain::Map(vec![
                (Plain::from("id"), Plain::from(format!("f{i}"))),
                (Plain::from("v"), Plain::from(v)),
            ])
        })
        .collect();
    let mut pairs = vec![(Plain::from("features"), Plain::Array(items))];
    pairs.extend(
        extra
            .iter()
            .map(|(k, v)| (Plain::from(*k), Plain::from(*v))),
    );
    Plain::Map(pairs)
}

#[test]
fn a_change_over_ten_thousand_ops_replaces_the_keys_it_touches_whole() {
    let before = big_doc(10_001, 0, &[("a", 1), ("b", 1), ("c", 1)]);
    let mut e = engine("u1.c1", Value::from_plain(&before).unwrap(), 0);
    let after = big_doc(10_001, 1, &[("a", 2), ("c", 1)]);
    assert!(crate::diff(e.live(), &after).unwrap().len() > crate::wire::MAX_OPS);
    let made = e
        .local_change(&after, BTreeSet::new(), "c1", "big", false, 0)
        .unwrap()
        .expect("a change");
    let ops = &made.change.ops;
    assert_eq!(ops.len(), 3, "features, a and b: {ops:?}");
    let start = Value::from_plain(&before).unwrap();
    let applied = apply(&start, ops, &Rules::default(), None).unwrap();
    assert_eq!(
        applied.doc.to_plain(),
        Value::from_plain(&after).unwrap().to_plain()
    );
    assert_eq!(e.live().to_plain(), applied.doc.to_plain());
    assert_eq!(e.pending_count(), 1);
}

#[test]
fn a_change_too_large_even_whole_is_refused_and_recorded_nowhere() {
    let keys: Vec<String> = (0..10_001).map(|i| format!("k{i}")).collect();
    let pairs = |v: i64| -> Plain {
        Plain::Map(
            keys.iter()
                .map(|k| (Plain::from(k.as_str()), Plain::from(v)))
                .collect(),
        )
    };
    let start = Value::from_plain(&pairs(0)).unwrap();
    let mut e = engine("u1.c1", start.clone(), 0);
    let made = e.local_change(&pairs(1), BTreeSet::new(), "c1", "big", false, 0);
    assert_eq!(made, Err(crate::ValueError::TooManyOps));
    assert_eq!(e.pending_count(), 0);
    assert_eq!(e.live(), &start);
    assert!(e.undo("u1", false, 0).unwrap().is_none());
}

/// An engine whose history holds `u.c#1` (inserts `u.c.2`) and `u.c#2` (sets `u.c.1`'s param),
/// both accepted, after someone else removed `u.c.1`: the inverse of `u.c#2` no longer applies.
fn engine_with_a_stale_entry() -> Engine {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 1), ("u.c.2", 1)], "u.c#1");
    accept(&mut e, &a, 1);
    let b = change(&mut e, &[("u.c.1", 2), ("u.c.2", 1)], "u.c#2");
    accept(&mut e, &b, 2);
    e.receive(remote(
        3,
        vec![Op::Remove {
            list: path(&["features"]),
            id: Arc::from("u.c.1"),
        }],
    ));
    e
}

#[test]
fn an_undo_that_skips_an_entry_leaves_a_tail_that_rebuilds_the_same_history() {
    let mut e = engine_with_a_stale_entry();
    let snapshot = e.save();
    let (_, undo) = e.undo("u.c#3", false, 5).unwrap().expect("an undo");
    assert_eq!(
        undo.change.undo_of.as_deref(),
        Some("u.c#1"),
        "u.c#2 is skipped"
    );
    let loaded = Engine::load_with_tail(&snapshot, &[undo.record.as_slice()]).unwrap();
    assert_eq!(
        loaded.save(),
        e.save(),
        "the skipped entry is gone after a load too"
    );
}

#[test]
fn an_undo_that_finds_nothing_changes_nothing() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let b = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    accept(&mut e, &b, 1);
    e.receive(remote(
        2,
        vec![Op::Remove {
            list: path(&["features"]),
            id: Arc::from("u.c.1"),
        }],
    ));
    // The one entry does not apply: nothing to undo, and nothing to record, so the state must not
    // change either (a load from a snapshot taken before would not see the change).
    let before = e.save();
    assert!(e.undo("u.c#2", false, 6).unwrap().is_none());
    assert_eq!(e.save(), before);
}

// ------------------------------------------------------------------------------------ desync

/// Operations that apply to no document here: a removal from a list that does not exist.
fn not_applying() -> Vec<Op> {
    vec![Op::Remove {
        list: path(&["nowhere"]),
        id: Arc::from("x"),
    }]
}

/// After a desync: one `Desync` event, the pending changes kept and `live` as it was, no
/// `last_seq` for the next hello, nothing sent, and the server's frames ignored until a welcome.
fn assert_desynced(e: &mut Engine, events: &[Event], live: &Value, pending: usize) {
    assert!(
        events.iter().any(|ev| matches!(ev, Event::Desync { .. })),
        "a desync: {events:?}"
    );
    assert_eq!(e.pending_count(), pending);
    assert_eq!(e.live(), live);
    assert_eq!(e.live(), &e.expected_live());
    assert_eq!(e.hello_last_seq(), None);
    // A change made now waits for the next welcome.
    let made = e
        .local_change(
            &map(&[("a", 7), ("b", 7)]).to_plain(),
            BTreeSet::new(),
            "u1.c1#late",
            "edit",
            false,
            0,
        )
        .unwrap()
        .expect("a difference");
    assert_eq!(made.frame, None);
    // Someone else's change is ignored meanwhile, however well it applies.
    let shown = e.live().clone();
    let out = e.receive(remote(e.seq() + 1, set("b", 5)));
    assert_eq!(out, super::Outcome::default());
    assert_eq!(e.live(), &shown);
}

/// The welcome after a desync carries the whole document: the engine follows the server again.
fn assert_recovers(e: &mut Engine, seq: Seq, content: Value) {
    let pending: Vec<ClientMsg> = e.resends();
    let out = e.receive(welcome(seq, Some(content.clone()), None));
    assert!(matches!(
        out.events.as_slice(),
        [Event::Welcome { replaced: true, .. }]
    ));
    assert_eq!(out.send, pending, "the pending changes go out again");
    assert_eq!(e.confirmed(), &content);
    assert_eq!(e.seq(), seq);
    assert_eq!(e.hello_last_seq(), Some(seq));
    assert_eq!(e.live(), &e.expected_live());
    // And frames are followed again.
    e.receive(remote(seq + 1, set("c", 1)));
    assert_eq!(e.seq(), seq + 1);
    assert_eq!(get(e.confirmed(), "c"), Value::Int(1));
}

#[test]
fn a_remote_change_that_does_not_apply_is_a_desync_not_a_panic() {
    let mut e = engine("u1.c1", doc(), 0);
    e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let live = e.live().clone();
    let out = e.receive(remote(1, not_applying()));
    assert_eq!(out.apply, Vec::new());
    assert_eq!(e.seq(), 0);
    assert_eq!(e.confirmed(), &doc());
    assert_desynced(&mut e, &out.events, &live, 1);
    assert_recovers(&mut e, 4, map(&[("a", 0), ("b", 3)]));
    assert_eq!(
        get(e.live(), "a"),
        Value::Int(7),
        "the change made meanwhile"
    );
}

#[test]
fn a_remote_change_that_skips_a_seq_is_a_desync() {
    let mut e = engine("u1.c1", doc(), 0);
    let live = e.live().clone();
    let out = e.receive(remote(2, set("b", 1)));
    assert_eq!(e.seq(), 0);
    assert_desynced(&mut e, &out.events, &live, 0);
    assert_recovers(&mut e, 2, map(&[("a", 0), ("b", 1)]));
}

#[test]
fn an_accepted_that_skips_a_seq_is_a_desync() {
    let mut e = engine("u1.c1", doc(), 0);
    let a = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let live = e.live().clone();
    let out = e.receive(accepted(&a.change_id, 3));
    assert!(
        !out.events
            .iter()
            .any(|ev| matches!(ev, Event::Accepted { .. }))
    );
    assert_eq!(e.seq(), 0);
    assert_desynced(&mut e, &out.events, &live, 1);
    // Answers are ignored until the welcome too.
    let out = e.receive(accepted(&a.change_id, 1));
    assert_eq!(out.events, Vec::new());
    assert_eq!(e.pending_count(), 2);
    // The server had taken it: the welcome's document holds it, and the resend is answered with
    // its old seq, which only takes it out of the queue.
    assert_recovers(&mut e, 3, map(&[("a", 1), ("b", 0)]));
    let out = e.receive(accepted(&a.change_id, 3));
    assert_eq!(
        out.events,
        vec![Event::Accepted {
            change_id: a.change_id.clone(),
            seq: 3
        }]
    );
    assert_eq!(e.pending_count(), 1);
    assert_eq!(e.live(), &e.expected_live());
}

#[test]
fn a_revert_result_whose_ops_do_not_apply_is_a_desync() {
    let mut e = engine("u1.c1", doc(), 0);
    e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let live = e.live().clone();
    let out = e.receive(revert_result(true, Some(1), not_applying()));
    assert!(matches!(
        out.events.as_slice(),
        [Event::Desync { .. }, Event::Reverted { ok: true, .. }]
    ));
    assert_desynced(&mut e, &out.events, &live, 1);
    assert_recovers(&mut e, 1, map(&[("a", 0), ("b", 0)]));
}

#[test]
fn a_desync_in_a_catch_up_stops_following_the_rest_of_it() {
    let mut e = engine("u1.c1", doc(), 0);
    e.disconnected();
    let out = e.receive(welcome(
        3,
        None,
        Some(vec![
            event(1, "u2.c1", "u2.c1#1", set("a", 1)),
            event(3, "u2.c1", "u2.c1#3", set("b", 3)),
        ]),
    ));
    assert_eq!(e.seq(), 1, "the first event is followed");
    assert!(matches!(
        out.events.as_slice(),
        [
            Event::Welcome { .. },
            Event::Remote { .. },
            Event::Desync { .. }
        ]
    ));
    assert_eq!(e.hello_last_seq(), None);
    assert_eq!(out.send, Vec::new());
}

#[test]
fn a_desynced_state_saved_asks_for_the_whole_document_after_a_load() {
    let mut e = engine("u1.c1", doc(), 0);
    e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    e.receive(remote(1, not_applying()));
    let loaded = Engine::load(&e.save()).unwrap();
    assert_eq!(loaded.hello_last_seq(), None);
    assert_eq!(loaded.pending_count(), 1);
}

// ------------------------------------------------------------------------------- size limits

fn big_string(bytes: usize) -> Value {
    Value::Str(Arc::from("x".repeat(bytes)))
}

/// `doc()` with `a` set to `v`.
fn doc_with_a(v: Value) -> Value {
    let Value::Map(m) = doc() else { unreachable!() };
    Value::Map(m.update(Arc::from("a"), v))
}

#[test]
fn a_change_over_eight_mib_is_refused_and_recorded_nowhere() {
    let mut e = engine("u1.c1", doc(), 0);
    let before = e.save();
    let after = doc_with_a(big_string(super::MAX_CHANGE_BYTES)).to_plain();
    let made = e.local_change(&after, BTreeSet::new(), "u1.c1#1", "big", false, 0);
    assert_eq!(made, Err(crate::ValueError::ChangeTooLarge));
    assert_eq!(e.save(), before, "nothing recorded");
    assert_eq!(e.live(), &doc());
    // Just under the limit goes.
    let after = doc_with_a(big_string(super::MAX_CHANGE_BYTES - 1024)).to_plain();
    let made = e.local_change(&after, BTreeSet::new(), "u1.c1#2", "big", false, 0);
    assert!(made.unwrap().unwrap().frame.is_some());
}

#[test]
fn a_change_of_more_values_than_a_frame_may_hold_is_refused() {
    let mut e = engine("u1.c1", doc(), 0);
    let before = e.save();
    let n = i64::try_from(crate::wire::MAX_NODES).unwrap();
    let list = Plain::Array((0..n).map(Plain::from).collect());
    let after = Plain::Map(vec![
        (Plain::from("a"), list),
        (Plain::from("b"), Plain::from(0)),
    ]);
    let made = e.local_change(&after, BTreeSet::new(), "u1.c1#1", "many", false, 0);
    assert_eq!(made, Err(crate::ValueError::ChangeTooLarge));
    assert_eq!(e.save(), before);
}

#[test]
fn an_undo_too_large_to_send_is_refused_and_changes_nothing() {
    // The document holds a value too large to send back whole; a change replaces it.
    let start = doc_with_a(big_string(super::MAX_CHANGE_BYTES));
    let mut e = engine("u1.c1", start, 0);
    let small = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    e.receive(accepted(&small.change_id, 1));
    let before = e.save();
    let live = e.live().clone();
    assert_eq!(
        e.undo("u1.c1#2", false, 0).map(|u| u.is_some()),
        Err(crate::ValueError::ChangeTooLarge)
    );
    assert_eq!(
        e.save(),
        before,
        "the history and the queue are as they were"
    );
    assert_eq!(e.live(), &live);
    // It stays in the history: asked again, the same answer.
    assert_eq!(
        e.undo("u1.c1#3", false, 0).map(|u| u.is_some()),
        Err(crate::ValueError::ChangeTooLarge)
    );
}

// --------------------------------------------------------------------------------- read-only

fn read_only(msg: ServerMsg) -> ServerMsg {
    match msg {
        ServerMsg::Welcome {
            seq,
            project_id,
            role,
            read_only_reason,
            you,
            peers,
            locks,
            broken,
            content,
            changes,
            ..
        } => ServerMsg::Welcome {
            seq,
            project_id,
            role,
            read_only: true,
            read_only_reason,
            format_version: None,
            upgradable: false,
            you,
            peers,
            locks,
            broken,
            content,
            changes,
        },
        other => other,
    }
}

#[test]
fn a_read_only_welcome_holds_the_pending_changes() {
    let mut e = Engine::new("u1.c1", doc(), 0);
    e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    e.edit(set("b", 2), BTreeSet::new(), "u1.c1#2", "edit");
    let out = e.receive(read_only(welcome(0, Some(doc()), None)));
    assert_eq!(out.send, Vec::new(), "nothing is sent");
    assert_eq!(
        out.events,
        vec![Event::Welcome {
            replaced: true,
            read_only: true,
            upgradable: false,
            pending: 2
        }]
    );
    // A change made meanwhile is held too.
    let made = e
        .local_change(
            &map(&[("a", 1), ("b", 2), ("c", 3)]).to_plain(),
            BTreeSet::new(),
            "u1.c1#3",
            "edit",
            false,
            0,
        )
        .unwrap()
        .unwrap();
    assert_eq!(made.frame, None);
    assert_eq!(e.pending_count(), 3);
    // A later welcome that is not read-only sends them all.
    let out = e.receive(welcome(0, Some(doc()), None));
    assert_eq!(out.send.len(), 3);
    assert_eq!(out.send, e.resends());
}

#[test]
fn discard_pending_rolls_every_pending_change_back_at_once() {
    let mut e = Engine::new("u1.c1", doc(), 0);
    assert_eq!(e.discard_pending(), None, "nothing pending");
    e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "one");
    e.undo("u1.c1#2", false, 0).unwrap().unwrap();
    e.edit(set("b", 2), BTreeSet::new(), "u1.c1#3", "three");
    e.receive(read_only(welcome(0, Some(doc()), None)));
    let shown = e.live().clone();
    let (before, rolled_back) = e.discard_pending().expect("pending changes");
    assert_eq!(before, shown);
    assert_eq!(
        rolled_back
            .iter()
            .map(|r| &*r.change_id)
            .collect::<Vec<_>>(),
        vec!["u1.c1#1", "u1.c1#2", "u1.c1#3"]
    );
    assert_eq!(e.live(), &doc());
    assert_eq!(e.live(), e.confirmed());
    assert!(!e.has_pending());
    // They left the history.
    assert!(e.undo("u1.c1#4", false, 0).unwrap().is_none());
    assert!(e.redo("u1.c1#5", false, 0).unwrap().is_none());
    assert_eq!(e.discard_pending(), None);
}

#[test]
fn a_discarded_change_already_sent_is_settled_by_its_answer() {
    let mut e = engine("u1.c1", doc(), 0);
    let a = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let b = e.edit(set("b", 1), BTreeSet::new(), "u1.c1#2", "edit");
    let (_, rolled_back) = e.discard_pending().unwrap();
    assert_eq!(rolled_back.len(), 2);
    assert_eq!(e.live(), &doc());
    assert!(e.has_pending(), "their answers are still to come");
    // The server took one: it comes in as an acceptance.
    let out = e.receive(accepted(&a.change_id, 1));
    assert_eq!(
        out.events,
        vec![Event::Accepted {
            change_id: a.change_id.clone(),
            seq: 1
        }]
    );
    assert_eq!(get(e.live(), "a"), Value::Int(1));
    assert_turns_into(&doc(), &out.apply, e.live());
    // And refused the other: nothing more to do.
    let out = e.receive(rejected(&b.change_id, RejectCode::Stale));
    assert_eq!(out.events, Vec::new());
    assert!(!e.has_pending());
    // The accepted one can be undone.
    assert!(e.undo("u1.c1#3", false, 0).unwrap().is_some());
}

// ------------------------------------------------------------------------------ disconnected

#[test]
fn a_change_made_after_the_connection_dropped_waits_for_the_next_welcome() {
    let mut e = engine("u1.c1", doc(), 0);
    e.receive(remote(1, set("b", 1)));
    e.disconnected();
    let made = e
        .local_change(
            &map(&[("a", 1), ("b", 1)]).to_plain(),
            BTreeSet::new(),
            "u1.c1#1",
            "edit",
            true,
            0,
        )
        .unwrap()
        .unwrap();
    assert_eq!(made.frame, None);
    assert_eq!(e.hello_last_seq(), Some(1), "the seq reached is kept");
    let out = e.receive(welcome(1, None, Some(Vec::new())));
    assert_eq!(out.send, vec![ClientMsg::Change(made.change)]);
}

#[test]
fn a_server_error_while_disconnected_is_not_resent_until_the_welcome() {
    let mut e = engine("u1.c1", doc(), 0);
    let a = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    e.disconnected();
    let out = e.receive(rejected(&a.change_id, RejectCode::ServerError));
    assert_eq!(out.send, Vec::new());
    let out = e.receive(welcome(0, None, Some(Vec::new())));
    assert_eq!(out.send, vec![ClientMsg::Change(a)]);
}

#[test]
fn a_welcome_whose_document_is_not_a_map_is_a_desync() {
    let mut e = engine("u1.c1", doc(), 0);
    e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    let live = e.live().clone();
    let out = e.receive(welcome(3, Some(Value::Int(1)), None));
    assert!(matches!(
        out.events.as_slice(),
        [Event::Welcome { pending: 1, .. }, Event::Desync { .. }]
    ));
    assert_eq!(out.send, Vec::new());
    assert_desynced(&mut e, &out.events, &live, 1);
    assert_recovers(&mut e, 3, map(&[("a", 0), ("b", 0)]));
}

#[test]
fn can_undo_and_can_redo_follow_the_history() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    assert!(!e.can_undo());
    assert!(!e.can_redo());
    change(&mut e, &[("u.c.1", 2)], "u.c#1");
    assert!(e.can_undo());
    assert!(!e.can_redo());
    e.undo("u.c#2", false, 0).unwrap().unwrap();
    assert!(!e.can_undo());
    assert!(e.can_redo());
    e.redo("u.c#3", false, 0).unwrap().unwrap();
    assert!(e.can_undo());
    assert!(!e.can_redo());
}

#[test]
fn can_undo_is_false_when_the_inverse_no_longer_applies() {
    let mut e = feature_engine(&[("u.c.1", 1)]);
    let a = change(&mut e, &[("u.c.1", 2)], "u.c#1");
    accept(&mut e, &a, 1);
    assert!(e.can_undo());
    // Another client removes the feature the change touched.
    let ops = crate::diff(e.confirmed(), &plain_doc(&[])).unwrap();
    e.receive(remote(2, ops));
    assert!(!e.can_undo());
    assert!(e.undo("u.c#2", false, 0).unwrap().is_none());
}

// --------------------------------------------------------------------------------- upgrade

/// A welcome that says the document is read-only (at format version 2) and that this client, at a
/// newer one, may upgrade it.
fn upgradable(msg: ServerMsg) -> ServerMsg {
    match read_only(msg) {
        ServerMsg::Welcome {
            seq,
            project_id,
            role,
            read_only,
            you,
            peers,
            locks,
            broken,
            content,
            changes,
            ..
        } => ServerMsg::Welcome {
            seq,
            project_id,
            role,
            read_only,
            read_only_reason: Some("this file uses an older format".to_owned()),
            format_version: Some(2),
            upgradable: true,
            you,
            peers,
            locks,
            broken,
            content,
            changes,
        },
        other => other,
    }
}

fn v2() -> Value {
    map(&[("version", 2), ("a", 0)])
}

/// `v2()` as a client at format 3 migrated it.
fn v3() -> Value {
    map(&[("version", 3), ("a", 0), ("b", 0)])
}

/// An engine welcomed read-only and upgradable on `v2()` at seq 4.
fn old_document() -> Engine {
    let mut e = Engine::new("u1.c1", v2(), 4);
    let out = e.receive(upgradable(welcome(4, Some(v2()), None)));
    assert_eq!(
        out.events,
        vec![Event::Welcome {
            replaced: true,
            read_only: true,
            upgradable: true,
            pending: 0
        }]
    );
    e
}

#[test]
fn an_upgrade_goes_out_although_the_document_is_read_only() {
    let mut e = old_document();
    assert!(e.read_only());
    assert!(e.can_upgrade());
    let made = e.upgrade(v3(), 3, "u1.c1#1", "upgrade").unwrap();
    assert_eq!(made.change.format_version, Some(3));
    assert_eq!(made.change.base, 4);
    assert_eq!(made.frame, Some(ClientMsg::Change(made.change.clone())));
    assert_eq!(e.live(), &v3());
    assert_eq!(e.confirmed(), &v2());
    assert!(!e.can_upgrade(), "one at a time");
    // Nothing else goes out meanwhile: the document is still read-only.
    let held = e
        .local_change(
            &map(&[("version", 3), ("a", 5), ("b", 0)]).to_plain(),
            BTreeSet::new(),
            "u1.c1#2",
            "edit",
            false,
            0,
        )
        .unwrap()
        .unwrap();
    assert_eq!(held.frame, None);
    // Its acceptance ends read-only, and what waited goes out.
    let out = e.receive(accepted("u1.c1#1", 5));
    assert!(!e.read_only());
    assert!(!e.can_upgrade());
    assert_eq!(out.send, vec![ClientMsg::Change(held.change)]);
    assert_eq!(e.confirmed(), &v3());
}

#[test]
fn an_upgrade_is_refused_unless_the_welcome_offered_it() {
    // An editor of a document in its own format.
    let mut e = engine("u1.c1", v2(), 4);
    assert!(!e.can_upgrade());
    assert_eq!(
        e.upgrade(v3(), 3, "u1.c1#1", "upgrade"),
        Err(super::UpgradeError::NotUpgradable)
    );
    // Read-only without the offer (a viewer, or a client at an older format).
    let mut e = Engine::new("u1.c1", v2(), 4);
    e.receive(read_only(welcome(4, Some(v2()), None)));
    assert_eq!(
        e.upgrade(v3(), 3, "u1.c1#1", "upgrade"),
        Err(super::UpgradeError::NotUpgradable)
    );
    // Before any welcome on this connection.
    let mut e = old_document();
    e.disconnected();
    assert_eq!(
        e.upgrade(v3(), 3, "u1.c1#1", "upgrade"),
        Err(super::UpgradeError::NotUpgradable)
    );
    assert_eq!(e.live(), &v2(), "nothing changed");
    assert!(!e.has_pending());
}

#[test]
fn an_upgrade_is_refused_while_changes_are_pending() {
    let mut e = Engine::new("u1.c1", v2(), 4);
    e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    e.receive(upgradable(welcome(4, Some(v2()), None)));
    assert!(!e.can_upgrade());
    assert_eq!(
        e.upgrade(v3(), 3, "u1.c1#2", "upgrade"),
        Err(super::UpgradeError::Pending)
    );
    assert_eq!(e.pending_count(), 1);
}

#[test]
fn an_upgraded_document_must_carry_the_new_version() {
    let mut e = old_document();
    for (doc, version) in [
        (v3(), 4),
        (map(&[("version", 2), ("a", 0), ("b", 0)]), 2),
        (map(&[("a", 0), ("b", 0)]), 3),
        (v3(), 0),
        (v3(), 1 << 31),
    ] {
        assert_eq!(
            e.upgrade(doc, version, "u1.c1#1", "upgrade"),
            Err(super::UpgradeError::Version)
        );
    }
    assert!(e.can_upgrade(), "nothing changed");
}

#[test]
fn a_stale_upgrade_stays_read_only_and_may_be_made_again_while_the_offer_stands() {
    let mut e = old_document();
    let made = e.upgrade(v3(), 3, "u1.c1#1", "upgrade").unwrap();
    // An old client's change landed first.
    e.receive(remote(5, set("a", 7)));
    let out = e.receive(rejected(&made.change.change_id, RejectCode::Stale));
    assert!(matches!(
        out.events.as_slice(),
        [Event::Refused {
            code: RejectCode::Stale,
            ..
        }]
    ));
    assert!(e.read_only());
    assert!(!e.has_pending());
    assert_eq!(e.live(), &map(&[("version", 2), ("a", 7)]));
    // The offer stands: it may be made again at once, on the document as it is now ...
    assert!(e.can_upgrade());
    // ... and after a reconnect whose welcome offers it again.
    e.disconnected();
    let now = e.live().clone();
    e.receive(upgradable(welcome(5, Some(now), None)));
    assert!(e.can_upgrade());
    let again = e
        .upgrade(
            map(&[("version", 3), ("a", 7), ("b", 0)]),
            3,
            "u1.c1#2",
            "upgrade",
        )
        .unwrap();
    assert_eq!(again.change.base, 5);
    assert!(again.frame.is_some());
}

#[test]
fn an_upgrade_in_flight_is_resent_by_a_welcome_that_offers_it_again() {
    let mut e = old_document();
    let made = e.upgrade(v3(), 3, "u1.c1#1", "upgrade").unwrap();
    e.disconnected();
    let out = e.receive(upgradable(welcome(4, None, Some(Vec::new()))));
    assert_eq!(out.send, vec![ClientMsg::Change(made.change.clone())]);
    // A welcome that does not offer it (someone else moved the document on) holds it.
    e.disconnected();
    let out = e.receive(read_only(welcome(4, None, Some(Vec::new()))));
    assert_eq!(out.send, Vec::new());
    // A server error is sent again at once while the offer stands.
    let mut e = old_document();
    e.upgrade(v3(), 3, "u1.c1#1", "upgrade").unwrap();
    let out = e.receive(rejected("u1.c1#1", RejectCode::ServerError));
    assert_eq!(out.send, vec![ClientMsg::Change(made.change)]);
}

#[test]
fn an_upgrade_clears_the_history_and_survives_a_restart() {
    let mut e = Engine::new("u1.c1", v2(), 4);
    e.receive(welcome(4, Some(v2()), None));
    let a = e.edit(set("a", 1), BTreeSet::new(), "u1.c1#1", "edit");
    e.receive(accepted(&a.change_id, 5));
    assert!(e.can_undo());
    let now = e.live().clone();
    e.receive(upgradable(welcome(5, Some(now), None)));
    let snapshot = e.save();
    let made = e
        .upgrade(
            map(&[("version", 3), ("a", 1), ("b", 0)]),
            3,
            "u1.c1#2",
            "upgrade",
        )
        .unwrap();
    assert!(!e.can_undo(), "the history of the old format is gone");
    // From the snapshot before it and its record: the same upgrade, waiting for the welcome.
    let mut back = Engine::load_with_tail(&snapshot, &[&made.record]).unwrap();
    assert_eq!(back.resends(), vec![ClientMsg::Change(made.change.clone())]);
    assert!(!back.can_undo());
    let out = back.receive(upgradable(welcome(5, None, Some(Vec::new()))));
    assert_eq!(out.send, vec![ClientMsg::Change(made.change.clone())]);
    back.receive(accepted("u1.c1#2", 6));
    assert!(!back.read_only());
    // And from a snapshot taken while it was pending.
    let back = Engine::load(&e.save()).unwrap();
    assert_eq!(back.resends(), vec![ClientMsg::Change(made.change)]);
}

/// A frame as the server's codec reads it back (it refuses a protected path), without `active`.
fn assert_codec_accepts_without_active(frame: &Option<ClientMsg>) {
    let msg = frame.as_ref().expect("a frame to send");
    let bytes = crate::wire::encode_client(msg);
    let Ok(ClientMsg::Change(c)) = crate::wire::decode_client(&bytes, 1 << 20) else {
        panic!("the codec refuses the frame: {msg:?}")
    };
    for op in &c.ops {
        if let Op::Set { value, .. } = op {
            assert!(!format!("{value:?}").contains("active"), "{op:?}");
        }
    }
}

#[test]
fn undo_and_redo_never_carry_a_legacy_explode_active() {
    let doc = Value::from_plain(&Plain::Map(vec![(
        Plain::from("explode"),
        Plain::Map(vec![
            (Plain::from("steps"), Plain::Array(vec![])),
            (Plain::from("active"), Plain::Boolean(true)),
        ]),
    )]))
    .unwrap();
    let mut e = engine("u.c", doc, 0);
    let lc = e
        .local_change(
            &Plain::Map(vec![]),
            BTreeSet::new(),
            "u.c#1",
            "drop explode",
            false,
            1,
        )
        .unwrap()
        .expect("a change");
    assert_codec_accepts_without_active(&lc.frame);
    let (_, undone) = e.undo("u.c#2", false, 2).unwrap().expect("an undo");
    assert_codec_accepts_without_active(&undone.frame);
    assert!(matches!(&undone.change.ops[0], Op::Set { .. }));
    let (_, redone) = e.redo("u.c#3", false, 3).unwrap().expect("a redo");
    assert_codec_accepts_without_active(&redone.frame);
}

/// An assembly with one component, `k2`, named `name` and pinned to `document` at `seq`.
fn pinned_doc(name: &str, document: &str, seq: i64) -> Plain {
    let reference = Plain::Map(vec![
        (Plain::from("document"), Plain::from(document)),
        (Plain::from("seq"), Plain::from(seq)),
    ]);
    let k2 = Plain::Map(vec![
        (Plain::from("id"), Plain::from("k2")),
        (Plain::from("name"), Plain::from(name)),
        (Plain::from("ref"), reference),
    ]);
    Plain::Map(vec![(Plain::from("components"), Plain::Array(vec![k2]))])
}

/// The paths `ops` set or unset.
fn set_paths(ops: &[Op]) -> Vec<Path> {
    ops.iter()
        .filter_map(|op| match op {
            Op::Set { path, .. } | Op::Unset { path } => Some(path.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn a_pending_re_pin_under_someone_elses_re_pin_of_the_same_component_is_rolled_back() {
    let start = pinned_doc("Bracket1", "p1", 2);
    let mut e = engine("u1.c1", Value::from_plain(&start).unwrap(), 0);
    // Mine: another state of the same part, so only `ref/seq`.
    let mine = e
        .local_change(
            &pinned_doc("Bracket1", "p1", 3),
            BTreeSet::new(),
            "u1.c1#1",
            "repin",
            false,
            1,
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        set_paths(&mine.change.ops),
        vec![path(&["components", "k2", "ref", "seq"])]
    );
    // Theirs, first at the server: the same seq of another part, so only `ref/document`.
    let theirs = pinned_doc("Bracket1", "p2", 2);
    let ops = crate::diff(e.confirmed(), &theirs).unwrap();
    assert_eq!(
        set_paths(&ops),
        vec![path(&["components", "k2", "ref", "document"])]
    );
    let before = e.live().clone();
    let out = e.receive(remote(1, ops));

    // `live` shows their pin, not p2 at 3 (which nobody chose): mine is rolled back as `stale`.
    assert_eq!(e.live().to_plain(), theirs);
    assert_eq!(e.confirmed().to_plain(), theirs);
    assert_eq!(e.pending_count(), 0);
    assert_turns_into(&before, &out.apply, e.live());
    let [
        Event::Remote { .. },
        Event::Refused {
            change_id,
            code: RejectCode::Stale,
            conflicts,
            rolled_back,
            before: shown,
            ..
        },
    ] = &out.events[..]
    else {
        panic!("{:?}", out.events)
    };
    assert_eq!(&**change_id, "u1.c1#1");
    assert_eq!(conflicts[0].path, path(&["components", "k2", "ref"]));
    assert_eq!((conflicts[0].seq, &*conflicts[0].by), (1, "u2.c1"));
    assert_eq!(rolled_back.len(), 1);
    assert_eq!(shown.to_plain(), pinned_doc("Bracket1", "p1", 3));

    // The server's `stale` comes later: nothing more to do.
    let out = e.receive(rejected(&mine.change.change_id, RejectCode::Stale));
    assert_eq!(out, super::Outcome::default());
    assert_eq!(e.live().to_plain(), e.confirmed().to_plain());
    assert!(!e.can_undo());

    // A change made from `live` carries their pin as it is.
    let renamed = e
        .local_change(
            &pinned_doc("Bracket9", "p2", 2),
            BTreeSet::new(),
            "u1.c1#2",
            "rename",
            false,
            2,
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        set_paths(&renamed.change.ops),
        vec![path(&["components", "k2", "name"])]
    );
}

#[test]
fn a_pending_edit_beside_someone_elses_re_pin_stays() {
    let start = pinned_doc("Bracket1", "p1", 2);
    let mut e = engine("u1.c1", Value::from_plain(&start).unwrap(), 0);
    e.local_change(
        &pinned_doc("Bracket9", "p1", 2),
        BTreeSet::new(),
        "u1.c1#1",
        "rename",
        false,
        1,
    )
    .unwrap()
    .unwrap();
    let ops = crate::diff(e.confirmed(), &pinned_doc("Bracket1", "p2", 2)).unwrap();
    let out = e.receive(remote(1, ops));
    assert!(
        matches!(&out.events[..], [Event::Remote { .. }]),
        "{:?}",
        out.events
    );
    assert_eq!(e.pending_count(), 1);
    assert_eq!(e.live().to_plain(), pinned_doc("Bracket9", "p2", 2));
}

#[test]
fn a_pending_re_pin_that_went_out_is_dropped_until_its_answer() {
    // Sent, then rolled back by someone else's re-pin: an `accepted` cannot follow, but the
    // `stale` that does follow is taken quietly, and a dependant waits for its own answer.
    let start = pinned_doc("Bracket1", "p1", 2);
    let mut e = engine("u1.c1", Value::from_plain(&start).unwrap(), 0);
    let first = e
        .local_change(
            &pinned_doc("Bracket1", "p1", 3),
            BTreeSet::new(),
            "u1.c1#1",
            "repin",
            false,
            1,
        )
        .unwrap()
        .unwrap();
    assert!(first.frame.is_some());
    let second = e
        .local_change(
            &pinned_doc("Bracket1", "p1", 4),
            BTreeSet::new(),
            "u1.c1#2",
            "repin",
            false,
            2,
        )
        .unwrap()
        .unwrap();
    assert_eq!(&*second.change.depends, &[Arc::from("u1.c1#1")]);
    let ops = crate::diff(e.confirmed(), &pinned_doc("Bracket1", "p2", 2)).unwrap();
    let out = e.receive(remote(1, ops));
    let [Event::Remote { .. }, Event::Refused { rolled_back, .. }] = &out.events[..] else {
        panic!("{:?}", out.events)
    };
    assert_eq!(rolled_back.len(), 2);
    assert_eq!(e.live().to_plain(), pinned_doc("Bracket1", "p2", 2));
    for (id, code) in [
        ("u1.c1#2", RejectCode::Dependency),
        ("u1.c1#1", RejectCode::Stale),
    ] {
        let out = e.receive(rejected(id, code));
        assert!(out.events.is_empty(), "{:?}", out.events);
    }
    assert_eq!(e.live().to_plain(), e.confirmed().to_plain());
}

#[test]
fn a_welcome_with_the_whole_document_rolls_back_a_re_pin_someone_else_overwrote() {
    let start = pinned_doc("Bracket1", "p1", 2);
    let mut e = engine("u1.c1", Value::from_plain(&start).unwrap(), 0);
    e.local_change(
        &pinned_doc("Bracket1", "p1", 3),
        BTreeSet::new(),
        "u1.c1#1",
        "repin",
        false,
        1,
    )
    .unwrap()
    .unwrap();
    e.disconnected();
    // Meanwhile someone re-pinned it to p2 at 2: merged, mine would show p2 at 3.
    let theirs = pinned_doc("Bracket1", "p2", 2);
    let content = Value::from_plain(&theirs).unwrap();
    let out = e.receive(welcome(1, Some(content), None));
    let [
        Event::Welcome { pending: 0, .. },
        Event::Refused {
            code: RejectCode::Stale,
            rolled_back,
            ..
        },
    ] = &out.events[..]
    else {
        panic!("{:?}", out.events)
    };
    assert_eq!(&*rolled_back[0].change_id, "u1.c1#1");
    assert!(out.send.is_empty());
    assert_eq!(e.live().to_plain(), theirs);
}

#[test]
fn a_welcome_with_the_whole_document_keeps_a_re_pin_it_may_hold() {
    // The content shows my own pin (taken, its answer lost; or someone chose the same): the
    // change is resent and answered as usual.
    let start = pinned_doc("Bracket1", "p1", 2);
    let mut e = engine("u1.c1", Value::from_plain(&start).unwrap(), 0);
    e.local_change(
        &pinned_doc("Bracket1", "p1", 3),
        BTreeSet::new(),
        "u1.c1#1",
        "repin",
        false,
        1,
    )
    .unwrap()
    .unwrap();
    e.disconnected();
    let mine = pinned_doc("Bracket9", "p1", 3);
    let out = e.receive(welcome(2, Some(Value::from_plain(&mine).unwrap()), None));
    assert!(
        matches!(&out.events[..], [Event::Welcome { pending: 1, .. }]),
        "{:?}",
        out.events
    );
    assert_eq!(out.send.len(), 1);
    assert_eq!(e.live().to_plain(), mine);
}

#[test]
fn a_re_pin_after_my_own_pending_re_pin_of_the_same_component_depends_on_it() {
    // Mine, then mine again: another part, then another state of it. Different fields of one
    // `ref`, but one value for conflicts: refusing the first (`invalid`: the state is gone, say)
    // takes the second out too, never leaving p1 at 3, which nobody chose.
    let start = pinned_doc("Bracket1", "p1", 2);
    let mut e = engine("u1.c1", Value::from_plain(&start).unwrap(), 0);
    let first = e
        .local_change(
            &pinned_doc("Bracket1", "p2", 2),
            BTreeSet::new(),
            "u1.c1#1",
            "repin",
            false,
            1,
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        set_paths(&first.change.ops),
        vec![path(&["components", "k2", "ref", "document"])]
    );
    let second = e
        .local_change(
            &pinned_doc("Bracket1", "p2", 3),
            BTreeSet::new(),
            "u1.c1#2",
            "repin",
            false,
            2,
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        set_paths(&second.change.ops),
        vec![path(&["components", "k2", "ref", "seq"])]
    );
    assert_eq!(&*second.change.depends, &[Arc::from("u1.c1#1")]);

    let out = e.receive(rejected("u1.c1#1", RejectCode::Invalid));
    let [
        Event::Refused {
            change_id,
            code: RejectCode::Invalid,
            rolled_back,
            ..
        },
    ] = &out.events[..]
    else {
        panic!("{:?}", out.events)
    };
    assert_eq!(&**change_id, "u1.c1#1");
    let ids: Vec<&str> = rolled_back.iter().map(|r| &*r.change_id).collect();
    assert_eq!(ids, ["u1.c1#1", "u1.c1#2"]);
    assert_eq!(e.pending_count(), 0);
    assert_eq!(e.live().to_plain(), start);
    assert_eq!(e.confirmed().to_plain(), start);
    // The second went out: its own answer (`dependency`) settles nothing more.
    let out = e.receive(rejected("u1.c1#2", RejectCode::Dependency));
    assert!(out.events.is_empty(), "{:?}", out.events);
}
