//! The simulation's checker (`common::sim::explained`): the refusals it accepts as explained by
//! what the server's log shows.

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use common::sim::explained;
use common::{load, path};
use oswx_core::{
    Change, ChangeEvent, Head, Index, Known, Op, Refusal, RejectCode, Rules, Seq, Value, decide,
};
use serde_json::json;

const ME: &str = "u1.c1";

fn set(p: &[&str], v: Value) -> Op {
    Op::Set {
        path: path(p),
        value: v,
    }
}

fn change(id: &str, base: Seq, ops: Vec<Op>) -> Change {
    Change {
        change_id: Arc::from(id),
        base,
        ops,
        reads: BTreeSet::new(),
        depends: Vec::new(),
        undo_of: None,
        command: Arc::from("repin"),
        format_version: None,
    }
}

/// A re-pin of component `k1` to another document: `ref/version` dropped, `document` and `seq` set.
fn repin(id: &str, base: Seq) -> Change {
    change(
        id,
        base,
        vec![
            Op::Unset {
                path: path(&["components", "k1", "ref", "version"]),
            },
            set(
                &["components", "k1", "ref", "document"],
                Value::Str(Arc::from("d2")),
            ),
            set(&["components", "k1", "ref", "seq"], Value::Int(3)),
        ],
    )
}

fn event(seq: Seq, client: &str, c: &Change) -> ChangeEvent {
    ChangeEvent {
        seq,
        client_id: Arc::from(client),
        author: "u1".into(),
        author_name: String::new(),
        change_id: c.change_id.clone(),
        ops: c.ops.clone(),
        command: c.command.clone(),
        undo_of: None,
        reverts: None,
    }
}

/// A client whose own re-pin of a component was taken (its answer lost to a restart that brought
/// the re-pin back as pending, or rolled back), and who then re-pinned the same component again
/// from a base before it, is refused `invalid`: its own earlier write is no conflict (the server
/// takes it as seen), yet the `version` it unsets is gone. The earlier re-pin in the log is the cause.
#[test]
fn a_repin_after_its_own_taken_repin_of_the_same_component_is_explained() {
    let head = Head {
        seq: 48,
        doc: load(json!({"components": [
            {"id": "k1", "name": "Base1", "fixed": true, "x": 0.5,
             "ref": {"document": "d1", "seq": 0, "version": "Rev A"}},
        ]})),
        index: Index::default(),
    };
    let first = repin("u1.c1#21", 48);
    let known = |_: &str| Known::Accepted;
    let taken = decide(
        &head,
        &Arc::from(ME),
        &first,
        &known,
        None,
        &Rules::openswx(),
    )
    .expect("the first re-pin is taken");
    let head = Head {
        seq: taken.seq,
        doc: taken.doc,
        index: taken.index,
    };
    let second = repin("u1.c1#22", 48);
    let refusal = decide(
        &head,
        &Arc::from(ME),
        &second,
        &known,
        None,
        &Rules::openswx(),
    )
    .expect_err("the version it unsets is gone");
    assert!(matches!(refusal, Refusal::Invalid(_)), "{refusal:?}");

    let log = vec![event(49, ME, &first)];
    assert!(explained(ME, &second, RejectCode::Invalid, &log));
    // Another client's re-pin would have made it stale, not invalid: no explanation. Nor is a
    // re-pin of another component, or one from a base the log's re-pin came before.
    let theirs = vec![event(49, "u2.c1", &first)];
    assert!(!explained(ME, &second, RejectCode::Invalid, &theirs));
    let after = repin("u1.c1#23", 49);
    assert!(!explained(ME, &after, RejectCode::Invalid, &log));
    let other = change(
        "u1.c1#24",
        48,
        vec![Op::Unset {
            path: path(&["components", "k2", "ref", "version"]),
        }],
    );
    assert!(!explained(ME, &other, RejectCode::Invalid, &log));
}
