use std::collections::BTreeSet;
use std::sync::Arc;

use oswx_core::{
    Op, OpError, PROTECTED, PROTECTED_PATHS, Plain, Pos, Value, Write, is_protected, removed,
    writes,
};

fn s(t: &str) -> Plain {
    Plain::from(t)
}
fn m(pairs: Vec<(&str, Plain)>) -> Plain {
    Plain::Map(pairs.into_iter().map(|(k, v)| (s(k), v)).collect())
}
fn arr(items: &[&str]) -> Plain {
    Plain::Array(items.iter().map(|i| s(i)).collect())
}
fn p(items: &[&str]) -> Vec<Arc<str>> {
    items.iter().map(|i| Arc::from(*i)).collect()
}
fn item(id: &str) -> Plain {
    m(vec![("id", s(id)), ("n", Plain::from(1))])
}
fn set(path: Plain, value: Plain) -> Plain {
    m(vec![("op", s("set")), ("path", path), ("value", value)])
}
fn unset(path: Plain) -> Plain {
    m(vec![("op", s("unset")), ("path", path)])
}
fn insert(list: Plain, it: Plain, pos: Plain) -> Plain {
    m(vec![
        ("op", s("insert")),
        ("list", list),
        ("item", it),
        ("pos", pos),
    ])
}
fn remove(list: Plain, id: Plain) -> Plain {
    m(vec![("op", s("remove")), ("list", list), ("id", id)])
}
fn mv(list: Plain, id: Plain, pos: Plain) -> Plain {
    m(vec![
        ("op", s("move")),
        ("list", list),
        ("id", id),
        ("pos", pos),
    ])
}
fn invalid(r: Result<Op, OpError>) {
    assert!(matches!(r, Err(OpError::Invalid(_))), "got {r:?}");
}
fn nested(depth: usize) -> Plain {
    let mut v = Plain::from(1);
    for _ in 0..depth {
        v = Plain::Array(vec![v]);
    }
    v
}

fn samples() -> Vec<Plain> {
    vec![
        set(arr(&["a", "b"]), Plain::from(1)),
        unset(arr(&["a"])),
        insert(arr(&["feats"]), item("u.c.1"), s("V")),
        remove(arr(&["feats"]), s("u.c.1")),
        mv(arr(&["feats"]), s("u.c.1"), s("V")),
    ]
}

fn ops() -> Vec<Op> {
    samples()
        .iter()
        .map(|w| Op::from_wire(w).unwrap())
        .collect()
}

#[test]
fn round_trips() {
    for w in samples() {
        let op = Op::from_wire(&w).unwrap();
        assert_eq!(op.to_wire(), w);
        assert_eq!(Op::from_wire(&op.to_wire()).unwrap(), op);
    }
}

#[test]
fn keyed_value_round_trips() {
    let v = m(vec![(
        "$list",
        Plain::Array(vec![Plain::Array(vec![s("V"), item("x")])]),
    )]);
    let w = set(arr(&["a"]), v);
    let op = Op::from_wire(&w).unwrap();
    assert!(matches!(
        &op,
        Op::Set {
            value: Value::Keyed(_),
            ..
        }
    ));
    assert_eq!(op.to_wire(), w);
}

#[test]
fn unknown_fields_are_dropped() {
    let w = m(vec![
        ("op", s("set")),
        ("path", arr(&["a"])),
        ("value", Plain::from(1)),
        ("evil", Plain::Boolean(true)),
    ]);
    let op = Op::from_wire(&w).unwrap();
    assert_eq!(op.to_wire(), set(arr(&["a"]), Plain::from(1)));
}

#[test]
fn tilde_segments_are_legal() {
    Op::from_wire(&set(arr(&["~derived"]), Plain::from(1))).unwrap();
}

#[test]
fn bad_paths() {
    invalid(Op::from_wire(&set(Plain::Array(vec![]), Plain::from(1))));
    let long: Vec<String> = (0..65).map(|i| i.to_string()).collect();
    let refs: Vec<&str> = long.iter().map(String::as_str).collect();
    invalid(Op::from_wire(&set(arr(&refs), Plain::from(1))));
    Op::from_wire(&set(arr(&refs[..64]), Plain::from(1))).unwrap();
    invalid(Op::from_wire(&set(
        arr(&[&"x".repeat(201)]),
        Plain::from(1),
    )));
    Op::from_wire(&set(arr(&[&"x".repeat(200)]), Plain::from(1))).unwrap();
    invalid(Op::from_wire(&set(arr(&[""]), Plain::from(1))));
    invalid(Op::from_wire(&set(
        Plain::Array(vec![Plain::from(1)]),
        Plain::from(1),
    )));
    invalid(Op::from_wire(&set(s("a"), Plain::from(1))));
    invalid(Op::from_wire(&set(Plain::Nil, Plain::from(1))));
    // List paths and ids obey the same limits.
    invalid(Op::from_wire(&remove(arr(&[]), s("a"))));
    invalid(Op::from_wire(&remove(arr(&["l"]), s(""))));
    invalid(Op::from_wire(&remove(arr(&["l"]), s(&"x".repeat(201)))));
    invalid(Op::from_wire(&remove(arr(&refs), s("a"))));
}

#[test]
fn the_wire_list_key_is_never_a_segment() {
    // `$list` as a map key would make the document unreadable in its own wire form.
    let l = |segs: &[&str]| arr(segs);
    for path in [&["$list"][..], &["a", "$list"], &["$list", "b"]] {
        invalid(Op::from_wire(&set(l(path), Plain::from(1))));
        invalid(Op::from_wire(&unset(l(path))));
        invalid(Op::from_wire(&insert(l(path), item("u.c.1"), s("V"))));
        invalid(Op::from_wire(&remove(l(path), s("u.c.1"))));
        invalid(Op::from_wire(&mv(l(path), s("u.c.1"), s("V"))));
    }
    invalid(Op::from_wire(&remove(l(&["l"]), s("$list"))));
    invalid(Op::from_wire(&mv(l(&["l"]), s("$list"), s("V"))));
    invalid(Op::from_wire(&insert(l(&["l"]), item("$list"), s("V"))));
    // Similar names are ordinary.
    for seg in ["$lists", "list", "$", "x$list"] {
        Op::from_wire(&set(l(&["a", seg]), Plain::from(1))).unwrap();
        Op::from_wire(&insert(l(&[seg]), item(seg), s("V"))).unwrap();
    }
}

#[test]
fn protected_first_segment() {
    for k in PROTECTED {
        invalid(Op::from_wire(&set(arr(&[k, "x"]), Plain::from(1))));
        invalid(Op::from_wire(&unset(arr(&[k]))));
        invalid(Op::from_wire(&insert(arr(&[k]), item("a"), s("V"))));
        invalid(Op::from_wire(&remove(arr(&[k]), s("a"))));
        invalid(Op::from_wire(&mv(arr(&[k]), s("a"), s("V"))));
    }
    // Only the first segment counts.
    Op::from_wire(&set(arr(&["a", "name"]), Plain::from(1))).unwrap();
}

#[test]
fn bad_inserts() {
    let l = || arr(&["l"]);
    invalid(Op::from_wire(&insert(
        l(),
        m(vec![("n", Plain::from(1))]),
        s("V"),
    )));
    invalid(Op::from_wire(&insert(
        l(),
        m(vec![("id", Plain::from(1))]),
        s("V"),
    )));
    invalid(Op::from_wire(&insert(l(), m(vec![("id", s(""))]), s("V"))));
    invalid(Op::from_wire(&insert(
        l(),
        m(vec![("id", s(&"x".repeat(201)))]),
        s("V"),
    )));
    invalid(Op::from_wire(&insert(l(), s("not a map"), s("V"))));
    invalid(Op::from_wire(&insert(
        l(),
        Plain::Array(vec![item("a")]),
        s("V"),
    )));
}

#[test]
fn duplicate_ids_inside_an_inserted_item() {
    let entry = |pos: &str, id: &str| Plain::Array(vec![s(pos), item(id)]);
    let with_sub = |sub: Plain| m(vec![("id", s("u.c.1")), ("sub", sub)]);
    // A keyed list inside the item that names one id twice is refused.
    let dup = m(vec![(
        "$list",
        Plain::Array(vec![entry("1", "x"), entry("2", "x")]),
    )]);
    invalid(Op::from_wire(&insert(arr(&["l"]), with_sub(dup), s("V"))));
    // Deeper down too.
    let deep = m(vec![(
        "$list",
        Plain::Array(vec![Plain::Array(vec![
            s("1"),
            m(vec![
                ("id", s("y")),
                (
                    "sub",
                    m(vec![(
                        "$list",
                        Plain::Array(vec![entry("1", "x"), entry("2", "x")]),
                    )]),
                ),
            ]),
        ])]),
    )]);
    invalid(Op::from_wire(&insert(arr(&["l"]), with_sub(deep), s("V"))));
    // Distinct ids are fine, and a plain list with a repeated id is just a plain list.
    let fine = m(vec![(
        "$list",
        Plain::Array(vec![entry("1", "x"), entry("2", "y")]),
    )]);
    Op::from_wire(&insert(arr(&["l"]), with_sub(fine), s("V"))).unwrap();
    let plain = Plain::Array(vec![item("x"), item("x")]);
    let op = Op::from_wire(&insert(arr(&["l"]), with_sub(plain), s("V"))).unwrap();
    let Op::Insert { item, .. } = op else {
        panic!()
    };
    assert!(matches!(item.at(&["sub"]), Some(Value::List(_))));
}

#[test]
fn bad_positions() {
    let bad = [
        s(""),
        s("a0"),
        s("a-b"),
        s(&"a".repeat(1025)),
        Plain::from(1),
        Plain::Nil,
    ];
    for b in bad {
        invalid(Op::from_wire(&insert(arr(&["l"]), item("a"), b.clone())));
        invalid(Op::from_wire(&mv(arr(&["l"]), s("a"), b)));
    }
}

#[test]
fn wrong_types_and_missing_fields() {
    invalid(Op::from_wire(&Plain::Nil));
    invalid(Op::from_wire(&arr(&["set"])));
    invalid(Op::from_wire(&m(vec![])));
    invalid(Op::from_wire(&m(vec![("op", Plain::from(1))])));
    invalid(Op::from_wire(&m(vec![("op", Plain::Nil)])));
    invalid(Op::from_wire(&m(vec![("op", s("bogus"))])));
    invalid(Op::from_wire(&m(vec![
        ("op", s("SET")),
        ("path", arr(&["a"])),
        ("value", Plain::Nil),
    ])));
    // Each op with each field missing, and with each field the wrong type.
    for w in samples() {
        let Plain::Map(pairs) = &w else {
            unreachable!()
        };
        for i in 0..pairs.len() {
            let mut missing = pairs.clone();
            missing.remove(i);
            invalid(Op::from_wire(&Plain::Map(missing)));
            if pairs[i].0.as_str() != Some("value") {
                let mut wrong = pairs.clone();
                wrong[i].1 = Plain::Boolean(true);
                invalid(Op::from_wire(&Plain::Map(wrong)));
            }
        }
    }
    // A field given twice is ambiguous.
    invalid(Op::from_wire(&m(vec![
        ("op", s("unset")),
        ("path", arr(&["a"])),
        ("path", arr(&["b"])),
    ])));
    // Non-string keys are not known fields.
    invalid(Op::from_wire(&Plain::Map(vec![(Plain::from(1), s("set"))])));
}

#[test]
fn hostile_values() {
    let a = || arr(&["a"]);
    invalid(Op::from_wire(&set(a(), Plain::Binary(vec![1, 2]))));
    invalid(Op::from_wire(&set(a(), Plain::Ext(1, vec![1]))));
    invalid(Op::from_wire(&set(a(), Plain::F64(f64::NAN))));
    invalid(Op::from_wire(&set(a(), Plain::F64(f64::INFINITY))));
    invalid(Op::from_wire(&set(
        a(),
        Plain::Array(vec![Plain::F32(f32::NAN)]),
    )));
    invalid(Op::from_wire(&set(a(), nested(65))));
    Op::from_wire(&set(a(), nested(64))).unwrap();
    // A plain list that plain data would read as keyed is refused; its keyed form is not.
    invalid(Op::from_wire(&set(
        a(),
        Plain::Array(vec![item("u2.c1.1")]),
    )));
    let keyed = m(vec![(
        "$list",
        Plain::Array(vec![Plain::Array(vec![s("V"), item("u2.c1.1")])]),
    )]);
    Op::from_wire(&set(a(), keyed)).unwrap();
    // The inserted item is checked as a value too.
    let nan = m(vec![("id", s("a")), ("x", Plain::F64(f64::NAN))]);
    invalid(Op::from_wire(&insert(arr(&["l"]), nan, s("V"))));
    let bin = m(vec![("id", s("a")), ("b", Plain::Binary(vec![]))]);
    invalid(Op::from_wire(&insert(arr(&["l"]), bin, s("V"))));
}

#[test]
fn writes_of_each_op() {
    let expected: BTreeSet<Write> = [
        Write::At(p(&["a", "b"])),
        Write::At(p(&["a"])),
        Write::At(p(&["feats", "u.c.1"])),
        Write::Position(p(&["feats"]), Arc::from("u.c.1")),
    ]
    .into_iter()
    .collect();
    assert_eq!(writes(&ops()), expected);
    assert!(writes(&[]).is_empty());
}

#[test]
fn writes_per_op() {
    let all = ops();
    let at = BTreeSet::from([Write::At(p(&["feats", "u.c.1"]))]);
    assert_eq!(writes(&all[2..3]), at);
    assert_eq!(writes(&all[3..4]), at);
    assert_eq!(
        writes(&all[4..5]),
        BTreeSet::from([Write::Position(p(&["feats"]), Arc::from("u.c.1"))])
    );
}

#[test]
fn removed_item_paths() {
    assert_eq!(removed(&ops()), BTreeSet::from([p(&["feats", "u.c.1"])]));
    assert!(removed(&[]).is_empty());
}

#[test]
fn pos_is_kept() {
    let Op::Insert { pos, .. } = Op::from_wire(&samples()[2]).unwrap() else {
        panic!()
    };
    assert_eq!(pos, Pos::parse("V").unwrap());
}

#[test]
fn an_item_id_of_dollar_list_is_refused() {
    // On the wire.
    invalid(Op::from_wire(&insert(arr(&["l"]), item("$list"), s("V"))));
    // Hand-built: `$list` is no item id, so the insert claims no write (`apply` refuses it);
    // a similar id is an ordinary one.
    let insert_of = |id: &str| Op::Insert {
        list: p(&["l"]),
        item: Value::from_plain(&item(id)).unwrap_or_else(|_| {
            // `from_plain` refuses a keyed list of `$list`, not a lone map.
            unreachable!()
        }),
        pos: Pos::parse("V").unwrap(),
    };
    assert_eq!(writes(&[insert_of("$lists")]).len(), 1);
    assert!(writes(&[insert_of("$list")]).is_empty());
}

fn refused(r: Result<Op, OpError>, what: &str) {
    match r {
        Err(OpError::Invalid(m)) => assert_eq!(m, format!("{what} cannot be changed")),
        other => panic!("expected a refusal of {what}, got {other:?}"),
    }
}

#[test]
fn the_per_user_keys_of_an_assembly_are_protected() {
    for k in [
        "large_assembly_mode",
        "mate_counter",
        "active_alternate_position",
    ] {
        assert!(PROTECTED.contains(&k), "{k}");
        refused(Op::from_wire(&set(arr(&[k]), Plain::from(1))), k);
        refused(Op::from_wire(&unset(arr(&[k]))), k);
    }
}

#[test]
fn explode_active_is_protected_at_any_depth_below_it() {
    assert_eq!(PROTECTED_PATHS, [&["explode", "active"][..]]);
    let at = "explode.active";
    refused(
        Op::from_wire(&set(arr(&["explode", "active"]), Plain::Boolean(true))),
        at,
    );
    refused(Op::from_wire(&unset(arr(&["explode", "active"]))), at);
    refused(
        Op::from_wire(&set(arr(&["explode", "active", "x"]), Plain::from(1))),
        "explode.active.x",
    );
    refused(
        Op::from_wire(&insert(arr(&["explode"]), item("active"), s("V"))),
        at,
    );
    refused(Op::from_wire(&remove(arr(&["explode"]), s("active"))), at);
    refused(
        Op::from_wire(&mv(arr(&["explode"]), s("active"), s("V"))),
        at,
    );
}

#[test]
fn a_set_above_explode_active_may_not_carry_it() {
    refused(
        Op::from_wire(&set(
            arr(&["explode"]),
            m(vec![
                ("steps", Plain::Array(vec![])),
                ("active", Plain::Boolean(true)),
            ]),
        )),
        "explode.active",
    );
    Op::from_wire(&set(
        arr(&["explode"]),
        m(vec![("steps", Plain::Array(vec![]))]),
    ))
    .unwrap();
    Op::from_wire(&set(arr(&["explode", "steps"]), Plain::Array(vec![]))).unwrap();
    // The same, whole document at the root, and in an item of a list.
    Op::from_wire(&set(arr(&["a", "explode", "active"]), Plain::from(1))).unwrap();
    Op::from_wire(&set(
        arr(&["a"]),
        m(vec![("explode", m(vec![("active", Plain::from(1))]))]),
    ))
    .unwrap();
}

#[test]
fn is_protected_table() {
    let yes: &[&[&str]] = &[
        &["name"],
        &["mate_counter"],
        &["active_alternate_position", "x"],
        &["explode", "active"],
        &["explode", "active", "x"],
    ];
    let no: &[&[&str]] = &[
        &[],
        &["explode"],
        &["explode", "steps"],
        &["features", "name"],
        &["features", "f1", "explode", "active"],
        &["a", "mate_counter"],
    ];
    for path in yes {
        assert!(is_protected(&p(path)), "{path:?}");
    }
    for path in no {
        assert!(!is_protected(&p(path)), "{path:?}");
    }
}
