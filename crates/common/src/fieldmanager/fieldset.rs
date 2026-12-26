//! A field set and the comparison of two objects, over `serde_json::Value`.
//!
//! Port of the parts of `sigs.k8s.io/structured-merge-diff/v6` the Update path
//! needs: `fieldpath.Set` (`fieldpath/set.go`), its `FieldsV1` encoding
//! (`fieldpath/serialize.go`, and `managedfields/internal/fields.go`
//! `FieldsToSet` / `SetToFields`), `typed.TypedValue.ToFieldSet` and
//! `TypedValue.Compare` (`typed/typed.go`, `typed/compare.go`).
//!
//! DEVIATION (tracked in #2701's follow-up): upstream's walkers are driven by
//! the OpenAPI schema (`typeconverter.go`), which says whether a field is a
//! struct, a granular map, a set, an associative list keyed by which fields,
//! or atomic. This tree has no per-type schema, so [`FieldKind`] is inferred
//! from the field name from a small table of the well-known shapes; anything
//! else is a struct (objects) or an atomic leaf (lists).

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use super::schema::{ListKind, StructType, Type};

/// `fieldpath.Set` (fieldpath/set.go:32-39): `Members` lists the fields that
/// are part of the set, `Children` the fields that have members below them,
/// as two separate collections kept sorted by `PathElement.Compare`. An
/// element can be in both (`"."` in `FieldsV1`), and two elements that
/// compare equal without being the same one can be in one each.
#[derive(Debug, Clone, Default)]
pub struct Set {
    members: Vec<El>,
    children: Vec<(El, Set)>,
}

/// A path element in its text form (`f:name`, `k:{..}`, `v:..`, `i:n`) with
/// the parsed form that orders and compares it; field names compare by text.
#[derive(Debug, Clone)]
struct El {
    text: String,
    pe: Option<Pe>,
}

impl El {
    fn new(text: &str) -> El {
        let pe = match parse_pe(text) {
            Pe::Field(_) => None,
            p => Some(p),
        };
        El {
            text: text.to_string(),
            pe,
        }
    }
}

/// `PathElement.Compare` of two elements.
fn el_cmp(a: &El, b: &El) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (&a.pe, &b.pe) {
        (Some(x), Some(y)) => pe_cmp(x, y),
        (None, None) => a.text.cmp(&b.text),
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
    }
}

fn el_less(a: &El, b: &El) -> bool {
    el_cmp(a, b) == std::cmp::Ordering::Less
}

/// `PathElement.Equals` of two elements.
fn el_eq(a: &El, b: &El) -> bool {
    match (&a.pe, &b.pe) {
        (Some(x), Some(y)) => pe_eq(x, y),
        (None, None) => a.text == b.text,
        _ => false,
    }
}

/// `sort.Search(len, func(i) { return !v[i].Less(probe) })`, the search of
/// every `PathElementSet` / `SetNodeMap` operation.
fn lower_bound<T>(v: &[T], probe: &El, el: impl Fn(&T) -> &El) -> usize {
    go_search(v.len(), |i| !el_less(el(&v[i]), probe))
}

/// `PathElementSet.Insert` (fieldpath/element.go:257-271).
fn members_insert(v: &mut Vec<El>, pe: El) {
    let loc = lower_bound(v, &pe, |e| e);
    if loc == v.len() {
        v.push(pe);
    } else if !el_eq(&v[loc], &pe) {
        v.insert(loc, pe);
    }
}

/// `PathElementSet.Has` (:346-357).
fn members_has(v: &[El], pe: &El) -> bool {
    let loc = lower_bound(v, pe, |e| e);
    loc < v.len() && el_eq(&v[loc], pe)
}

/// `PathElementSet.Union` (:274-297): on equal elements the one of `b` is kept.
fn members_union(a: &[El], b: &[El]) -> Vec<El> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        if el_less(&a[i], &b[j]) {
            out.push(a[i].clone());
            i += 1;
        } else {
            out.push(b[j].clone());
            if !el_less(&b[j], &a[i]) {
                i += 1;
            }
            j += 1;
        }
    }
    out.extend_from_slice(&a[i..]);
    out.extend_from_slice(&b[j..]);
    out
}

/// `PathElementSet.Intersection` (:299-318).
fn members_intersection(a: &[El], b: &[El]) -> Vec<El> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        if el_less(&a[i], &b[j]) {
            i += 1;
        } else {
            if !el_less(&b[j], &a[i]) {
                out.push(a[i].clone());
                i += 1;
            }
            j += 1;
        }
    }
    out
}

/// `PathElementSet.Difference` (:320-340).
fn members_difference(a: &[El], b: &[El]) -> Vec<El> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        if el_less(&a[i], &b[j]) {
            out.push(a[i].clone());
            i += 1;
        } else {
            if !el_less(&b[j], &a[i]) {
                i += 1;
            }
            j += 1;
        }
    }
    out.extend_from_slice(&a[i..]);
    out
}

impl PartialEq for Set {
    /// `Set.Equals` (set.go:372-374): `PathElementSet.Equals` and
    /// `SetNodeMap.Equals`.
    fn eq(&self, other: &Set) -> bool {
        self.members.len() == other.members.len()
            && self
                .members
                .iter()
                .zip(&other.members)
                .all(|(a, b)| el_eq(a, b))
            && self.children.len() == other.children.len()
            && self
                .children
                .iter()
                .zip(&other.children)
                .all(|(a, b)| el_eq(&a.0, &b.0) && a.1 == b.1)
    }
}

impl Eq for Set {}

impl Set {
    pub fn new() -> Self {
        Self::default()
    }

    /// `Set.Empty`: no member in this set or any child set.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty() && self.children.iter().all(|(_, s)| s.is_empty())
    }

    /// `SetNodeMap.Descend` (set.go:488-503): the child set of `el`, made
    /// when there is none equal to it.
    fn descend(&mut self, el: &El) -> &mut Set {
        let loc = lower_bound(&self.children, el, |c| &c.0);
        if !(loc < self.children.len() && el_eq(&self.children[loc].0, el)) {
            self.children.insert(loc, (el.clone(), Set::new()));
        }
        &mut self.children[loc].1
    }

    /// `SetNodeMap.Get` (set.go:525-538).
    fn get(&self, el: &El) -> Option<&Set> {
        let loc = lower_bound(&self.children, el, |c| &c.0);
        self.children
            .get(loc)
            .filter(|(e, _)| el_eq(e, el))
            .map(|(_, s)| s)
    }

    /// `Set.Insert` (set.go:67-83): a path of one element is a member, a
    /// longer one makes the child sets down to its last element.
    pub fn insert(&mut self, path: &[String]) {
        let Some((last, init)) = path.split_last() else {
            return;
        };
        let mut node = self;
        for element in init {
            node = node.descend(&El::new(element));
        }
        members_insert(&mut node.members, El::new(last));
    }

    /// `Set.Has` (set.go:360-377).
    pub fn has(&self, path: &[String]) -> bool {
        let Some((last, init)) = path.split_last() else {
            return false;
        };
        let mut node = self;
        for element in init {
            match node.get(&El::new(element)) {
                Some(child) => node = child,
                None => return false,
            }
        }
        members_has(&node.members, &El::new(last))
    }

    /// `Set.Union` (set.go:79-87), with `SetNodeMap.Union` (:556-583): the
    /// element of `self` is kept for a child set.
    pub fn union(&self, other: &Set) -> Set {
        let (a, b) = (&self.children, &other.children);
        let mut children = Vec::with_capacity(a.len() + b.len());
        let (mut i, mut j) = (0, 0);
        while i < a.len() && j < b.len() {
            if el_less(&a[i].0, &b[j].0) {
                children.push(a[i].clone());
                i += 1;
            } else {
                if !el_less(&b[j].0, &a[i].0) {
                    children.push((a[i].0.clone(), a[i].1.union(&b[j].1)));
                    i += 1;
                } else {
                    children.push(b[j].clone());
                }
                j += 1;
            }
        }
        children.extend_from_slice(&a[i..]);
        children.extend_from_slice(&b[j..]);
        Set {
            members: members_union(&self.members, &other.members),
            children,
        }
    }

    /// `Set.Intersection` (set.go:89-97), with `SetNodeMap.Intersection`
    /// (:585-605).
    pub fn intersection(&self, other: &Set) -> Set {
        let (a, b) = (&self.children, &other.children);
        let mut children = Vec::new();
        let (mut i, mut j) = (0, 0);
        while i < a.len() && j < b.len() {
            if el_less(&a[i].0, &b[j].0) {
                i += 1;
            } else {
                if !el_less(&b[j].0, &a[i].0) {
                    let res = a[i].1.intersection(&b[j].1);
                    if !res.is_empty() {
                        children.push((a[i].0.clone(), res));
                    }
                    i += 1;
                }
                j += 1;
            }
        }
        Set {
            members: members_intersection(&self.members, &other.members),
            children,
        }
    }

    /// `Set.Difference` (set.go:105-111), with `SetNodeMap.Difference`
    /// (:607-641): the paths of `self` that are not members of `other` (a
    /// path's children are not removed with it).
    pub fn difference(&self, other: &Set) -> Set {
        let (a, b) = (&self.children, &other.children);
        let mut children = Vec::new();
        let (mut i, mut j) = (0, 0);
        while i < a.len() && j < b.len() {
            if el_less(&a[i].0, &b[j].0) {
                children.push(a[i].clone());
                i += 1;
            } else {
                if !el_less(&b[j].0, &a[i].0) {
                    let diff = a[i].1.difference(&b[j].1);
                    if !diff.is_empty() {
                        children.push((a[i].0.clone(), diff));
                    }
                    i += 1;
                }
                j += 1;
            }
        }
        children.extend_from_slice(&a[i..]);
        Set {
            members: members_difference(&self.members, &other.members),
            children,
        }
    }

    /// `Set.RecursiveDifference` (set.go:121-126), with
    /// `SetNodeMap.RecursiveDifference` (:643-677): also removes everything
    /// under a member of `other`.
    pub fn recursive_difference(&self, other: &Set) -> Set {
        let (a, b) = (&self.children, &other.children);
        let mut children = Vec::new();
        let (mut i, mut j) = (0, 0);
        while i < a.len() && j < b.len() {
            if el_less(&a[i].0, &b[j].0) {
                if !members_has(&other.members, &a[i].0) {
                    children.push(a[i].clone());
                }
                i += 1;
            } else {
                if !el_less(&b[j].0, &a[i].0) {
                    if !members_has(&other.members, &a[i].0) {
                        let diff = a[i].1.recursive_difference(&b[j].1);
                        if !diff.is_empty() {
                            children.push((a[i].0.clone(), diff));
                        }
                    }
                    i += 1;
                }
                j += 1;
            }
        }
        for c in &a[i..] {
            if !members_has(&other.members, &c.0) {
                children.push(c.clone());
            }
        }
        Set {
            members: members_difference(&self.members, &other.members),
            children,
        }
    }

    /// `Set.FilterIncludeMatches` (fieldpath/set.go:323-342) and
    /// `SetNodeMap.FilterIncludeMatches` (:704-728): only the field paths
    /// `pattern` matches. A member is kept when a matcher at its level matches
    /// it; a child set is filtered by the first matching matcher's child
    /// (wildcards sort first) and kept when something is left.
    pub fn filter_include_matches(&self, pattern: &SetMatcher) -> Set {
        if pattern.wildcard {
            return self.clone();
        }
        let mut members = Vec::new();
        for m in &self.members {
            if pattern
                .members
                .iter()
                .any(|(pm, _)| *pm == PathElementMatcher::Any || pm.matches(&m.text))
            {
                members_insert(&mut members, m.clone());
            }
        }
        let mut children = Vec::new();
        for (el, node) in &self.children {
            let matcher = pattern
                .members
                .iter()
                .find(|(pm, _)| *pm == PathElementMatcher::Any)
                .or_else(|| pattern.members.iter().find(|(pm, _)| pm.matches(&el.text)));
            if let Some((_, child_matcher)) = matcher {
                let child = node.filter_include_matches(child_matcher);
                if !child.is_empty() {
                    children.push((el.clone(), child));
                }
            }
        }
        Set { members, children }
    }

    /// `Set.Iterate` (set.go:398-415): every member path, preorder: the
    /// members of a set first, then each child set.
    pub fn members(&self) -> Vec<Vec<String>> {
        fn walk(node: &Set, path: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
            for m in &node.members {
                let mut p = path.clone();
                p.push(m.text.clone());
                out.push(p);
            }
            for (el, child) in &node.children {
                path.push(el.text.clone());
                walk(child, path, out);
                path.pop();
            }
        }
        let mut out = Vec::new();
        walk(self, &mut Vec::new(), &mut out);
        out
    }

    /// `SetToFields` (fields.go) / `Set.emitContentsV1` (serialize.go): the
    /// `FieldsV1` object, walking members and children together in order.
    pub fn to_fields_v1(&self) -> Value {
        Value::Object(self.emit_v1(false))
    }

    fn emit_v1(&self, include_self: bool) -> Map<String, Value> {
        use std::cmp::Ordering;
        let mut map = Map::new();
        if include_self && !(self.members.is_empty() && self.children.is_empty()) {
            map.insert(".".to_string(), Value::Object(Map::new()));
        }
        let (mut mi, mut ci) = (0, 0);
        let empty = || Value::Object(Map::new());
        while mi < self.members.len() && ci < self.children.len() {
            let (m, (c, child)) = (&self.members[mi], &self.children[ci]);
            match el_cmp(m, c) {
                Ordering::Less => {
                    map.insert(wire_element(&m.text), empty());
                    mi += 1;
                }
                Ordering::Greater => {
                    map.insert(wire_element(&c.text), Value::Object(child.emit_v1(false)));
                    ci += 1;
                }
                Ordering::Equal => {
                    map.insert(wire_element(&c.text), Value::Object(child.emit_v1(true)));
                    mi += 1;
                    ci += 1;
                }
            }
        }
        for m in &self.members[mi..] {
            map.insert(wire_element(&m.text), empty());
        }
        for (c, child) in &self.children[ci..] {
            map.insert(wire_element(&c.text), Value::Object(child.emit_v1(false)));
        }
        map
    }

    /// `readIterV1` (serialize.go): the child set read from a `FieldsV1`
    /// object (`None` when it has no children) and whether the object is also
    /// (or only) a member of its parent. `None` when a key is not a path
    /// element.
    fn read_v1(fields: &Value) -> Option<(Option<Set>, bool)> {
        let obj = fields.as_object()?;
        let mut children: Option<Set> = None;
        let mut is_member = false;
        for (k, v) in obj {
            if k == "." {
                is_member = true;
                continue;
            }
            // `DeserializePathElement` (fieldpath/serialize-pe.go:84-127): a key
            // shorter than 2 bytes, without the colon, or a known type whose
            // text does not parse is an error (readIterV1 reports it, the set
            // is then not used); a type this version does not know
            // (`ErrUnknownPathElementType`) is dropped without a trace, as
            // `readIterV1` does (serialize.go:185-195).
            let kb = k.as_bytes();
            if kb.len() < 2 || kb[1] != b':' {
                return None;
            }
            let rest = &k[2..];
            match kb[0] {
                b'f' => {}
                b'v' => {
                    serde_json::from_str::<Value>(rest).ok()?;
                }
                b'k' => {
                    if !matches!(
                        serde_json::from_str::<Value>(rest).ok()?,
                        Value::Object(_) | Value::Null
                    ) {
                        return None;
                    }
                }
                b'i' => {
                    rest.parse::<i64>().ok()?;
                }
                _ => continue,
            }
            let el = El::new(&stored_element(k));
            let (grandchildren, child_is_member) = Set::read_v1(v)?;
            if child_is_member {
                let set = children.get_or_insert_with(Set::new);
                members_insert(&mut set.members, el.clone());
            }
            if let Some(g) = grandchildren {
                let set = children.get_or_insert_with(Set::new);
                *set.descend(&el) = g;
            }
        }
        if children.is_none() {
            is_member = true;
        }
        Some((children, is_member))
    }

    /// `FieldsToSet` (fields.go): `None` when a key is not a path element.
    pub fn from_fields_v1(fields: &Value) -> Option<Set> {
        Some(Set::read_v1(fields)?.0.unwrap_or_default())
    }

    /// Decode a whole managed set: the root of a `FieldsV1` is never a member.
    pub fn from_root_fields_v1(fields: &Value) -> Option<Set> {
        Set::from_fields_v1(fields)
    }
}

/// What the (absent) schema would say about a field.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FieldKind {
    Struct,
    /// A granular map (`labels`): the map itself is a member.
    Map,
    /// An associative list keyed by these fields.
    KeyedList(&'static [&'static str]),
    /// A `listType=set` of scalars.
    ScalarSet,
    /// `+structType=atomic` / `+mapType=atomic`: the whole value is one leaf
    /// (`metav1.LabelSelector`, `Service.spec.selector`, ...).
    Atomic,
}

pub fn field_kind(name: &str) -> FieldKind {
    match name {
        "labels" | "annotations" | "data" | "binaryData" | "stringData" | "nodeSelector"
        | "matchLabels" | "limits" | "requests" | "capacity" | "allocatable" => FieldKind::Map,
        "containers"
        | "initContainers"
        | "ephemeralContainers"
        | "volumes"
        | "env"
        | "imagePullSecrets" => FieldKind::KeyedList(&["name"]),
        "volumeMounts" => FieldKind::KeyedList(&["mountPath"]),
        "volumeDevices" => FieldKind::KeyedList(&["devicePath"]),
        "conditions" => FieldKind::KeyedList(&["type"]),
        "ownerReferences" => FieldKind::KeyedList(&["uid"]),
        "hostAliases" => FieldKind::KeyedList(&["ip"]),
        "finalizers" => FieldKind::ScalarSet,
        "selector" | "podSelector" | "namespaceSelector" | "labelSelector" => FieldKind::Atomic,
        _ => FieldKind::Struct,
    }
}

/// `typed.TypedValue.ToFieldSet` plus the leaf values `Compare` needs.
#[derive(Debug, Default)]
pub struct Fields {
    pub set: Set,
    /// The granular-map nodes `set` holds that `ToFieldSet` does not: `Compare`
    /// reports a map that is added as a whole (its `.` entry), `ToFieldSet`
    /// lists only its keys (see [`Fields::to_field_set`]).
    interior: Set,
    /// The other non-leaf nodes (structs, lists) of the object. `ToFieldSet`
    /// does not list them but `Compare` does when one exists on one side only
    /// (`compareWalker.compare`, typed/compare.go:96-104, `Added.Insert(path)` /
    /// `Removed.Insert(path)` for every node that is not inside a leaf), which
    /// is the `.` entry an Update records for a struct or list it created.
    nodes: Set,
    leaves: BTreeMap<Vec<String>, Value>,
}

/// The `Comparison` of `typed/compare.go`.
#[derive(Debug, Default)]
pub struct Comparison {
    pub removed: Set,
    pub modified: Set,
    pub added: Set,
}

/// `fieldpath.PathElementMatcher` (set.go:290-299): any element, or the one
/// element (`"f:name"`, `"k:{...}"`, `"v:..."`, `"i:N"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathElementMatcher {
    /// `MatchAnyPathElement()`.
    Any,
    Element(String),
}

impl PathElementMatcher {
    /// A plain field name, `PathElementMatcher{PathElement{FieldName}}`.
    pub fn field(name: &str) -> Self {
        Self::Element(format!("f:{name}"))
    }

    /// A list index, `PathElementMatcher{PathElement{Index}}`.
    pub fn index(index: usize) -> Self {
        Self::Element(format!("i:{index}"))
    }

    /// A scalar or set-type list element, `PathElement{Value}`.
    pub fn value(value: &Value) -> Self {
        Self::Element(set_element_key(value))
    }

    /// A list-map key, `PathElement{Key}`: the key fields as a sorted JSON
    /// object. `None` when there is no key field (upstream: "associative list
    /// key type path elements must have at least one key").
    pub fn key(keys: &[(&str, Value)]) -> Option<Self> {
        if keys.is_empty() {
            return None;
        }
        let sorted: Map<String, Value> = keys
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        Some(Self::Element(key_text(&Value::Object(sorted))))
    }

    fn matches(&self, element: &str) -> bool {
        match self {
            Self::Any => true,
            Self::Element(e) => e == element || element_equals(e, element),
        }
    }
}

/// `fieldpath.SetMatcher` (set.go:229-239): a `Set` with wildcards.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SetMatcher {
    wildcard: bool,
    members: Vec<(PathElementMatcher, SetMatcher)>,
}

impl SetMatcher {
    /// `MatchAnySet()`.
    pub fn any() -> Self {
        Self {
            wildcard: true,
            members: Vec::new(),
        }
    }

    /// `PrefixMatcher(parts...)` (set.go:171-209): every field path prefixed
    /// by `parts`.
    pub fn prefix(parts: &[PathElementMatcher]) -> Self {
        let mut current = Self::any();
        for part in parts.iter().rev() {
            current = Self {
                wildcard: false,
                members: vec![(part.clone(), current)],
            };
        }
        current
    }

    /// `SetMatcher.Merge` (set.go:255-273): matches what either matches.
    pub fn merge(&self, other: &SetMatcher) -> SetMatcher {
        if self.wildcard || other.wildcard {
            return Self::any();
        }
        let mut members = self.members.clone();
        for (path, child) in &other.members {
            match members.iter_mut().find(|(p, _)| p == path) {
                Some((_, existing)) => *existing = existing.merge(child),
                None => members.push((path.clone(), child.clone())),
            }
        }
        Self {
            wildcard: false,
            members,
        }
    }
}

/// `fieldpath.Filter` (set.go:767-780): what a strategy tells the field
/// manager it resets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Filter {
    /// `NewExcludeSetFilter`: removes the paths in the set and everything under
    /// them.
    Exclude(Set),
    /// `NewIncludeMatcherFilter`: removes everything the matcher does not
    /// match.
    IncludeMatcher(SetMatcher),
}

impl Filter {
    /// `NewIncludeMatcherFilter(matchers...)` (set.go:803-814): no matcher
    /// includes everything.
    pub fn include_matcher(matchers: &[SetMatcher]) -> Filter {
        let mut iter = matchers.iter();
        let Some(first) = iter.next() else {
            return Filter::IncludeMatcher(SetMatcher::any());
        };
        Filter::IncludeMatcher(iter.fold(first.clone(), |acc, m| acc.merge(m)))
    }

    /// `Filter.Filter`: a filtered copy of the set.
    pub fn filter(&self, set: &Set) -> Set {
        match self {
            Filter::Exclude(exclude) => set.recursive_difference(exclude),
            Filter::IncludeMatcher(matcher) => set.filter_include_matches(matcher),
        }
    }
}

impl Comparison {
    /// `Comparison.FilterFields` (typed/compare.go:75-83).
    pub fn filter_fields(&self, filter: &Filter) -> Comparison {
        Comparison {
            removed: filter.filter(&self.removed),
            modified: filter.filter(&self.modified),
            added: filter.filter(&self.added),
        }
    }
}

impl Comparison {
    /// `Comparison.FilterFields` with an `ExcludeSetFilter`
    /// (`fieldpath/set.go` `excludeFilter`): drop everything under `exclude`.
    pub fn exclude(&self, exclude: &Set) -> Comparison {
        Comparison {
            removed: self.removed.recursive_difference(exclude),
            modified: self.modified.recursive_difference(exclude),
            added: self.added.recursive_difference(exclude),
        }
    }
}

impl Fields {
    /// What `typed.TypedValue.ToFieldSet` returns, which is what an applier
    /// owns (`Updater.Apply`, update.go:209-254): `set` less the nodes of the
    /// maps that are declared fields. `toFieldSetWalker.visitMapItems`
    /// (typed/tofieldset.go:137-153) inserts a child's own path only when the
    /// child is null or an empty map, or when its key is not a declared field
    /// of the parent (a map element); a declared granular map (`labels`,
    /// `data`) is not itself a member, only its keys are.
    pub fn to_field_set(&self) -> Set {
        self.set.difference(&self.interior)
    }

    /// `ToFieldSet` of a whole object. `null`s are absent (a typed Go object
    /// has no such value).
    pub fn of(obj: &Value) -> Fields {
        let mut fields = Fields::default();
        if let Some(map) = obj.as_object() {
            let mut path = Vec::new();
            for (k, v) in map {
                fields.field(&mut path, k, v);
            }
        }
        fields
    }

    /// `ToFieldSet` of a whole object, driven by the schema `ty` of its kind
    /// (`typed.TypedValue.ToFieldSet` over `typeconverter.ObjectToTyped`).
    pub fn of_typed(obj: &Value, ty: &Type) -> Fields {
        let mut fields = Fields::default();
        if let Some(map) = obj.as_object() {
            let mut path = Vec::new();
            fields.struct_children(&mut path, map, ty);
        }
        fields
    }

    /// The members of an object: each field with the type the schema gives it.
    fn struct_children(&mut self, path: &mut Vec<String>, map: &Map<String, Value>, ty: &Type) {
        for (k, child) in map {
            // `t.FindField(key)` (tofieldset.go:141-147): only a named field
            // of a struct is declared; an element of a map is not.
            let declared = matches!(ty, Type::Struct(s) if s.fields.contains_key(k));
            self.typed_field(path, k, child, ty.field(k), declared);
        }
    }

    /// One field: a typed walk where the schema has a type for it, the
    /// name-driven walk where it has none.
    ///
    /// `declared` is whether `name` is a declared field of its parent (a struct
    /// member) as opposed to an element of a map.
    fn typed_field(
        &mut self,
        path: &mut Vec<String>,
        name: &str,
        v: &Value,
        ty: Option<&Type>,
        declared: bool,
    ) {
        match ty {
            None | Some(Type::Legacy) => self.field(path, name, v),
            Some(t) => {
                if v.is_null() {
                    // `visitMapItems` (tofieldset.go:148-149): a null child is
                    // a member of the set. A declared field is never null here
                    // (pruning drops it), so only an undeclared one counts.
                    if !declared {
                        path.push(format!("f:{name}"));
                        self.set.insert(path);
                        self.leaves.insert(path.clone(), v.clone());
                        path.pop();
                    }
                    return;
                }
                path.push(format!("f:{name}"));
                self.typed(path, v, t, declared);
                path.pop();
            }
        }
    }

    /// `v`, at `path`, as a value of type `ty` (the `toFieldSetWalker`'s
    /// `doScalar` / `doList` / `doMap`, typed/toset.go).
    fn typed(&mut self, path: &mut Vec<String>, v: &Value, ty: &Type, declared: bool) {
        if v.is_null() {
            return;
        }
        match (ty, v) {
            (Type::Scalar(_) | Type::Legacy, _) => self.leaf(path, v),
            (_, Value::Object(m)) if m.is_empty() => self.leaf(path, v),
            (Type::Struct(s), Value::Object(m)) => {
                if s.atomic {
                    self.leaf(path, v);
                } else {
                    self.node(path, declared);
                    self.struct_children(path, m, ty);
                }
            }
            (Type::Map { elem, atomic }, Value::Object(m)) => {
                if *atomic {
                    self.leaf(path, v);
                } else {
                    self.set.insert(path);
                    if declared {
                        self.interior.insert(path);
                    }
                    for (k, child) in m {
                        self.typed_field(path, k, child, Some(elem), false);
                    }
                }
            }
            (Type::Deduced, Value::Object(m)) => {
                self.node(path, declared);
                self.struct_children(path, m, ty)
            }
            (Type::List { elem, kind }, Value::Array(items)) => match kind {
                // An empty list has no items to visit, so the list itself is
                // not a member (`doList` / `visitListItems`, tofieldset.go).
                ListKind::Map(keys) => {
                    let elements: Option<Vec<String>> = items
                        .iter()
                        .map(|item| typed_key_element(keys, item))
                        .collect();
                    match elements {
                        Some(elements) => {
                            self.node(path, declared);
                            let duplicates = self.mark_duplicates(path, &elements);
                            for (element, item) in elements.into_iter().zip(items) {
                                // `visitListItems` (tofieldset.go:111-119): every
                                // occurrence of a duplicated item is skipped.
                                if duplicates.has(std::slice::from_ref(&element)) {
                                    continue;
                                }
                                path.push(element);
                                // `doMap` of an `ElementRelationship: Atomic` item
                                // (typed/toset.go): the item is one leaf, no `.`
                                // marker and no children (`ownerReferences`).
                                let atomic_item = matches!(
                                    &**elem,
                                    Type::Struct(StructType { atomic: true, .. })
                                        | Type::Map { atomic: true, .. }
                                );
                                if atomic_item {
                                    self.leaf(path, item);
                                } else {
                                    self.set.insert(path);
                                    if let Some(m) = item.as_object() {
                                        self.struct_children(path, m, elem);
                                    }
                                }
                                path.pop();
                            }
                        }
                        None => self.leaf(path, v),
                    }
                }
                ListKind::Set if items.iter().all(|i| !i.is_object() && !i.is_array()) => {
                    self.node(path, declared);
                    let elements: Vec<String> = items.iter().map(set_element_key).collect();
                    let duplicates = self.mark_duplicates(path, &elements);
                    for (element, item) in elements.into_iter().zip(items) {
                        if duplicates.has(std::slice::from_ref(&element)) {
                            continue;
                        }
                        path.push(element);
                        self.leaf(path, item);
                        path.pop();
                    }
                }
                _ => self.leaf(path, v),
            },
            // A value that does not have the shape of its type is one leaf.
            _ => self.leaf(path, v),
        }
    }

    /// The first pass of `toFieldSetWalker.visitListItems`
    /// (typed/tofieldset.go:88-109): the path elements seen twice (by
    /// `PathElementSet.Has`, so equal numbers count) are each inserted once
    /// as a member of the list, and returned so the second pass skips every
    /// occurrence of them.
    fn mark_duplicates(&mut self, path: &mut Vec<String>, elements: &[String]) -> Set {
        let mut seen = Set::new();
        let mut duplicates = Set::new();
        for element in elements {
            let one = std::slice::from_ref(element);
            if seen.has(one) {
                if !duplicates.has(one) {
                    path.push(element.clone());
                    self.set.insert(path);
                    path.pop();
                    duplicates.insert(one);
                }
            } else {
                seen.insert(one);
            }
        }
        duplicates
    }

    /// The node of a non-leaf child. `visitMapItems` (tofieldset.go:150-152)
    /// inserts the child's own path when its key is not a declared field, so
    /// an element of a map or of an untyped (`Deduced`) object is a member
    /// (the `.` marker of its `fieldsV1`); a declared field's node is not.
    fn node(&mut self, path: &[String], declared: bool) {
        if declared {
            self.nodes.insert(path);
        } else {
            self.set.insert(path);
        }
    }

    fn leaf(&mut self, path: &[String], v: &Value) {
        self.set.insert(path);
        self.leaves.insert(path.to_vec(), v.clone());
    }

    fn field(&mut self, path: &mut Vec<String>, name: &str, v: &Value) {
        if v.is_null() {
            return;
        }
        path.push(format!("f:{name}"));
        match v {
            Value::Object(m) if m.is_empty() => self.leaf(path, v),
            Value::Object(_) if field_kind(name) == FieldKind::Atomic => self.leaf(path, v),
            Value::Object(m) => {
                if field_kind(name) == FieldKind::Map {
                    self.set.insert(path);
                    self.interior.insert(path);
                } else {
                    self.nodes.insert(path);
                }
                for (k, child) in m {
                    self.field(path, k, child);
                }
            }
            Value::Array(items) => self.list(path, field_kind(name), items, v),
            _ => self.leaf(path, v),
        }
        path.pop();
    }

    fn list(&mut self, path: &mut Vec<String>, kind: FieldKind, items: &[Value], whole: &Value) {
        match kind {
            FieldKind::KeyedList(keys) => {
                let elements: Option<Vec<String>> =
                    items.iter().map(|item| key_element(keys, item)).collect();
                match elements {
                    Some(elements) => {
                        self.nodes.insert(path);
                        for (element, item) in elements.into_iter().zip(items) {
                            path.push(element);
                            self.set.insert(path);
                            if let Some(m) = item.as_object() {
                                for (k, child) in m {
                                    self.field(path, k, child);
                                }
                            }
                            path.pop();
                        }
                    }
                    _ => self.leaf(path, whole),
                }
            }
            FieldKind::ScalarSet if items.iter().all(|i| !i.is_object() && !i.is_array()) => {
                self.nodes.insert(path);
                for item in items {
                    path.push(set_element_key(item));
                    self.leaf(path, item);
                    path.pop();
                }
            }
            _ => self.leaf(path, whole),
        }
    }

    /// `TypedValue.Compare`: `self` is the old object.
    /// The paths whose value is one field: scalars and atomic values.
    pub(crate) fn leaf_set(&self) -> Set {
        let mut set = Set::new();
        for path in self.leaves.keys() {
            set.insert(path);
        }
        set
    }

    pub fn compare(&self, new: &Fields) -> Comparison {
        let mut modified = Set::new();
        for (path, old_value) in &self.leaves {
            if let Some(new_value) = new.leaves.get(path) {
                if !values_equal(old_value, new_value) {
                    modified.insert(path);
                }
            }
        }
        let (old_all, new_all) = (self.set.union(&self.nodes), new.set.union(&new.nodes));
        Comparison {
            removed: old_all.difference(&new_all),
            added: new_all.difference(&old_all),
            modified,
        }
    }
}

/// `k:{"name":"x"}`: the item's key fields as a sorted JSON object, `None`
/// when the item lacks one (the list is then not associative).
pub fn key_element(keys: &[&str], item: &Value) -> Option<String> {
    key_value(keys, item).map(|v| key_text(&v))
}

/// The key fields of `item` as the identity of its `PathElement{Key}`
/// (`value.FieldList`, compared by `Equals` per field), in a sorted object.
pub fn key_value(keys: &[&str], item: &Value) -> Option<Value> {
    let obj = item.as_object()?;
    let mut sorted = Map::new();
    for key in keys {
        sorted.insert(
            key.to_string(),
            obj.get(*key).filter(|v| !v.is_null())?.clone(),
        );
    }
    Some(Value::Object(sorted))
}

/// `k:<json>` of a [`key_value`].
fn key_text(key: &Value) -> String {
    format!("k:{}", canonical(key))
}

/// `k:{...}` for an item of a `x-kubernetes-list-type: map` list: every key
/// field, from the item or else from the schema default, as a sorted JSON
/// object (`typed.listItemToPathElement`, typed/helpers.go). `None` when a key
/// has neither.
pub fn typed_key_element(keys: &[(String, Option<Value>)], item: &Value) -> Option<String> {
    typed_key_value(keys, item).map(|v| key_text(&v))
}

/// [`key_value`] with the schema defaults (`typed_key_element`).
pub fn typed_key_value(keys: &[(String, Option<Value>)], item: &Value) -> Option<Value> {
    let obj = item.as_object()?;
    let mut sorted = Map::new();
    for (key, default) in keys {
        let value = obj.get(key).filter(|v| !v.is_null()).or(default.as_ref())?;
        sorted.insert(key.clone(), value.clone());
    }
    Some(Value::Object(sorted))
}

/// A path of plain field names, as `fieldpath.MakePathOrDie`.
pub fn field_path(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| format!("f:{n}")).collect()
}

/// `value.Equals` (structured-merge-diff value/value.go:137-215): an int and a
/// float are equal when they are the same number (`1` and `1.0`).
pub fn values_equal(lhs: &Value, rhs: &Value) -> bool {
    match (lhs, rhs) {
        (Value::Number(l), Value::Number(r)) => {
            if l.is_f64() || r.is_f64() {
                l.as_f64() == r.as_f64()
            } else {
                l == r
            }
        }
        (Value::Array(l), Value::Array(r)) => {
            l.len() == r.len() && l.iter().zip(r).all(|(a, b)| values_equal(a, b))
        }
        (Value::Object(l), Value::Object(r)) => {
            l.len() == r.len()
                && l.iter()
                    .all(|(k, v)| r.get(k).is_some_and(|w| values_equal(v, w)))
        }
        _ => lhs == rhs,
    }
}

/// 2^53: every integer of a smaller magnitude is exact as a float64 and its
/// neighbours are not rounded onto it.
const EXACT_FLOAT_INT: f64 = 9_007_199_254_740_992.0;

/// The spelling of a path element's value in memory. `value.Equals` /
/// `value.Compare` (value/value.go:142-215, :272-) make an int and a float the
/// same number when the int, converted with `float64(i)`, equals the float,
/// and the JSON writer of `SerializePathElement` (fieldpath/serialize-pe.go
/// :165-170) prints an integral float64 as the integer. Up to 2^53 an int and
/// a float of the same value are therefore interchangeable and one spelling
/// (the integer) serves both; above it they are not (`9007199254740993` equals
/// the float `9007199254740992.0` but not the int `9007199254740992`), so there
/// an integral float keeps its float spelling and equality is decided by
/// [`element_equals`], never by the text.
pub fn canonical(v: &Value) -> Value {
    match v {
        Value::Number(n) if n.is_f64() => match n.as_f64() {
            Some(f) if f.is_finite() && f.fract() == 0.0 && f.abs() < EXACT_FLOAT_INT => {
                Value::Number(serde_json::Number::from(f as i64))
            }
            _ => v.clone(),
        },
        Value::Array(a) => Value::Array(a.iter().map(canonical).collect()),
        Value::Object(o) => {
            Value::Object(o.iter().map(|(k, v)| (k.clone(), canonical(v))).collect())
        }
        _ => v.clone(),
    }
}

/// A value as `DeserializePathElement` reads it: `readJSONIter` decodes every
/// JSON number to a float64 (fieldpath/serialize-pe.go:57-66), so an integer
/// above 2^53 is read back as the float it rounds to.
fn stored_value(v: &Value) -> Value {
    match v {
        Value::Number(n) if !n.is_f64() => match n.as_f64() {
            Some(f) if f.abs() >= EXACT_FLOAT_INT => serde_json::Number::from_f64(f)
                .map(Value::Number)
                .unwrap_or_else(|| v.clone()),
            _ => v.clone(),
        },
        Value::Array(a) => Value::Array(a.iter().map(stored_value).collect()),
        Value::Object(o) => Value::Object(
            o.iter()
                .map(|(k, v)| (k.clone(), stored_value(v)))
                .collect(),
        ),
        _ => canonical(v),
    }
}

/// The wire spelling of a `v:` / `k:` element: an integral float is written
/// as the integer, as Go's JSON writer does.
pub fn wire_element(element: &str) -> String {
    for prefix in ["v:", "k:"] {
        if let Some(rest) = element.strip_prefix(prefix) {
            return match serde_json::from_str::<Value>(rest) {
                Ok(v) => format!("{prefix}{}", wire_value(&v)),
                Err(_) => element.to_string(),
            };
        }
    }
    element.to_string()
}

fn wire_value(v: &Value) -> Value {
    match v {
        Value::Number(n) if n.is_f64() => match n.as_f64() {
            Some(f) if f.is_finite() && f.fract() == 0.0 && f.abs() < 9.0e18 => {
                Value::Number(serde_json::Number::from(f as i64))
            }
            _ => v.clone(),
        },
        Value::Array(a) => Value::Array(a.iter().map(wire_value).collect()),
        Value::Object(o) => {
            Value::Object(o.iter().map(|(k, v)| (k.clone(), wire_value(v))).collect())
        }
        _ => v.clone(),
    }
}

/// `PathElement{Value}` of a set item (`setItemToPathElement`,
/// typed/helpers.go:235-253), as `v:<json>`.
pub fn set_element_key(item: &Value) -> String {
    format!("v:{}", canonical(item))
}

/// A `v:` or `k:` path element read from a `managedFields` entry
/// (`DeserializePathElement`).
fn stored_element(element: &str) -> String {
    for prefix in ["v:", "k:"] {
        if let Some(rest) = element.strip_prefix(prefix) {
            return match serde_json::from_str::<Value>(rest) {
                Ok(v) => format!("{prefix}{}", stored_value(&v)),
                Err(_) => element.to_string(),
            };
        }
    }
    element.to_string()
}

/// Whether the text of an element can hold a number whose equality the text
/// does not decide: a run of 16 or more digits or an exponent (above 2^53 the
/// int/float equality of `value.Equals` is not the equality of the spellings).
fn needs_scan(element: &str) -> bool {
    if !(element.starts_with("v:") || element.starts_with("k:")) {
        return false;
    }
    let bytes = element.as_bytes();
    let mut run = 0;
    for (i, b) in bytes.iter().enumerate() {
        if b.is_ascii_digit() {
            run += 1;
            if run >= 16 {
                return true;
            }
        } else {
            run = 0;
            // A float with an exponent (`1e16`).
            if (*b == b'e' || *b == b'E')
                && i > 0
                && bytes[i - 1].is_ascii_digit()
                && bytes
                    .get(i + 1)
                    .is_some_and(|n| n.is_ascii_digit() || *n == b'+' || *n == b'-')
            {
                return true;
            }
        }
    }
    false
}

/// `PathElement.Equals` of two `v:` / `k:` elements (fieldpath/element.go
/// :133-155): their values by `value.Equals`.
pub fn element_equals(a: &str, b: &str) -> bool {
    if !(needs_scan(a) || needs_scan(b)) || a.get(..2) != b.get(..2) {
        return false;
    }
    match (
        serde_json::from_str::<Value>(&a[2..]),
        serde_json::from_str::<Value>(&b[2..]),
    ) {
        (Ok(x), Ok(y)) => values_equal(&x, &y),
        _ => false,
    }
}

/// A `PathElement` as far as ordering goes (fieldpath/element.go:30-60).
#[derive(Debug, Clone)]
enum Pe {
    Field(String),
    Key(Vec<(String, Value)>),
    Val(Value),
    Index(i64),
}

fn parse_pe(element: &str) -> Pe {
    if let Some(rest) = element.strip_prefix("k:") {
        if let Ok(Value::Object(o)) = serde_json::from_str::<Value>(rest) {
            let mut fields: Vec<(String, Value)> = o.into_iter().collect();
            fields.sort_by(|a, b| a.0.cmp(&b.0));
            return Pe::Key(fields);
        }
    } else if let Some(rest) = element.strip_prefix("v:") {
        if let Ok(v) = serde_json::from_str::<Value>(rest) {
            return Pe::Val(v);
        }
    } else if let Some(rest) = element.strip_prefix("i:") {
        if let Ok(i) = rest.parse::<i64>() {
            return Pe::Index(i);
        }
    }
    Pe::Field(element.to_string())
}

fn pe_rank(p: &Pe) -> u8 {
    match p {
        Pe::Field(_) => 0,
        Pe::Key(_) => 1,
        Pe::Val(_) => 2,
        Pe::Index(_) => 3,
    }
}

/// `PathElement.Compare` (fieldpath/element.go:93-131): field names, then
/// keys, then values, then indexes.
fn pe_cmp(a: &Pe, b: &Pe) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (Pe::Field(x), Pe::Field(y)) => x.cmp(y),
        (Pe::Key(x), Pe::Key(y)) => field_list_cmp(x, y),
        (Pe::Val(x), Pe::Val(y)) => value_cmp(x, y),
        (Pe::Index(x), Pe::Index(y)) => x.cmp(y),
        _ => pe_rank(a).cmp(&pe_rank(b)).then(Ordering::Equal),
    }
}

/// `PathElement.Equals` (fieldpath/element.go:133-185).
fn pe_eq(a: &Pe, b: &Pe) -> bool {
    match (a, b) {
        (Pe::Field(x), Pe::Field(y)) => x == y,
        (Pe::Key(x), Pe::Key(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y)
                    .all(|(p, q)| p.0 == q.0 && values_equal(&p.1, &q.1))
        }
        (Pe::Val(x), Pe::Val(y)) => values_equal(x, y),
        (Pe::Index(x), Pe::Index(y)) => x == y,
        _ => false,
    }
}

/// `FieldList.Compare` (value/fields.go:65-89): name, then value, field by
/// field.
fn field_list_cmp(a: &[(String, Value)], b: &[(String, Value)]) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let mut i = 0;
    loop {
        match (a.get(i), b.get(i)) {
            (None, None) => return Ordering::Equal,
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
            (Some(x), Some(y)) => {
                let c = x.0.cmp(&y.0).then_with(|| value_cmp(&x.1, &y.1));
                if c != Ordering::Equal {
                    return c;
                }
            }
        }
        i += 1;
    }
}

/// `value.Compare` (value/value.go:272-379): a total order over values of
/// every type. An int and a float compare as numbers (the int converted with
/// `float64(i)`), two ints compare exactly. Numbers sort before strings,
/// booleans, lists, maps and null.
pub fn value_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    fn rank(v: &Value) -> u8 {
        match v {
            Value::Number(_) => 0,
            Value::String(_) => 1,
            Value::Bool(_) => 2,
            Value::Array(_) => 3,
            Value::Object(_) => 4,
            Value::Null => 5,
        }
    }
    match (a, b) {
        (Value::Number(l), Value::Number(r)) => {
            if l.is_f64() || r.is_f64() {
                let (x, y) = (l.as_f64().unwrap_or(0.0), r.as_f64().unwrap_or(0.0));
                x.partial_cmp(&y).unwrap_or(Ordering::Equal)
            } else {
                let wide = |n: &serde_json::Number| {
                    n.as_i64()
                        .map(i128::from)
                        .or_else(|| n.as_u64().map(i128::from))
                        .unwrap_or(0)
                };
                wide(l).cmp(&wide(r))
            }
        }
        (Value::String(l), Value::String(r)) => l.cmp(r),
        (Value::Bool(l), Value::Bool(r)) => l.cmp(r),
        (Value::Array(l), Value::Array(r)) => {
            for (x, y) in l.iter().zip(r) {
                let c = value_cmp(x, y);
                if c != Ordering::Equal {
                    return c;
                }
            }
            l.len().cmp(&r.len())
        }
        (Value::Object(l), Value::Object(r)) => {
            // `MapCompareUsing` (value/map.go:210-240): a zip over the union of
            // the keys in lexical order, stopping at the first difference.
            if l.is_empty() && r.is_empty() {
                return Ordering::Equal;
            }
            let mut keys: Vec<&String> = l.keys().chain(r.keys()).collect();
            keys.sort();
            keys.dedup();
            for (i, k) in keys.into_iter().enumerate() {
                let c = if i == l.len() {
                    Ordering::Less
                } else if i == r.len() {
                    Ordering::Greater
                } else {
                    match (l.get(k), r.get(k)) {
                        (None, _) => Ordering::Greater,
                        (_, None) => Ordering::Less,
                        (Some(x), Some(y)) => value_cmp(x, y),
                    }
                };
                if c != Ordering::Equal {
                    return c;
                }
            }
            Ordering::Equal
        }
        (Value::Null, Value::Null) => Ordering::Equal,
        _ => rank(a).cmp(&rank(b)),
    }
}

/// The comparison of two identities in a [`IdentityMap`]: a map of key fields
/// is a `Key` element (`FieldList.Compare`), anything else a `Value` element.
fn identity_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Object(l), Value::Object(r)) => {
            let sorted = |o: &Map<String, Value>| {
                let mut v: Vec<(String, Value)> =
                    o.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                v.sort_by(|x, y| x.0.cmp(&y.0));
                v
            };
            field_list_cmp(&sorted(l), &sorted(r))
        }
        _ => value_cmp(a, b),
    }
}

/// Go's `sort.Search`: the smallest index in `0..n` for which `pred` holds
/// (`n` when none does), by the same binary search.
fn go_search(n: usize, pred: impl Fn(usize) -> bool) -> usize {
    let (mut i, mut j) = (0, n);
    while i < j {
        let h = i + (j - i) / 2;
        if !pred(h) {
            i = h + 1;
        } else {
            j = h;
        }
    }
    i
}

/// A map keyed by identity (`PathElementMap`, fieldpath/map.go): a sorted
/// slice searched as `PathElementSet.Has` / `Insert` search theirs
/// (fieldpath/element.go:257-271, :346-357), so with keys whose equality is
/// not transitive (the int `9007199254740993` equals the float
/// `9007199254740992.0`, which equals the int `9007199254740992`, which
/// differs from the first) the entry found is the one `Compare` order puts
/// first, as upstream finds it.
pub struct IdentityMap<T> {
    entries: Vec<(Value, T)>,
}

impl<T> Default for IdentityMap<T> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
}

impl<T> IdentityMap<T> {
    pub fn new() -> Self {
        Self::default()
    }

    fn search(&self, key: &Value) -> usize {
        go_search(self.entries.len(), |i| {
            identity_cmp(&self.entries[i].0, key) != std::cmp::Ordering::Less
        })
    }

    pub fn get(&self, key: &Value) -> Option<&T> {
        let loc = self.search(key);
        self.entries
            .get(loc)
            .filter(|(k, _)| values_equal(k, key))
            .map(|(_, v)| v)
    }

    pub fn contains(&self, key: &Value) -> bool {
        self.get(key).is_some()
    }

    /// Insert; an equal key keeps its place and takes the new value
    /// (`PathElementMap.Insert`).
    pub fn insert(&mut self, key: Value, value: T) {
        let loc = self.search(&key);
        match self.entries.get_mut(loc) {
            Some(slot) if values_equal(&slot.0, &key) => slot.1 = value,
            _ => self.entries.insert(loc, (key, value)),
        }
    }
}
