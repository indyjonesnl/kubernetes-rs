//! `(?i)` with Go's case folding. Go's `unicode.SimpleFold` tables are
//! Unicode 15.0.0 and the `regex` crate's are 16, which adds the pairs below.
//! In Go each of these code points folds only to itself, so a case-insensitive
//! literal or class contains one of them exactly when the same node without
//! `i` does. Nodes where the crate disagrees are replaced by the corrected,
//! case-sensitive class.

use std::fmt::Write;

use regex_syntax::ast::{self, Ast};
use regex_syntax::hir::translate::TranslatorBuilder;
use regex_syntax::hir::{Class, ClassUnicode, ClassUnicodeRange, HirKind};

/// The code points that fold in Unicode 16 and not in 15.
fn newly_folding() -> ClassUnicode {
    let ranges = [
        ('\u{019B}', '\u{019B}'),
        ('\u{A7DC}', '\u{A7DC}'),
        ('\u{1C89}', '\u{1C8A}'),
        ('\u{A7CC}', '\u{A7CD}'),
        ('\u{A7DA}', '\u{A7DB}'),
        ('\u{10D50}', '\u{10D65}'),
        ('\u{10D70}', '\u{10D85}'),
    ];
    ClassUnicode::new(ranges.map(|(a, b)| ClassUnicodeRange::new(a, b)))
}

/// The set of code points `node` matches, if it matches exactly one.
fn class_of(pattern: &str, node: &Ast, case_insensitive: bool) -> Option<ClassUnicode> {
    let hir = TranslatorBuilder::new()
        .case_insensitive(case_insensitive)
        .build()
        .translate(pattern, node)
        .ok()?;
    match hir.into_kind() {
        HirKind::Class(Class::Unicode(class)) => Some(class),
        HirKind::Class(Class::Bytes(class)) => class.to_unicode_class(),
        HirKind::Literal(literal) => {
            let mut chars = std::str::from_utf8(&literal.0).ok()?.chars();
            let c = chars.next()?;
            chars
                .next()
                .is_none()
                .then(|| ClassUnicode::new([ClassUnicodeRange::new(c, c)]))
        }
        _ => None,
    }
}

/// The replacement for a case-insensitive `node`, when Go matches another set.
fn go_class(pattern: &str, node: &Ast) -> Option<String> {
    let mut folded = class_of(pattern, node, true)?;
    let mut exact = class_of(pattern, node, false)?;
    let new = newly_folding();
    exact.intersect(&new);
    let mut go = folded.clone();
    go.difference(&new);
    go.union(&exact);
    folded.symmetric_difference(&go);
    if folded.ranges().is_empty() {
        return None;
    }
    if go.ranges().is_empty() {
        return Some(r"[^\x00-\x{10FFFF}]".to_string());
    }
    let mut out = String::from("(?-i:[");
    for r in go.ranges() {
        let (a, b) = (u32::from(r.start()), u32::from(r.end()));
        // Writing to a String cannot fail.
        let _ = write!(out, "\\x{{{a:X}}}-\\x{{{b:X}}}");
    }
    out.push_str("])");
    Some(out)
}

fn set_flags(flags: &ast::Flags, case_insensitive: &mut bool) {
    if let Some(state) = flags.flag_state(ast::Flag::CaseInsensitive) {
        *case_insensitive = state;
    }
}

/// Collect `(start, end, replacement)` in pattern order. A `(?i)` item applies
/// to the rest of its group.
fn walk(pattern: &str, node: &Ast, i: &mut bool, out: &mut Vec<(usize, usize, String)>) {
    match node {
        Ast::Flags(set) => set_flags(&set.flags, i),
        Ast::Group(group) => {
            let mut inner = *i;
            if let ast::GroupKind::NonCapturing(flags) = &group.kind {
                set_flags(flags, &mut inner);
            }
            walk(pattern, &group.ast, &mut inner, out);
        }
        Ast::Repetition(repetition) => walk(pattern, &repetition.ast, i, out),
        Ast::Concat(concat) => concat.asts.iter().for_each(|a| walk(pattern, a, i, out)),
        Ast::Alternation(alt) => alt.asts.iter().for_each(|a| walk(pattern, a, i, out)),
        Ast::Literal(_) | Ast::ClassBracketed(_) | Ast::ClassUnicode(_) if *i => {
            if let Some(class) = go_class(pattern, node) {
                let span = node.span();
                out.push((span.start.offset, span.end.offset, class));
            }
        }
        _ => {}
    }
}

/// Give a translated pattern Go's case folding.
pub(crate) fn go_case_folding(pattern: String) -> String {
    // Without a flag group nothing is case-insensitive.
    if !pattern.contains("(?") {
        return pattern;
    }
    let Ok(parsed) = ast::parse::Parser::new().parse(&pattern) else {
        // `Regex::new` reports it.
        return pattern;
    };
    let mut replacements = Vec::new();
    walk(&pattern, &parsed, &mut false, &mut replacements);
    let mut out = pattern;
    for (start, end, class) in replacements.into_iter().rev() {
        out.replace_range(start..end, &class);
    }
    out
}
