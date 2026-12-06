//! Module and layer rules of the clean architecture ("who sees whom", backlog 05, design 01), checked on the source
//! text.
//!
//! The crate is a set of modules, each a directory with its layers inside and its root file next to it: `concert` and
//! `fan` (an aggregate each: `domain`, `application`, `presentation`), `operations` (no aggregate: `application`,
//! `presentation`) and `shared`, the kernel several modules need (`domain`, `application`, `presentation`,
//! `infrastructure`). Inside a module a file or directory is named by its role, never by a name the path already says:
//! an aggregate's state is `concert/domain/aggregate.rs`, not `concert/domain/concert.rs`. Every `use` tree is
//! expanded to full paths and every other qualified path is collected, with comments and string literals removed
//! first (docs link across modules). Inside a module a layer sees the layers
//! below it and the same layers of `shared`; across modules only the box office's application names the contracts of
//! the ledger's tasks. Of the library (the crates `cqrsx_core` and `cqrsx_framework`, see
//! `LIBRARY`; `cqrsx_core::testing` and `cqrsx_core::memory` are test code only) a domain sees the contracts of the core and their macros, a presentation the framework
//! (`cqrsx_framework::Cqrsx`: its commands, its views, the dependencies of the modules), the outcomes of a command, the
//! rejection trait, the documents of the read models and the wrong documents of a verification. `main.rs` and `lib.rs` compose the modules, `testing.rs` and `composition.rs` with
//! their directories test them as composed: they are exempt. A few rules apply to production code only: test code may use test
//! tooling. Relative paths (`super::`) are not resolved: one module reaches another only through `crate::`.
//!
//! The layout of a presentation is rule 10 of `.claude/rules/cqrsx-application.md` (transport, kind of framework entry,
//! action), and the names of its input and answer rule 11. What the checks look at: a file in a kind directory names
//! only the framework entry of its kind, a file outside the kind directories (the URL table `http.rs`, the shared helpers,
//! the `operations` endpoints of the process, the settings and the activity feed) names none of the four. The entries are
//! method calls, found textually in the code without comments, string literals and test modules (see `framework_entries` for
//! what that cannot see). An endpoint that reaches an entry through an application function counts as naming it:
//! `ENTRY_VIA_APPLICATION` lists those items, and a test keeps the list equal to the application files that name an
//! entry. Naming: a public type of a presentation that derives `Deserialize` ends in `Request`, one that derives
//! `Serialize` in `Response` (`NOT_ENDPOINT_TYPES` names the exceptions), and no presentation holds a `json!` but the
//! error shape (`JSON_BUILDERS`).
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Layer {
    Domain,
    Application,
    Presentation,
    Infrastructure,
}

impl Layer {
    const ALL: [Layer; 4] = [Layer::Domain, Layer::Application, Layer::Presentation, Layer::Infrastructure];

    fn name(self) -> &'static str {
        match self {
            Layer::Domain => "domain",
            Layer::Application => "application",
            Layer::Presentation => "presentation",
            Layer::Infrastructure => "infrastructure",
        }
    }
}

/// The modules of the crate and their layers.
const MODULES: &[(&str, &[Layer])] = &[
    ("concert", &[Layer::Domain, Layer::Application, Layer::Presentation]),
    ("fan", &[Layer::Domain, Layer::Application, Layer::Presentation]),
    ("operations", &[Layer::Application, Layer::Presentation]),
    (
        "shared",
        &[Layer::Domain, Layer::Application, Layer::Presentation, Layer::Infrastructure],
    ),
];

/// The composition (`main.rs` lists the modules for the framework, `lib.rs` its defaults) and the tests of the modules as
/// composed: they see everything and are not checked.
const EXEMPT: &[&str] = &["main", "lib", "testing", "composition"];

/// What one module may name of another: the producer of a fact builds the consumer's task, so the box office's
/// application names the contracts of the ledger's tasks and nothing else of the ledger. The ledger never names the
/// box office: its contracts are built from `shared` types only.
const ACROSS: &[(&str, Layer, &[&str])] = &[(
    "concert",
    Layer::Application,
    &[
        "crate::fan::application::record_ticket",
        "crate::fan::application::record_cancellation",
    ],
)];

/// Test tooling of the crate: test code of every layer may use it.
const CRATE_TEST_TOOLS: &str = "crate::testing";

/// Paths a place may name although its rules do not allow them, each with its reason and the task that removes it.
/// An exception nobody needs any more fails the check: the task that removes the reason removes the line.
struct Exception {
    id: &'static str,
    /// A file (`….rs`) or a directory prefix; `*` matches any one module (`*/presentation`).
    place: &'static str,
    paths: &'static [&'static str],
    /// The paths are allowed in test code only.
    tests_only: bool,
    why: &'static str,
}

/// The framework serves the modules (backlog 05/12): I-1 (`AppState` in the presentation), I-2 (`Config` in `/api/config`)
/// and I-3 (the rebuild of one hall by the operations' service) are gone with the composition root.
const EXCEPTIONS: &[Exception] = &[];

/// Where a file lives: a layer of a module, a module's root file (`layer: None`), the exempt composition, or nowhere.
#[derive(Debug, PartialEq, Eq)]
enum Located {
    Exempt,
    Module { module: &'static str, layer: Option<Layer> },
    Nowhere(String),
}

fn locate(relative: &Path) -> Located {
    let parts: Vec<String> = relative
        .iter()
        .map(|part| part.to_string_lossy().trim_end_matches(".rs").to_owned())
        .collect();
    let Some(first) = parts.first() else {
        return Located::Nowhere("an empty path".to_owned());
    };
    if EXEMPT.contains(&first.as_str()) {
        return Located::Exempt;
    }
    let Some((module, layers)) = MODULES.iter().find(|(module, _)| module == first) else {
        return Located::Nowhere("is in no module".to_owned());
    };
    let Some(second) = parts.get(1) else {
        return Located::Module { module, layer: None };
    };
    let Some(layer) = layers.iter().find(|layer| layer.name() == second) else {
        return Located::Nowhere(format!("is in no layer of `{module}`"));
    };
    if let Some(inner) = parts[2..]
        .iter()
        .find(|part| Layer::ALL.iter().any(|layer| layer.name() == *part))
    {
        return Located::Nowhere(format!("puts the layer `{inner}` inside the layer `{}`", layer.name()));
    }
    if let Some(repeated) = parts
        .iter()
        .enumerate()
        .skip(2)
        .find_map(|(at, part)| parts[..at].contains(part).then_some(part))
    {
        return Located::Nowhere(format!(
            "repeats `{repeated}`, a name the path already says: name it by its role (an aggregate's state is \
             `domain/aggregate.rs`)"
        ));
    }
    Located::Module {
        module,
        layer: Some(*layer),
    }
}

/// The prefixes of the crate a place may name: its own module's layers up to its own and the same layers of `shared`;
/// a module's root file sees its module and `shared`.
fn crate_allowed(module: &str, layer: Option<Layer>) -> Vec<String> {
    let Some(layer) = layer else {
        return vec![format!("crate::{module}"), "crate::shared".to_owned()];
    };
    let below: &[Layer] = match layer {
        Layer::Domain => &[Layer::Domain],
        Layer::Application => &[Layer::Domain, Layer::Application],
        Layer::Presentation => &[Layer::Domain, Layer::Application, Layer::Presentation],
        Layer::Infrastructure => &[Layer::Domain, Layer::Application, Layer::Infrastructure],
    };
    let mut allowed: Vec<String> = [module, "shared"]
        .iter()
        .flat_map(|owner| below.iter().map(move |layer| format!("crate::{owner}::{}", layer.name())))
        .collect();
    allowed.extend(
        ACROSS
            .iter()
            .filter(|(from, from_layer, _)| *from == module && *from_layer == layer)
            .flat_map(|(_, _, paths)| paths.iter().map(|path| (*path).to_owned())),
    );
    allowed
}

/// What a layer may use outside the crate.
struct Externals {
    /// Path prefixes the layer must not use anywhere, tests included.
    forbidden: &'static [&'static str],
    /// Path prefixes only test code of the layer may use.
    test_only: &'static [&'static str],
    /// When set, every path of a crate of the library ([`LIBRARY`]) must start with one of these prefixes.
    cqrsx_allowed: Option<&'static [&'static str]>,
}

fn externals(layer: Option<Layer>) -> Externals {
    match layer {
        Some(Layer::Domain) => Externals {
            forbidden: &["sqlx", "mongodb", "axum", "tokio"],
            test_only: &["serde_json", "cqrsx_core::testing"],
            // The contracts of the domain, each with its macro under the same path (backlog 07/05): what is
            // an observer names a command by (`Command`), the decision of a command (`Decide`), an event's name and version and
            // the enum of events (`domain::event`), the code and params of a rejection (`domain::rejection`).
            cqrsx_allowed: Some(&[
                "cqrsx_core::domain::aggregate",
                "cqrsx_core::domain::command::Command",
                "cqrsx_core::domain::command::Decide",
                "cqrsx_core::domain::event",
                "cqrsx_core::domain::rejection",
                "cqrsx_core::testing",
            ]),
        },
        Some(Layer::Application) => Externals {
            forbidden: &[
                "cqrsx_core::worker::adapter",
                "cqrsx_core::worker::dispatcher",
                "cqrsx_core::worker::runtime",
                "cqrsx_framework::postgres",
                "cqrsx_framework::mongodb",
                "cqrsx_framework::process",
                "cqrsx_framework::axum",
                "sqlx",
                "mongodb",
                "axum",
            ],
            test_only: &["cqrsx_core::testing", "cqrsx_core::memory"],
            cqrsx_allowed: None,
        },
        Some(Layer::Presentation) => Externals {
            forbidden: &["sqlx", "mongodb"],
            test_only: &[
                "cqrsx_core::command::CommitReport",
                "cqrsx_core::domain::event::EventEnvelope",
            ],
            // The handler takes the framework as its state and hands it a command with an id of its own (`CommandId`, backlog
            // 05/12, design 04 and 07); the time machine answers the ids of the events. It answers the outcome (the error of a
            // command) and, for a refused one, its code and params (05/04): the rejection trait. A handler hands the answer of
            // the command to its response whole (`CommandResult`), and the response names the committed event by its type
            // (`Events`); only a test of the layer builds a report (`CommitReport`, `EventEnvelope`). A read model is read
            // through the framework's view, a stored document is what it answers (05/10, design 06); a wrong document of a
            // verification is answered as the framework reports it (10/05). Nothing else. The path `domain::rejection::Rejection`
            // names the trait and its derive alike (backlog 07/05, decision 2), so a presentation may name both.
            cqrsx_allowed: Some(&[
                "cqrsx_framework::Cqrsx",
                "cqrsx_framework::command::CommandResult",
                "cqrsx_core::command::CommandError",
                "cqrsx_core::command::CommitReport",
                "cqrsx_core::domain::command::CommandId",
                "cqrsx_core::domain::event::Events",
                "cqrsx_core::domain::event::EventEnvelope",
                "cqrsx_core::domain::rejection",
                "cqrsx_core::view::repository::StoredView",
                "cqrsx_core::view::verify::Difference",
                "cqrsx_core::view::verify::DifferenceKind",
            ]),
        },
        Some(Layer::Infrastructure) | None => Externals {
            forbidden: &[],
            test_only: &[],
            cqrsx_allowed: None,
        },
    }
}

/// Whether an exception's place covers a file: `*` matches any one path component, a place without `.rs` is a
/// directory and covers the layer's root file next to it too (`concert/presentation` covers `concert/presentation.rs`).
fn covers(place: &str, relative: &Path) -> bool {
    let file: Vec<String> = relative
        .iter()
        .map(|part| part.to_string_lossy().trim_end_matches(".rs").to_owned())
        .collect();
    let pattern: Vec<&str> = place.trim_end_matches(".rs").split('/').collect();
    let matches = |count: usize| {
        pattern
            .iter()
            .zip(&file)
            .take(count)
            .all(|(want, got)| *want == "*" || want == got)
    };
    if place.ends_with(".rs") {
        file.len() == pattern.len() && matches(pattern.len())
    } else {
        file.len() >= pattern.len() && matches(pattern.len())
    }
}

/// The rules broken by one file. `code` is stripped; `whole_file_is_test` marks a file declared `#[cfg(test)] mod …;`.
/// Every exception that allowed a path is recorded in `used` as (exception, path) indices.
fn violations(
    relative: &Path,
    code: &str,
    whole_file_is_test: bool,
    exceptions: &[Exception],
    used: &mut BTreeSet<(usize, usize)>,
) -> Vec<String> {
    let (module, layer) = match locate(relative) {
        Located::Exempt => return Vec::new(),
        Located::Nowhere(why) => return vec![format!("{}: {why}", relative.display())],
        Located::Module { module, layer } => (module, layer),
    };
    let place = match layer {
        Some(layer) => format!("{module}/{}", layer.name()),
        None => format!("{module}.rs"),
    };
    let allowed = crate_allowed(module, layer);
    let outside = externals(layer);
    let production: BTreeSet<(usize, String)> = if whole_file_is_test {
        BTreeSet::new()
    } else {
        paths(&without_test_modules(code)).into_iter().collect()
    };
    let mut broken = Vec::new();
    // A plain `use a::b;` is found both as a `use` tree and as an inline path: one report each.
    for (line, path) in paths(code).into_iter().collect::<BTreeSet<_>>() {
        let in_production = production.contains(&(line, path.clone()));
        let mut why: Vec<String> = Vec::new();
        if starts_with(&path, "crate") && path != "crate" {
            let visible = allowed.iter().any(|prefix| starts_with(&path, prefix))
                || (!in_production && starts_with(&path, CRATE_TEST_TOOLS));
            let excepted = || {
                exceptions.iter().enumerate().find_map(|(index, exception)| {
                    let covered = covers(exception.place, relative) && (!exception.tests_only || !in_production);
                    let at = exception.paths.iter().position(|prefix| starts_with(&path, prefix))?;
                    covered.then_some((index, at))
                })
            };
            if !visible {
                match excepted() {
                    Some(exception) => {
                        used.insert(exception);
                    }
                    None => why.push(format!("is not visible from `{place}`")),
                }
            }
        }
        why.extend(
            outside
                .forbidden
                .iter()
                .filter(|prefix| starts_with(&path, prefix))
                .map(|prefix| format!("uses `{prefix}`")),
        );
        if in_production {
            why.extend(
                outside
                    .test_only
                    .iter()
                    .filter(|prefix| starts_with(&path, prefix))
                    .map(|prefix| format!("uses `{prefix}` outside tests")),
            );
        }
        if let Some(allowed) = outside.cqrsx_allowed
            && is_library_path(&path)
            && !allowed.iter().any(|prefix| starts_with(&path, prefix))
        {
            why.push("uses a cqrsx module outside its allowlist".to_owned());
        }
        broken.extend(
            why.into_iter()
                .map(|why| format!("{}:{line}: `{path}` {why}", relative.display())),
        );
    }
    broken
}

/// Blanks comments and string/char literals, keeping line breaks so line numbers stay valid.
fn strip(source: &str) -> String {
    let chars: Vec<char> = source.chars().collect();
    let mut out = String::with_capacity(source.len());
    let blank = |c: char| if c == '\n' { '\n' } else { ' ' };
    let mut i = 0;
    while i < chars.len() {
        let rest = &chars[i..];
        if rest.starts_with(&['/', '/']) {
            while i < chars.len() && chars[i] != '\n' {
                out.push(' ');
                i += 1;
            }
        } else if rest.starts_with(&['/', '*']) {
            let mut depth = 0;
            while i < chars.len() {
                if chars[i..].starts_with(&['/', '*']) {
                    depth += 1;
                    out.push_str("  ");
                    i += 2;
                } else if chars[i..].starts_with(&['*', '/']) {
                    depth -= 1;
                    out.push_str("  ");
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    out.push(blank(chars[i]));
                    i += 1;
                }
            }
        } else if chars[i] == 'r'
            && (rest.starts_with(&['r', '"']) || rest.starts_with(&['r', '#']))
            && !is_ident(chars.get(i.wrapping_sub(1)))
        {
            let hashes = rest[1..].iter().take_while(|c| **c == '#').count();
            if rest.get(1 + hashes) != Some(&'"') {
                out.push(chars[i]);
                i += 1;
                continue;
            }
            let close: Vec<char> = std::iter::once('"').chain(std::iter::repeat_n('#', hashes)).collect();
            i += 2 + hashes;
            out.push_str(&" ".repeat(2 + hashes));
            while i < chars.len() && !chars[i..].starts_with(&close) {
                out.push(blank(chars[i]));
                i += 1;
            }
            out.push_str(&" ".repeat(close.len()));
            i += close.len();
        } else if chars[i] == '"' {
            out.push(' ');
            i += 1;
            while i < chars.len() && chars[i] != '"' {
                if chars[i] == '\\' {
                    out.push(' ');
                    i += 1;
                }
                if i < chars.len() {
                    out.push(blank(chars[i]));
                    i += 1;
                }
            }
            out.push(' ');
            i += 1;
        } else if chars[i] == '\'' && char_literal_len(rest).is_some() {
            let len = char_literal_len(rest).unwrap_or(1);
            out.push_str(&" ".repeat(len));
            i += len;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

fn is_ident(c: Option<&char>) -> bool {
    c.is_some_and(|c| c.is_alphanumeric() || *c == '_')
}

/// `'x'`, `'\n'`, `'\u{1F600}'`; a lifetime (`'a`) is not a literal.
fn char_literal_len(rest: &[char]) -> Option<usize> {
    match rest {
        ['\'', '\\', ..] => rest.iter().skip(2).position(|c| *c == '\'').map(|p| p + 3),
        ['\'', _, '\'', ..] => Some(3),
        _ => None,
    }
}

/// Removes `#[cfg(test)] mod name { … }` blocks from stripped code.
fn without_test_modules(code: &str) -> String {
    let mut code = code.to_owned();
    while let Some(start) = code.find("#[cfg(test)]") {
        let after = &code[start + "#[cfg(test)]".len()..];
        let trimmed = after.trim_start();
        let is_inline_mod =
            (trimmed.starts_with("mod ") || trimmed.starts_with("pub mod ") || trimmed.starts_with("pub(crate) mod "))
                && trimmed
                    .find('{')
                    .is_some_and(|brace| trimmed.find(';').is_none_or(|semi| brace < semi));
        if !is_inline_mod {
            code.replace_range(start..start + "#[cfg(test)]".len(), &" ".repeat("#[cfg(test)]".len()));
            continue;
        }
        let open = start + "#[cfg(test)]".len() + (after.len() - trimmed.len()) + trimmed.find('{').unwrap_or(0);
        let mut depth = 0;
        let mut end = code.len();
        for (offset, c) in code[open..].char_indices() {
            match c {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = open + offset + 1;
                        break;
                    }
                }
                _ => {}
            }
        }
        let blanked: String = code[start..end].chars().map(|c| if c == '\n' { '\n' } else { ' ' }).collect();
        code.replace_range(start..end, &blanked);
    }
    code
}

/// Names of child modules declared as `#[cfg(test)] mod name;`: whole files of test code.
fn test_only_children(code: &str) -> Vec<String> {
    let mut children = Vec::new();
    let mut rest = code;
    while let Some(start) = rest.find("#[cfg(test)]") {
        let after = rest[start + "#[cfg(test)]".len()..].trim_start();
        let declaration = after.trim_start_matches("pub ").trim_start_matches("pub(crate) ");
        if let Some(name) = declaration.strip_prefix("mod ")
            && let Some(name) = name.split_whitespace().next().and_then(|n| n.strip_suffix(';'))
        {
            children.push(name.to_owned());
        }
        rest = &rest[start + 1..];
    }
    children
}

/// Expands a `use` tree into full paths: `a::{b, c::{d as e, self}}` → `a::b`, `a::c::d`, `a::c`.
fn expand(prefix: &str, tree: &str, out: &mut Vec<String>) {
    let tree = tree.trim();
    let join = |head: &str| match (prefix.is_empty(), head.is_empty()) {
        (true, _) => head.to_owned(),
        (false, true) => prefix.to_owned(),
        (false, false) => format!("{prefix}::{head}"),
    };
    if let Some(open) = tree.find('{') {
        let head = tree[..open].trim().trim_end_matches("::").trim();
        let inner = &tree[open + 1..tree.rfind('}').unwrap_or(tree.len())];
        let (mut depth, mut from) = (0, 0);
        for (index, c) in inner.char_indices() {
            match c {
                '{' => depth += 1,
                '}' => depth -= 1,
                ',' if depth == 0 => {
                    expand(&join(head), &inner[from..index], out);
                    from = index + 1;
                }
                _ => {}
            }
        }
        expand(&join(head), &inner[from..], out);
    } else if !tree.is_empty() {
        let path = tree.split(" as ").next().unwrap_or(tree).trim();
        out.push(if path == "self" { prefix.to_owned() } else { join(path) });
    }
}

/// Every path the code uses, with its line: expanded `use` trees and inline qualified paths.
fn paths(code: &str) -> Vec<(usize, String)> {
    let line_of = |offset: usize| code[..offset].matches('\n').count() + 1;
    let mut found = Vec::new();
    let mut search = 0;
    while let Some(position) = code[search..].find("use ") {
        let start = search + position;
        let boundary = start == 0 || !is_ident(code[..start].chars().last().as_ref());
        let end = code[start..].find(';').map_or(code.len(), |e| start + e);
        if boundary {
            let mut expanded = Vec::new();
            expand("", &code[start + 4..end], &mut expanded);
            found.extend(
                expanded
                    .into_iter()
                    .map(|path| (line_of(start), path.split_whitespace().collect::<String>())),
            );
            search = end;
        } else {
            search = start + 4;
        }
    }
    let roots = ["crate", "sqlx", "mongodb", "axum", "tokio", "serde_json"]
        .iter()
        .chain(&LIBRARY)
        .map(|root| format!("{root}::"));
    for root in roots {
        let root = root.as_str();
        let mut search = 0;
        while let Some(position) = code[search..].find(root) {
            let start = search + position;
            search = start + root.len();
            if start > 0 && (is_ident(code[..start].chars().last().as_ref()) || code[..start].ends_with("::")) {
                continue;
            }
            let path: String = code[start..]
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_' || *c == ':')
                .collect();
            // `root::…::{` is the head of a grouped `use`, already expanded above.
            if path.ends_with("::") && code[start + path.len()..].starts_with('{') {
                continue;
            }
            found.push((line_of(start), path.trim_end_matches(':').to_owned()));
        }
    }
    found
}

/// The crates of the library: the core and the framework. A path into any of them is a path into
/// the library for the allowlists, so that a crate split off the core does not slip out of the rules.
const LIBRARY: [&str; 2] = ["cqrsx_core", "cqrsx_framework"];

/// Whether `path` goes into a crate of the library (a bare crate name is not a path into it).
fn is_library_path(path: &str) -> bool {
    LIBRARY.iter().any(|name| starts_with(path, name) && path != *name)
}

fn starts_with(path: &str, prefix: &str) -> bool {
    path == prefix || path.starts_with(&format!("{prefix}::"))
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .flatten()
    {
        let path = entry.path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// Files declared `#[cfg(test)] mod name;`: whole files of test code. The crate root's children live next to it,
/// every other module's in its own directory.
fn test_files(src: &Path, stripped: &[(PathBuf, String)]) -> BTreeSet<PathBuf> {
    stripped
        .iter()
        .flat_map(|(file, code)| {
            let dir = if file.parent() == Some(src) && (file.ends_with("lib.rs") || file.ends_with("main.rs")) {
                src.to_path_buf()
            } else {
                file.with_extension("")
            };
            test_only_children(code)
                .into_iter()
                .map(move |child| dir.join(format!("{child}.rs")))
        })
        .collect()
}

#[test]
fn every_layer_imports_only_what_it_may() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&src, &mut files);
    let stripped: Vec<(PathBuf, String)> = files
        .iter()
        .map(|file| {
            (
                file.clone(),
                strip(&fs::read_to_string(file).unwrap_or_else(|e| panic!("{}: {e}", file.display()))),
            )
        })
        .collect();
    let test_files = test_files(&src, &stripped);
    let mut broken = Vec::new();
    let mut used = BTreeSet::new();
    let mut checked: BTreeMap<(&str, Option<Layer>), usize> = BTreeMap::new();
    for (file, code) in &stripped {
        let relative = file.strip_prefix(&src).unwrap_or(file);
        if let Located::Module { module, layer } = locate(relative) {
            *checked.entry((module, layer)).or_default() += 1;
        }
        broken.extend(violations(relative, code, test_files.contains(file), EXCEPTIONS, &mut used));
    }
    for (index, exception) in EXCEPTIONS.iter().enumerate() {
        for (at, path) in exception.paths.iter().enumerate() {
            if !used.contains(&(index, at)) {
                broken.push(format!(
                    "exception {} ({}: `{path}`; {}) is not needed any more: remove it",
                    exception.id, exception.place, exception.why
                ));
            }
        }
    }
    let total: usize = checked.values().sum();
    assert!(
        total > 60,
        "only {total} files checked: is the layout still src/<module>/<layer>/…?"
    );
    for (module, layers) in MODULES {
        for layer in *layers {
            assert!(
                checked.get(&(module, Some(*layer))).is_some_and(|count| *count > 0),
                "no file checked in {module}/{}",
                layer.name()
            );
        }
    }
    assert!(broken.is_empty(), "module rules broken:\n{}", broken.join("\n"));
}

/// The rules on examples (backlog 05/03): the box office's application naming the ledger's domain is caught, and so
/// is every other reach across the modules that design 01 rules out.
#[test]
fn the_module_rules_catch_a_reach_into_another_module() {
    let check = |file: &str, code: &str| violations(Path::new(file), &strip(code), false, &[], &mut BTreeSet::new());
    let broken = check("concert/application/fan_ledger.rs", "use crate::fan::domain::Fan;\n");
    assert_eq!(broken.len(), 1, "{broken:?}");
    assert!(
        broken[0].contains("`crate::fan::domain::Fan` is not visible from `concert/application`"),
        "{broken:?}"
    );
    // The contracts of the ledger's tasks are what the box office's application may name of the ledger, nothing more.
    let contract = "use crate::fan::application::record_ticket::RecordTicketV1;\n";
    assert!(check("concert/application/fan_ledger.rs", contract).is_empty());
    for (file, code) in [
        ("concert/presentation/http/queries/get.rs", contract),
        ("concert/application/x.rs", "use crate::fan::application::app::FanApp;\n"),
        ("fan/application/x.rs", "use crate::concert::domain::Concert;\n"),
        ("fan/domain/x.rs", "use crate::concert::domain::events::SeatBooked;\n"),
        (
            "operations/application/x.rs",
            "fn f() { crate::fan::domain::Fan::default(); }\n",
        ),
        (
            "operations/presentation/x.rs",
            "use crate::concert::application::views::concert_hall::ConcertHallView;\n",
        ),
        ("shared/application/x.rs", "use crate::concert;\n"),
        (
            "shared/infrastructure/x.rs",
            "use crate::operations::application::journal::JournalStats;\n",
        ),
        ("concert/domain/x.rs", "use crate::concert::application::app::ConcertApp;\n"),
        ("concert/application/x.rs", "use crate::bootstrap::AppState;\n"),
        ("concert/domain/x.rs", "use cqrsx_framework::postgres::pool::connect_pool;\n"),
        (
            "concert/presentation/x.rs",
            "use cqrsx_core::command::planner::TaskPlanner;\n",
        ),
        (
            "fan/application/x.rs",
            "use cqrsx_core::testing::unavailable_store::UnavailableStore;\n",
        ),
        ("concert/domain/x.rs", "use cqrsx_core::testing::framework::TestFramework;\n"),
        (
            "concert/domain/x.rs",
            "use cqrsx_core::memory::event_repository::MemoryEventRepository;\n",
        ),
        (
            "fan/application/x.rs",
            "use cqrsx_core::memory::view_repository::MemoryViewRepository;\n",
        ),
        ("concert.rs", "use crate::fan::domain::Fan;\n"),
    ] {
        assert_eq!(check(file, code).len(), 1, "{file}: {code}");
    }
    assert!(
        check(
            "fan/application/x.rs",
            "#[cfg(test)]\nmod tests { use cqrsx_core::testing::unavailable_store::UnavailableStore; use crate::testing; }\n"
        )
        .is_empty(),
        "test tooling in test code"
    );
    assert!(
        check(
            "concert/domain/x.rs",
            "#[cfg(test)]\nmod tests { use cqrsx_core::testing::framework::TestFramework; }\n"
        )
        .is_empty(),
        "test tooling in the test code of a domain"
    );
    assert!(check("concert.rs", "pub mod domain; use crate::shared::domain::ConcertId;\n").is_empty());
    // Every file has its place: the old layout, a missing layer, a layer inside a layer and a name the path already
    // says are reported.
    for file in [
        "domain/concert.rs",
        "operations/domain.rs",
        "concert/application/domain/x.rs",
        "concert/domain/concert.rs",
        "fan/application/views/views.rs",
        "operations/presentation/http/maintenance/maintenance.rs",
    ] {
        assert_eq!(check(file, "").len(), 1, "{file}");
    }
    assert!(
        check("main.rs", "use crate::fan::domain::Fan;\n").is_empty(),
        "the composition is exempt"
    );
    // An exception allows its paths in its place only, and in test code only when it says so.
    let exceptions = [Exception {
        id: "T",
        place: "*/presentation",
        paths: &["crate::bootstrap::AppState"],
        tests_only: true,
        why: "",
    }];
    let mut used = BTreeSet::new();
    let state = "use crate::bootstrap::AppState;\n";
    let in_tests = "#[cfg(test)]\nmod tests { use crate::bootstrap::AppState; }\n";
    assert!(
        violations(
            Path::new("fan/presentation/http/queries/wallet.rs"),
            &strip(in_tests),
            false,
            &exceptions,
            &mut used
        )
        .is_empty()
    );
    assert!(
        violations(
            Path::new("fan/presentation.rs"),
            &strip(in_tests),
            false,
            &exceptions,
            &mut used
        )
        .is_empty()
    );
    assert_eq!(used, BTreeSet::from([(0, 0)]));
    assert_eq!(
        violations(
            Path::new("fan/presentation/http/queries/wallet.rs"),
            &strip(state),
            false,
            &exceptions,
            &mut used
        )
        .len(),
        1
    );
    assert_eq!(
        violations(
            Path::new("fan/application/wallet.rs"),
            &strip(in_tests),
            false,
            &exceptions,
            &mut used
        )
        .len(),
        1
    );
}

/// The macros and the rejection trait on examples (backlog 05/04): a domain writes its events and rejections with
/// them, an application its tasks, a presentation names the rejection trait; nothing else of cqrsx reaches them.
#[test]
fn the_macros_and_the_rejection_trait_are_visible_where_they_belong() {
    let check = |file: &str, code: &str| violations(Path::new(file), &strip(code), false, &[], &mut BTreeSet::new());
    for (file, code) in [
        (
            "concert/domain/x.rs",
            "use cqrsx_core::domain::{event::{Event, Events, event}, rejection::Rejection};\n",
        ),
        (
            "concert/domain/x.rs",
            "#[cfg(test)]\nmod tests { use cqrsx_core::domain::rejection::Rejection; }\n",
        ),
        (
            "fan/application/x.rs",
            "use cqrsx_core::{task::{Task, task}, domain::rejection::Rejection};\n",
        ),
        ("concert/presentation/x.rs", "use cqrsx_core::domain::rejection::Rejection;\n"),
        ("concert/presentation/x.rs", "use cqrsx_core::domain::event::Events;\n"),
    ] {
        assert!(check(file, code).is_empty(), "{file}: {code}");
    }
    for (file, code) in [
        ("concert/domain/x.rs", "use cqrsx_core::task::Task;\n"),
        ("concert/domain/x.rs", "use cqrsx_core::task::task;\n"),
        ("concert/presentation/x.rs", "use cqrsx_core::domain::event::Event;\n"),
        ("concert/presentation/x.rs", "use cqrsx_core::domain::event::event;\n"),
        ("fan/presentation/x.rs", "use cqrsx_core::task::Task;\n"),
        ("fan/presentation/x.rs", "use cqrsx_core::task::task;\n"),
    ] {
        let broken = check(file, code);
        assert_eq!(broken.len(), 1, "{file}: {code}");
        assert!(broken[0].contains("uses a cqrsx module outside its allowlist"), "{broken:?}");
    }
}

/// Backlog 05/08: the HTTP handler hands a command to the framework and answers its outcome; nothing else of the command
/// path reaches a presentation. Backlog 05/12: the framework is the port, the metadata of the command its own.
#[test]
fn the_command_port_is_visible_in_the_presentation_and_nothing_more() {
    let check = |file: &str, code: &str| violations(Path::new(file), &strip(code), false, &[], &mut BTreeSet::new());
    for code in [
        "use cqrsx_core::command::CommandError;\nuse cqrsx_framework::Cqrsx;\n",
        "fn f(e: cqrsx_core::command::CommandError<()>) {}\n",
        "fn f(cqrsx: &cqrsx_framework::Cqrsx) {}\n",
        "use cqrsx_framework::command::CommandResult;\n",
    ] {
        assert!(check("concert/presentation/x.rs", code).is_empty(), "{code}");
    }
    // The report of a command is built by a test of the layer only.
    let report = "use cqrsx_core::command::CommitReport;\nuse cqrsx_core::domain::event::EventEnvelope;\n";
    let broken = check("concert/presentation/x.rs", report);
    assert_eq!(broken.len(), 2, "{broken:?}");
    assert!(broken.iter().all(|why| why.contains("outside tests")), "{broken:?}");
    let in_test = violations(
        Path::new("concert/presentation/x.rs"),
        &strip(report),
        true,
        &[],
        &mut BTreeSet::new(),
    );
    assert!(in_test.is_empty(), "{in_test:?}");
    for code in [
        "use cqrsx_core::command::CommandExecutor;\n",
        "use cqrsx_core::command::metadata::CommandMetadata;\n",
        "use cqrsx_core::domain::command::Command;\n",
        "use cqrsx_core::command::observer::CommandObserver;\n",
        "use cqrsx_core::testing::command_executor::TestCommandExecutor;\n",
        "use cqrsx_core::command::executor::StoreCommandExecutor;\n",
        "use cqrsx_framework::build::Builder;\n",
    ] {
        let broken = check("fan/presentation/x.rs", code);
        assert_eq!(broken.len(), 1, "{code}");
        assert!(broken[0].contains("uses a cqrsx module outside its allowlist"), "{broken:?}");
    }
}

/// The wrong documents a verification found are answered as the framework reports them: the two types that describe one,
/// nothing else of `view::verify` (its functions and counters stay in the application).
#[test]
fn a_difference_of_a_verification_is_visible_in_the_presentation_and_nothing_more_of_verify() {
    let check = |file: &str, code: &str| violations(Path::new(file), &strip(code), false, &[], &mut BTreeSet::new());
    for code in [
        "use cqrsx_core::view::verify::Difference;\n",
        "use cqrsx_core::view::verify::DifferenceKind;\n",
        "fn f(d: Vec<cqrsx_core::view::verify::Difference>) {}\n",
    ] {
        assert!(check("operations/presentation/x.rs", code).is_empty(), "{code}");
    }
    for code in [
        "use cqrsx_core::view::verify::Verification;\n",
        "use cqrsx_core::view::verify::verify;\n",
    ] {
        let broken = check("operations/presentation/x.rs", code);
        assert_eq!(broken.len(), 1, "{code}");
        assert!(broken[0].contains("uses a cqrsx module outside its allowlist"), "{broken:?}");
    }
    assert!(check("operations/application/x.rs", "use cqrsx_core::view::verify::Verification;\n").is_empty());
}

/// Backlog 07/07: the framework is a crate of its own, `cqrsx_framework`; every crate of the framework falls under the
/// allowlists, not only the core, `cqrsx_core`.
#[test]
fn every_crate_of_the_library_is_under_the_rules() {
    let check = |file: &str, code: &str| violations(Path::new(file), &strip(code), false, &[], &mut BTreeSet::new());
    // A domain names no part of the library, in a `use` tree or inline.
    for (code, reports) in [
        ("use cqrsx_framework::Cqrsx;\n", 1),
        ("use cqrsx_framework::{Cqrsx, build::Builder};\n", 2),
        ("fn f(cqrsx: &cqrsx_framework::Cqrsx) {}\n", 1),
    ] {
        let broken = check("concert/domain/x.rs", code);
        assert_eq!(broken.len(), reports, "{code}: {broken:?}");
        assert!(broken[0].contains("uses a cqrsx module outside its allowlist"), "{broken:?}");
    }
    // A presentation names the framework itself and nothing else of it.
    assert!(check("concert/presentation/x.rs", "use cqrsx_framework::Cqrsx;\n").is_empty());
    for code in [
        "use cqrsx_framework::settings::Settings;\n",
        "fn f() { cqrsx_framework::build::Builder::default(); }\n",
        "use cqrsx_framework::postgres::pool::connect_pool;\n",
        "use cqrsx_framework::mongodb::view_repository::MongoDbViewRepository;\n",
    ] {
        let broken = check("fan/presentation/x.rs", code);
        assert_eq!(broken.len(), 1, "{code}: {broken:?}");
        assert!(broken[0].contains("uses a cqrsx module outside its allowlist"), "{broken:?}");
    }
    // An application assembles nothing of the process and opens no store, but may use the framework's settings.
    assert!(check("operations/application/x.rs", "use cqrsx_framework::settings::Settings;\n").is_empty());
    for (code, prefix) in [
        ("use cqrsx_framework::process::ServeError;\n", "cqrsx_framework::process"),
        ("use cqrsx_framework::axum::server;\n", "cqrsx_framework::axum"),
        (
            "use cqrsx_framework::postgres::pool::connect_pool;\n",
            "cqrsx_framework::postgres",
        ),
        (
            "use cqrsx_framework::{Cqrsx, postgres::Postgres};\n",
            "cqrsx_framework::postgres",
        ),
        (
            "fn f() { cqrsx_framework::mongodb::checkpoint_store::MongoDbCheckpointStore::new(); }\n",
            "cqrsx_framework::mongodb",
        ),
    ] {
        let broken = check("operations/application/x.rs", code);
        assert_eq!(broken.len(), 1, "{code}: {broken:?}");
        assert!(broken[0].contains(&format!("uses `{prefix}`")), "{broken:?}");
    }
    // A bare crate name is no path into it; an inline path of any crate of the framework is collected.
    assert!(!is_library_path("cqrsx_framework") && is_library_path("cqrsx_framework::Cqrsx"));
    assert!(!is_library_path("cqrsx_other::Cqrsx"));
    let found: Vec<String> = paths("fn f() { cqrsx_core::testing::framework::TestFramework::default(); }\n")
        .into_iter()
        .map(|(_, path)| path)
        .collect();
    assert_eq!(found, ["cqrsx_core::testing::framework::TestFramework::default"]);
}

/// Backlog 05/10: a presentation reads a read model through the framework and answers its stored documents; nothing else
/// of the read side reaches it. Backlog 05/12: the framework's view (`cqrsx.view::<V>()`) instead of a repository.
#[test]
fn the_read_model_queries_are_visible_in_the_presentation_and_nothing_more_of_the_read_side() {
    let check = |file: &str, code: &str| violations(Path::new(file), &strip(code), false, &[], &mut BTreeSet::new());
    for code in [
        "use cqrsx_core::view::repository::StoredView;\nuse cqrsx_framework::Cqrsx;\n",
        "fn f(d: cqrsx_core::view::repository::StoredView<()>) {}\n",
    ] {
        assert!(check("concert/presentation/x.rs", code).is_empty(), "{code}");
    }
    for code in [
        "use cqrsx_core::view::repository::ViewRepository;\n",
        "use cqrsx_framework::views::Views;\n",
        "use cqrsx_core::view::projection::ViewProjection;\n",
        "use cqrsx_core::view::repository::ViewMeta;\n",
        "use cqrsx_core::view::verify::verify;\n",
        "use cqrsx_framework::mongodb::view_repository::MongoDbViewRepository;\n",
        "use cqrsx_core::memory::view_repository::MemoryViewRepository;\n",
    ] {
        let broken = check("fan/presentation/x.rs", code);
        assert_eq!(broken.len(), 1, "{code}");
        assert!(broken[0].contains("uses a cqrsx module outside its allowlist"), "{broken:?}");
    }
}

/// Backlog 05/05: a command decides itself in the domain (`Decide`) and derives what is known of it; the domain sees
/// nothing else of the command path, and the event sink is gone.
#[test]
fn the_command_derives_and_the_decide_contract_are_visible_in_the_domain() {
    let check = |file: &str, code: &str| violations(Path::new(file), &strip(code), false, &[], &mut BTreeSet::new());
    for code in [
        "use cqrsx_core::domain::command::{Command, Decide};\n",
        "#[cfg(test)]\nmod tests { use cqrsx_core::domain::command::Command; }\n",
    ] {
        assert!(check("concert/domain/x.rs", code).is_empty(), "{code}");
    }
    for code in [
        "use cqrsx_core::projection::EventHandler;\n",
        "use cqrsx_core::command::CommandExecutor;\n",
        "use cqrsx_core::command::planner::TaskPlanner;\n",
        "use cqrsx_core::domain::command::CommandId;\n",
    ] {
        let broken = check("fan/domain/x.rs", code);
        assert_eq!(broken.len(), 1, "{code}");
        assert!(broken[0].contains("uses a cqrsx module outside its allowlist"), "{broken:?}");
    }
}

/// The four entries of the framework's `Cqrsx`, which are also the kinds of presentation: what a file under
/// `presentation/<transport>/` does is told by the directory it lies in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Entry {
    Commands,
    Queries,
    History,
    Maintenance,
}

impl Entry {
    const ALL: [Entry; 4] = [Entry::Commands, Entry::Queries, Entry::History, Entry::Maintenance];

    /// The name of the kind's directory.
    fn dir(self) -> &'static str {
        match self {
            Entry::Commands => "commands",
            Entry::Queries => "queries",
            Entry::History => "history",
            Entry::Maintenance => "maintenance",
        }
    }

    /// The calls of the entry, for a message.
    fn call(self) -> &'static str {
        match self {
            Entry::Commands => "`execute::<A>(..)` or `with_metadata(..)`",
            Entry::Queries => "`view::<V>()`",
            Entry::History => "`history::<A>(..)`",
            Entry::Maintenance => "`views()` or `view::<V>().rebuild(..)`",
        }
    }
}

/// The transports of a presentation; a new one (a queue, a scheduler) is a sibling directory of `http`.
const TRANSPORTS: &[&str] = &["http"];

/// Application items that reach a framework entry for a presentation that names them, each with the application file that
/// calls the entry. A path is an item (never a whole module that also holds items unrelated to the entry). The next
/// test keeps the files equal to the application files that name an entry.
const ENTRY_VIA_APPLICATION: &[(&str, &str, Entry)] = &[
    (
        "crate::concert::application::time_travel",
        "concert/application/time_travel.rs",
        Entry::History,
    ),
    (
        "crate::concert::application::rebuild::rebuild_hall",
        "concert/application/rebuild.rs",
        Entry::Maintenance,
    ),
    (
        "crate::operations::application::rebuild::ReadSideService",
        "operations/application/framework.rs",
        Entry::Maintenance,
    ),
    (
        "crate::operations::application::verify::VerifyService",
        "operations/application/framework.rs",
        Entry::Maintenance,
    ),
];

/// The framework entry a call names, if `name_start` (in stripped code) is the name of one and `receiver` is what the
/// call is made on: the identifier before the dot (whitespace and line breaks skipped; empty after a `)` or a `]`) or
/// `Cqrsx` for a path. The entries are `execute::<` (a command; not on `command`, the `TaskCommand` parameter of a task
/// handler, whose command runs under the id of its task) and `with_metadata(` on `cqrsx` or `Cqrsx` (`NewTask` and `Then`
/// have a `with_metadata` of their own), `history(` or `history::<`, `views(` and `view::<V>(..)`, which is the maintenance
/// entry when `.rebuild` follows it and a query otherwise; whitespace and line breaks between the parts do not matter
/// (rustfmt breaks chains). Limits of a textual check: a method named like an entry on another type is reported, a
/// receiver is told by its name, so a `Cqrsx` kept under another name and a command executor named `command` are not
/// recognised, and a view kept in a variable and rebuilt later reads as a query.
fn entry_at(code: &str, name_start: usize, receiver: &str) -> Option<Entry> {
    let rest = &code[name_start..];
    let name: String = rest.chars().take_while(|c| is_ident(Some(c))).collect();
    let after = rest[name.len()..].trim_start();
    match name.as_str() {
        "execute" => {
            let called = after.starts_with("::<") || (receiver == "Cqrsx" && after.starts_with('('));
            (called && receiver != "command").then_some(Entry::Commands)
        }
        "with_metadata" => (after.starts_with('(') && (receiver == "cqrsx" || receiver == "Cqrsx")).then_some(Entry::Commands),
        "history" => (after.starts_with('(') || after.starts_with("::")).then_some(Entry::History),
        "views" => after.starts_with('(').then_some(Entry::Maintenance),
        "view" => {
            let mut after = after;
            if after.starts_with("::<") {
                let mut depth = 0;
                let end = after.char_indices().find_map(|(index, c)| {
                    match c {
                        '<' => depth += 1,
                        '>' => depth -= 1,
                        _ => {}
                    }
                    (depth == 0 && c == '>').then_some(index + 1)
                })?;
                after = after[end..].trim_start();
            }
            if !after.starts_with('(') {
                return None;
            }
            let mut depth = 0;
            let end = after.char_indices().find_map(|(index, c)| {
                match c {
                    '(' => depth += 1,
                    ')' => depth -= 1,
                    _ => {}
                }
                (depth == 0 && c == ')').then_some(index + 1)
            })?;
            let rebuilds = after[end..]
                .trim_start()
                .strip_prefix(".rebuild")
                .is_some_and(|tail| !is_ident(tail.chars().next().as_ref()));
            Some(if rebuilds { Entry::Maintenance } else { Entry::Queries })
        }
        _ => None,
    }
}

/// The framework entries a stripped code calls directly, with their lines: `cqrsx.execute::<A>(..)`,
/// `Cqrsx::execute(..)` and the like. Each call is told with the identifier it is made on (see `entry_at`).
fn framework_entries(code: &str) -> Vec<(usize, Entry)> {
    let line_of = |offset: usize| code[..offset].matches('\n').count() + 1;
    let dotted = code.match_indices('.').map(|(at, _)| {
        let before = code[..at].trim_end();
        let receiver_start = before
            .char_indices()
            .rev()
            .take_while(|(_, c)| is_ident(Some(c)))
            .last()
            .map_or(before.len(), |(index, _)| index);
        (at + 1, &before[receiver_start..])
    });
    let qualified = code
        .match_indices("Cqrsx::")
        .filter(|(at, _)| !is_ident(code[..*at].chars().last().as_ref()))
        .map(|(at, _)| (at + "Cqrsx::".len(), "Cqrsx"));
    let mut found: Vec<(usize, Entry)> = dotted
        .chain(qualified)
        .filter_map(|(start, receiver)| entry_at(code, start, receiver).map(|entry| (line_of(start), entry)))
        .collect();
    found.sort();
    found
}

/// The path of a presentation file as components without `.rs`, or `None` for any other file.
fn presentation_parts(relative: &Path) -> Option<Vec<String>> {
    let parts: Vec<String> = relative
        .iter()
        .map(|part| part.to_string_lossy().trim_end_matches(".rs").to_owned())
        .collect();
    let in_module = parts
        .first()
        .is_some_and(|first| MODULES.iter().any(|(module, _)| module == first));
    (in_module && parts.get(1).is_some_and(|layer| layer == "presentation")).then_some(parts)
}

/// The framework entries a stripped file of production code uses: the calls it makes and the entries of the application
/// items it names (`ENTRY_VIA_APPLICATION`).
fn entries_named(code: &str) -> Vec<(usize, Entry)> {
    let production = without_test_modules(code);
    let mut found = framework_entries(&production);
    for (line, path) in paths(&production) {
        found.extend(
            ENTRY_VIA_APPLICATION
                .iter()
                .filter(|(item, _, _)| starts_with(&path, item))
                .map(|(_, _, entry)| (line, *entry)),
        );
    }
    found.sort();
    found.dedup();
    found
}

/// The kind rule on one file with stripped `code`: a file under `presentation/<transport>/<kind>/` uses only the entry of its
/// kind; every other file of a presentation uses none of the four; the transport and the kind are among the known ones.
fn kind_violations(relative: &Path, code: &str) -> Vec<String> {
    let Some(parts) = presentation_parts(relative) else {
        return Vec::new();
    };
    let shown = relative.display();
    if let Some(transport) = parts.get(2)
        && !TRANSPORTS.contains(&transport.as_str())
    {
        return vec![format!(
            "{shown}: `{transport}` is not a transport ({}): a presentation file lies under `presentation/<transport>/`",
            TRANSPORTS.join(", ")
        )];
    }
    let own = if parts.len() >= 5 {
        match Entry::ALL.iter().find(|entry| entry.dir() == parts[3]) {
            Some(entry) => Some(*entry),
            None => {
                return vec![format!(
                    "{shown}: `{}` is not a kind: a directory of a transport is `commands`, `queries`, `history` or \
                     `maintenance`",
                    parts[3]
                )];
            }
        }
    } else {
        None
    };
    entries_named(code)
        .into_iter()
        .filter(|(_, entry)| Some(*entry) != own)
        .map(|(line, entry)| match own {
            Some(own) => format!(
                "{shown}:{line}: uses the {} entry ({}), but the file is in `{}/`",
                entry.dir(),
                entry.call(),
                own.dir()
            ),
            None => format!(
                "{shown}:{line}: uses the {} entry ({}), but a file outside the kind directories uses none of the four",
                entry.dir(),
                entry.call()
            ),
        })
        .collect()
}

/// The stripped source of every file of the crate that is not a test file, with its path relative to `src`.
fn production_sources() -> Vec<(PathBuf, String)> {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&src, &mut files);
    let stripped: Vec<(PathBuf, String)> = files
        .iter()
        .map(|file| {
            let code = fs::read_to_string(file).unwrap_or_else(|e| panic!("{}: {e}", file.display()));
            (file.clone(), strip(&code))
        })
        .collect();
    let test_files = test_files(&src, &stripped);
    stripped
        .into_iter()
        .filter(|(file, _)| !test_files.contains(file))
        .map(|(file, code)| (file.strip_prefix(&src).map(Path::to_path_buf).unwrap_or(file), code))
        .collect()
}

/// A file of a presentation names the framework entry of its kind and no other (a presentation file outside the kind
/// directories none of the four), the transports and the kinds are the known ones, and the production code of the tree
/// obeys it. Every kind is exercised, so the rule cannot pass for lack of files.
#[test]
fn a_presentation_file_names_only_the_framework_entry_of_its_kind() {
    let mut broken = Vec::new();
    let (mut checked, mut outside) = (0, 0);
    let mut exercised = BTreeSet::new();
    for (relative, code) in production_sources() {
        let Some(parts) = presentation_parts(&relative) else {
            continue;
        };
        checked += 1;
        broken.extend(kind_violations(&relative, &code));
        match parts
            .get(3)
            .and_then(|kind| Entry::ALL.iter().find(|entry| entry.dir() == kind))
        {
            Some(entry) if parts.len() >= 5 => {
                if !entries_named(&code).is_empty() {
                    exercised.insert(*entry);
                }
            }
            Some(_) | None => outside += 1,
        }
    }
    assert!(broken.is_empty(), "kind rule broken:\n{}", broken.join("\n"));
    assert!(
        checked >= 12,
        "only {checked} presentation files: is the layout still presentation/<transport>/<kind>/?"
    );
    assert!(outside > 0, "no presentation file outside the kind directories");
    assert_eq!(
        exercised,
        BTreeSet::from(Entry::ALL),
        "a kind with no file that names its entry"
    );
}

/// The kind rule on examples: every wrong entry in every kind, an entry in a file outside the kind directories, an
/// entry reached through an application item, a stray file and a stray directory are refused; the right entries,
/// formatted chains, the free calls of the process, comments, strings and test modules are not.
#[test]
fn the_kind_rule_refuses_every_wrong_entry() {
    let check = |file: &str, code: &str| kind_violations(Path::new(file), &strip(code));
    let (commands, queries) = (
        "concert/presentation/http/commands/x.rs",
        "concert/presentation/http/queries/x.rs",
    );
    let (history, maintenance) = (
        "concert/presentation/http/history/x.rs",
        "concert/presentation/http/maintenance/x.rs",
    );
    let free = "operations/presentation/http/health.rs";
    let execute = "fn f(cqrsx: &Cqrsx) { cqrsx.execute::<A>(&id, command_id, c); }\n";
    let chain = "fn f(cqrsx: &Cqrsx) { cqrsx.with_metadata(pairs).execute::<A>(&id, command_id, c); }\n";
    let get = "fn f(cqrsx: &Cqrsx) { cqrsx.view::<V>().get(&id); }\n";
    let list = "fn f(cqrsx: &Cqrsx) { cqrsx.view::<V>()\n    .list(); }\n";
    let rebuild = "fn f(cqrsx: &Cqrsx) { cqrsx.view::<V>()\n    .rebuild(&id); }\n";
    let views = "fn f(cqrsx: &Cqrsx) { cqrsx.views().status(); }\n";
    let replay = "fn f(cqrsx: &Cqrsx) { cqrsx.history::<A>(&id); }\n";
    for (file, code) in [
        (queries, execute),
        (queries, views),
        (queries, replay),
        (queries, rebuild),
        (queries, chain),
        (history, chain),
        (maintenance, chain),
        (free, chain),
        (
            queries,
            "fn f(cqrsx: &Cqrsx) { Cqrsx::execute(cqrsx, &id, command_id, c); }\n",
        ),
        (history, "fn f(cqrsx: &Cqrsx) { Cqrsx::with_metadata(cqrsx, pairs); }\n"),
        (commands, get),
        (commands, views),
        ("concert/presentation/http/commands/execute/response.rs", get),
        (history, execute),
        (history, list),
        (maintenance, get),
        (maintenance, execute),
        (maintenance, replay),
        (free, execute),
        (free, get),
        (free, replay),
        (free, views),
        ("shared/presentation/http.rs", execute),
        ("concert/presentation/http.rs", views),
        ("concert/presentation.rs", get),
        // An application item that reaches an entry counts as naming it.
        (queries, "use crate::concert::application::time_travel;\n"),
        (commands, "use crate::concert::application::rebuild::rebuild_hall;\n"),
        (history, "use crate::operations::application::rebuild::ReadSideService;\n"),
        (free, "use crate::operations::application::verify::{VerifyService, X};\n"),
        // Where a file lies.
        ("concert/presentation/get.rs", ""),
        ("operations/presentation/http/activity/stream.rs", ""),
    ] {
        assert_eq!(check(file, code).len(), 1, "{file}: {code}");
    }
    let broken = check(
        queries,
        "fn f() {}\nfn g(cqrsx: &Cqrsx) { cqrsx.view::<V>().rebuild(&id); }\n",
    );
    assert_eq!(
        broken,
        [
            "concert/presentation/http/queries/x.rs:2: uses the maintenance entry (`views()` or `view::<V>().rebuild(..)`), \
          but the file is in `queries/`"
        ]
    );
    assert!(check("operations/presentation/http/activity/stream.rs", "")[0].contains("`activity` is not a kind"));
    assert!(check("concert/presentation/get.rs", "")[0].contains("`get` is not a transport"));
    for (file, code) in [
        (
            commands,
            "fn f(cqrsx: &Cqrsx) {\n    cqrsx\n        .execute::<A>(&id, command_id, c)\n        .await;\n}\n",
        ),
        (
            commands,
            "fn f(cqrsx: &Cqrsx) {\n    cqrsx\n        .with_metadata(pairs)\n        .execute::<A>(&id, command_id, c);\n}\n",
        ),
        (commands, execute),
        (commands, chain),
        (
            commands,
            "fn f(cqrsx: &Cqrsx) { Cqrsx::execute(cqrsx, &id, command_id, c); }\n",
        ),
        // The command of a task's handler is its parameter `command`, and a task has a `with_metadata` of its own: no entry.
        (queries, "fn f(command: TaskCommand) { command.execute::<A>(&id, c); }\n"),
        (
            free,
            "fn f() { then.with_metadata(pairs).task(p); NewTask::from_payload(f, p).with_metadata(m); }\n",
        ),
        (queries, get),
        (queries, list),
        (
            queries,
            "fn f(cqrsx: &Cqrsx) { wallet_of(&cqrsx.view::<Wrapper<V>>(), &id); }\n",
        ),
        (history, replay),
        (history, "use crate::concert::application::time_travel;\n"),
        // A helper next to the endpoints of its kind, and the request and response of a directory endpoint, name no
        // entry or the entry of their kind.
        ("concert/presentation/http/history/summary.rs", "fn summary() {}\n"),
        (
            "concert/presentation/http/commands/execute/request.rs",
            "fn into_command() {}\n",
        ),
        (
            "concert/presentation/http/history/state_at/response.rs",
            "use crate::concert::application::time_travel::ConcertAt;\n",
        ),
        (
            "operations/presentation/http/maintenance/rebuild/response.rs",
            "use crate::operations::application::rebuild::{RebuildRefused, RebuildStarted};\n",
        ),
        (maintenance, views),
        (maintenance, rebuild),
        (
            maintenance,
            "use crate::operations::application::rebuild::{ReadSideService, RebuildRefused};\n",
        ),
        (maintenance, "use crate::concert::application::rebuild::rebuild_hall;\n"),
        (
            free,
            "fn f(cqrsx: &Cqrsx) { cqrsx.settings().snapshot_every(); cqrsx.stopping(); dependency::<T>(cqrsx)?; }\n",
        ),
        (free, "use crate::operations::application::rebuild::RebuildPace;\n"),
        (
            "concert/presentation/http.rs",
            "fn routes() { Router::new().route(\"/x\", get(queries::get::handle)); }\n",
        ),
        // Comments, strings, test modules, fields and bindings are no calls.
        (queries, "// cqrsx.execute::<A>(..)\nfn f() { let s = \"cqrsx.views()\"; }\n"),
        (
            queries,
            "#[cfg(test)]\nmod tests { fn f(cqrsx: &Cqrsx) { cqrsx.execute::<A>(&id, command_id, c); } }\n",
        ),
        (
            free,
            "fn f(stored: S) { let StoredView { id, view, .. } = stored; stored.view.sold; }\n",
        ),
    ] {
        assert!(check(file, code).is_empty(), "{file}: {code}: {:?}", check(file, code));
    }
}

/// Public types of a presentation that carry serde derives but are neither the input nor the answer of an endpoint:
/// the data of a server-sent event.
const NOT_ENDPOINT_TYPES: &[&str] = &["ActivityHello"];

/// The one file of a presentation that builds JSON by hand: the shape every error answer shares.
const JSON_BUILDERS: &[&str] = &["shared/presentation/http/error.rs"];

/// A public struct or enum of stripped code with the traits it derives.
#[derive(Debug, PartialEq, Eq)]
struct PublicType {
    line: usize,
    name: String,
    derives: Vec<String>,
}

/// The index of the bracket that opens the one at `close` (`)`, `]` or `}`), in stripped code.
fn opening(code: &str, close: usize) -> Option<usize> {
    let mut depth = 0;
    for (index, c) in code[..=close].char_indices().rev() {
        match c {
            ')' | ']' | '}' => depth += 1,
            '(' | '[' | '{' => {
                depth -= 1;
                if depth == 0 {
                    return Some(index);
                }
            }
            _ => {}
        }
    }
    None
}

/// The traits named in the `#[derive(..)]` attributes right before the item that starts at `item`, by their last path
/// segment (`serde::Serialize` is `Serialize`); other attributes between them are skipped.
fn derives_before(code: &str, item: usize) -> Vec<String> {
    let mut derives = Vec::new();
    let mut end = item;
    loop {
        let before = code[..end].trim_end();
        if !before.ends_with(']') {
            return derives;
        }
        let Some(open) = opening(before, before.len() - 1) else {
            return derives;
        };
        let Some(attribute) = before[..open].strip_suffix('#').map(|_| &before[open..]) else {
            return derives;
        };
        if let Some(list) = attribute.strip_prefix("[derive(").and_then(|rest| rest.strip_suffix(")]")) {
            derives.extend(
                list.split(',')
                    .filter_map(|name| name.rsplit("::").next())
                    .map(|name| name.trim().to_owned())
                    .filter(|name| !name.is_empty()),
            );
        }
        end = open - 1;
    }
}

/// The public structs and enums of stripped code, `pub` with or without a restriction (`pub(crate)`).
fn public_types(code: &str) -> Vec<PublicType> {
    let mut found = Vec::new();
    for keyword in ["struct", "enum"] {
        for (at, _) in code.match_indices(keyword) {
            let rest = &code[at + keyword.len()..];
            let is_word = !is_ident(code[..at].chars().last().as_ref()) && rest.starts_with(char::is_whitespace);
            if !is_word {
                continue;
            }
            let mut before = code[..at].trim_end();
            if before.ends_with(')')
                && let Some(open) = opening(before, before.len() - 1)
            {
                before = before[..open].trim_end();
            }
            let Some(item) = before
                .strip_suffix("pub")
                .filter(|rest| !is_ident(rest.chars().last().as_ref()))
            else {
                continue;
            };
            let name: String = rest.trim_start().chars().take_while(|c| is_ident(Some(c))).collect();
            found.push(PublicType {
                line: code[..at].matches('\n').count() + 1,
                name,
                derives: derives_before(code, item.len()),
            });
        }
    }
    found.sort_by_key(|item| item.line);
    found
}

/// The naming rule on one file with stripped `code`: the input of an endpoint is a `…Request`, its answer a
/// `…Response`, and no presentation builds JSON by hand outside the error shape. A public type that derives
/// `Deserialize` ends in `Request`, one that derives `Serialize` in `Response`; the parts of a body are private types
/// and have any name. Limits of a textual check: a hand-written `impl Serialize` is not seen, and a type that
/// derives both is held to `Request` first.
fn wire_violations(relative: &Path, code: &str) -> Vec<String> {
    if presentation_parts(relative).is_none() {
        return Vec::new();
    }
    let production = without_test_modules(code);
    let shown = relative.display();
    let mut broken = Vec::new();
    for item in public_types(&production) {
        let has = |name: &str| item.derives.iter().any(|derive| derive == name);
        let rule = if has("Deserialize") {
            Some(("Deserialize", "Request"))
        } else if has("Serialize") {
            Some(("Serialize", "Response"))
        } else {
            None
        };
        if let Some((derive, suffix)) = rule
            && !item.name.ends_with(suffix)
            && !NOT_ENDPOINT_TYPES.contains(&item.name.as_str())
        {
            broken.push(format!(
                "{shown}:{}: `{}` derives `{derive}`: a public type of a presentation that does is named `<Subject><Action>{suffix}` \
                 (the parts of a body are private)",
                item.line, item.name
            ));
        }
    }
    if !JSON_BUILDERS.iter().any(|file| Path::new(file) == relative) {
        for (at, _) in production.match_indices("json!") {
            if !is_ident(production[..at].chars().last().as_ref()) {
                broken.push(format!(
                    "{shown}:{}: `json!` builds an answer by hand: a presentation answers with a `…Response` type",
                    production[..at].matches('\n').count() + 1
                ));
            }
        }
    }
    broken
}

/// Every public type of a presentation that is serialized or deserialized is named for its role, and no presentation
/// holds a `json!` outside the error shape. Both kinds of type are exercised, so the rule cannot pass for lack of them.
#[test]
fn a_presentation_names_its_requests_and_responses_and_builds_no_json_by_hand() {
    let mut broken = Vec::new();
    let (mut requests, mut responses) = (0, 0);
    for (relative, code) in production_sources() {
        broken.extend(wire_violations(&relative, &code));
        if presentation_parts(&relative).is_some() {
            for item in public_types(&without_test_modules(&code)) {
                requests += usize::from(item.name.ends_with("Request") && item.derives.iter().any(|d| d == "Deserialize"));
                responses += usize::from(item.name.ends_with("Response") && item.derives.iter().any(|d| d == "Serialize"));
            }
        }
    }
    assert!(broken.is_empty(), "naming rule broken:\n{}", broken.join("\n"));
    assert!(
        requests >= 2,
        "only {requests} request types: is the rule still looking at the presentations?"
    );
    assert!(
        responses >= 10,
        "only {responses} response types: is the rule still looking at the presentations?"
    );
}

/// The naming rule on examples: a wrong name for a request or a response, in any spelling of the derive and the
/// visibility, and a hand-built answer are refused; the right names, private parts, the event data, derives that carry
/// no serde, `json!` in tests and in the error shape, other layers, comments and strings are not.
#[test]
fn the_naming_rule_refuses_a_misnamed_wire_type_and_a_hand_built_answer() {
    let check = |file: &str, code: &str| wire_violations(Path::new(file), &strip(code));
    let handler = "concert/presentation/http/commands/x.rs";
    for code in [
        "#[derive(Debug, Deserialize)]\npub struct CommandDto { a: u8 }\n",
        "#[derive(Debug, Deserialize)]\npub enum CommandDto { A }\n",
        "#[derive(Debug, Serialize)]\npub struct Answer { a: u8 }\n",
        "#[derive(Debug, serde::Serialize)]\npub struct Answer;\n",
        "#[derive(\n    Debug,\n    Serialize,\n)]\npub struct Answer;\n",
        "#[derive(Debug)]\n#[derive(Serialize)]\n#[serde(transparent)]\npub struct Answer(Vec<u8>);\n",
        "#[derive(Serialize)]\npub(crate) struct Answer;\n",
        "#[derive(Serialize)]\npub struct ResponseOfThings;\n",
        "#[derive(Deserialize)]\npub struct Request2;\n",
    ] {
        let broken = check(handler, code);
        assert_eq!(broken.len(), 1, "{code}: {broken:?}");
        assert!(broken[0].contains("derives"), "{broken:?}");
    }
    for code in [
        "fn f() -> Json<Value> { Json(json!({ \"a\": 1 })) }\n",
        "fn f() { serde_json::json!(1); }\n",
    ] {
        let broken = check(handler, code);
        assert_eq!(broken.len(), 1, "{code}: {broken:?}");
        assert!(broken[0].contains("`json!`"), "{broken:?}");
    }
    for code in [
        "#[derive(Debug, Deserialize)]\npub struct ConcertCommandRequest { a: u8 }\n",
        "#[derive(Debug, Serialize)]\n#[serde(transparent)]\npub struct ConcertHallListResponse(Vec<Entry>);\n",
        "#[derive(Debug, Serialize)]\nstruct Entry { a: u8 }\n",
        "#[derive(Debug, Serialize)]\npub(super) struct ConcertHallResponse { a: u8 }\n",
        "#[derive(Debug, Serialize)]\npub struct ActivityHello { a: u8 }\n",
        "#[derive(Debug, Clone)]\npub struct Anything { a: u8 }\n",
        "pub struct Plain;\npub enum Plainer {}\n",
        "#[derive(Debug, Serialize, Deserialize)]\nstruct Both;\n",
        "// #[derive(Serialize)] pub struct Answer;\nlet s = \"json!(1)\";\n",
        "#[cfg(test)]\nmod tests { #[derive(Serialize)] pub struct Answer; fn f() { json!(1); } }\n",
        "fn f() { to_json!(1); my_json!(1); }\n",
    ] {
        assert!(check(handler, code).is_empty(), "{code}");
    }
    assert!(check("shared/presentation/http/error.rs", "fn f() { json!({}); }\n").is_empty());
    assert_eq!(check("shared/presentation/http.rs", "fn f() { json!({}); }\n").len(), 1);
    // Only a presentation is held to the names.
    let misnamed = "#[derive(Serialize)]\npub struct Answer;\nfn f() { json!(1); }\n";
    for file in [
        "concert/application/x.rs",
        "shared/infrastructure/x.rs",
        "concert/domain/x.rs",
        "concert.rs",
    ] {
        assert!(check(file, misnamed).is_empty(), "{file}");
    }
}

/// The application items that reach a framework entry are listed (`ENTRY_VIA_APPLICATION`): the production code of the
/// application files that call an entry is exactly the files the list names, with the entries it names. A new
/// application function over the framework, or one that stops using it, fails here until the list says so.
#[test]
fn the_application_items_that_reach_a_framework_entry_are_listed() {
    let calling: BTreeSet<(String, Entry)> = production_sources()
        .into_iter()
        .filter(|(relative, _)| {
            let parts = relative
                .iter()
                .map(|part| part.to_string_lossy().into_owned())
                .collect::<Vec<_>>();
            parts.get(1).is_some_and(|layer| layer == "application")
        })
        .flat_map(|(relative, code)| {
            let entries: BTreeSet<Entry> = framework_entries(&without_test_modules(&code))
                .into_iter()
                .map(|(_, entry)| entry)
                .collect();
            let file = relative.to_string_lossy().into_owned();
            entries.into_iter().map(move |entry| (file.clone(), entry))
        })
        .collect();
    let listed: BTreeSet<(String, Entry)> = ENTRY_VIA_APPLICATION
        .iter()
        .map(|(_, file, entry)| ((*file).to_owned(), *entry))
        .collect();
    assert_eq!(
        calling, listed,
        "application files that call a framework entry and ENTRY_VIA_APPLICATION differ: list the item a presentation names \
         to reach it, or remove the row"
    );
}

/// What a task handler does not name: the framework and the command executors are other ways to run a command than the
/// handler's `command` parameter, which runs it under the id of the task.
const NOT_IN_A_TASK_HANDLER: [&str; 3] = [
    "cqrsx_framework::Cqrsx",
    "cqrsx_core::command::CommandExecutor",
    "cqrsx_core::worker::context::Executors",
];

/// The paths of the production `code` of a file with a `#[task_handler]` that name another way to run a command, as
/// messages for the file `relative`; none for a file without a handler.
fn task_handler_violations(relative: &Path, code: &str) -> Vec<String> {
    let production = without_test_modules(code);
    if !production.contains("#[task_handler") {
        return Vec::new();
    }
    let named: BTreeSet<(usize, String)> = paths(&production)
        .into_iter()
        .filter(|(_, path)| NOT_IN_A_TASK_HANDLER.iter().any(|forbidden| starts_with(path, forbidden)))
        .collect();
    named
        .into_iter()
        .map(|(line, path)| {
            format!(
                "{}:{line}: a task handler's file names `{path}`: a handler runs its command with its `command` parameter",
                relative.display()
            )
        })
        .collect()
}

/// A task handler runs its one command with the `TaskCommand` it is given, whose id is the id of its task, and names no
/// other way to run a command: not the framework, not a command executor, not the executors of the process. The files
/// with a handler are counted, so the rule cannot pass for lack of them.
#[test]
fn a_task_handler_names_no_other_way_to_run_a_command() {
    let mut broken = Vec::new();
    let mut with_handlers = 0;
    for (relative, code) in production_sources() {
        with_handlers += usize::from(without_test_modules(&code).contains("#[task_handler"));
        broken.extend(task_handler_violations(&relative, &code));
    }
    assert!(broken.is_empty(), "task handler rule broken:\n{}", broken.join("\n"));
    assert!(
        with_handlers >= 4,
        "only {with_handlers} files with a task handler: is the rule still looking at them?"
    );
}

/// The task handler rule on examples: each of the three names, in a plain, a grouped and an inline path, in a file with
/// a handler, is refused; the same names in a file without a handler, in a test module, in a comment or a string, and
/// the handler's own `TaskCommand`, are not.
#[test]
fn the_task_handler_rule_refuses_a_handler_that_names_another_way_to_run_a_command() {
    let check = |code: &str| task_handler_violations(Path::new("fan/application/x.rs"), &strip(code));
    let handler = "#[task_handler]\npub async fn h(task: T, command: TaskCommand) -> TaskResult { TaskResult::done() }\n";
    for planted in [
        "use cqrsx_framework::Cqrsx;\n",
        "use cqrsx_framework::{Cqrsx, build::Builder};\n",
        "use cqrsx_core::command::CommandExecutor;\n",
        "use cqrsx_core::command::{CommandError, CommandExecutor};\n",
        "use cqrsx_core::worker::context::Executors;\n",
        "use cqrsx_core::worker::context::{Executors, TaskCommand};\n",
        "fn f(c: &cqrsx_framework::Cqrsx) {}\n",
        "fn f() { cqrsx_core::worker::context::Executors::default(); }\n",
    ] {
        let broken = check(&format!("{planted}{handler}"));
        assert_eq!(broken.len(), 1, "{planted}: {broken:?}");
        assert!(broken[0].contains("a task handler's file names"), "{broken:?}");
    }
    assert_eq!(
        check(&format!("use cqrsx_framework::Cqrsx;\n{handler}")),
        [
            "fan/application/x.rs:1: a task handler's file names `cqrsx_framework::Cqrsx`: a handler runs its command with its \
          `command` parameter"
        ]
    );
    for code in [
        "use cqrsx_framework::Cqrsx;\nuse cqrsx_core::command::CommandExecutor;\nfn f() {}\n",
        &format!("use cqrsx_core::{{command::CommandError, worker::context::{{TaskCommand, TaskContext}}}};\n{handler}"),
        &format!("{handler}#[cfg(test)]\nmod tests {{ use cqrsx_core::worker::context::Executors; }}\n"),
        &format!("// use cqrsx_framework::Cqrsx;\nlet s = \"cqrsx_core::command::CommandExecutor\";\n{handler}"),
    ] {
        assert!(check(code).is_empty(), "{code}: {:?}", check(code));
    }
}

#[test]
fn the_checker_sees_grouped_imports_inline_paths_and_ignores_comments_and_strings() {
    let code = strip(
        "use crate::{application::x, infrastructure::{mongo::Repo as R, self}};\n\
         // use crate::presentation::http;\n\
         let s = \"sqlx::query\"; let r = r#\"mongodb::x\"#; let c = '\"';\n\
         fn f<'a>() { cqrsx_framework::postgres::connect(); }\n\
         #[cfg(test)]\nmod tests { use serde_json::json; }\n",
    );
    let found: Vec<String> = paths(&code).into_iter().map(|(_, p)| p).collect();
    assert!(found.contains(&"crate::application::x".to_owned()), "{found:?}");
    assert!(found.contains(&"crate::infrastructure::mongo::Repo".to_owned()), "{found:?}");
    assert!(found.contains(&"crate::infrastructure".to_owned()), "{found:?}");
    assert!(found.contains(&"cqrsx_framework::postgres::connect".to_owned()), "{found:?}");
    assert!(found.contains(&"serde_json::json".to_owned()), "{found:?}");
    assert!(
        !found
            .iter()
            .any(|p| p.contains("presentation") || p.contains("sqlx") || p.contains("mongodb")),
        "{found:?}"
    );
    let production: Vec<String> = paths(&without_test_modules(&code)).into_iter().map(|(_, p)| p).collect();
    assert!(!production.contains(&"serde_json::json".to_owned()), "{production:?}");
    assert_eq!(
        test_only_children("#[cfg(test)]\nmod test_support;\npub mod x;"),
        ["test_support"]
    );
}

/// G-11 (backlog 05/02; since 05/11 the framework refuses a second registration of an aggregate type, since 05/12 it
/// builds the executors of the process): one command executor per aggregate type and process. The demo builds none of
/// its own: the framework builds one per aggregate type a module registers, and `main.rs` builds the framework once, with
/// every module once. The HTTP commands and the task handlers' commands to one aggregate share it, and with it the
/// locks; a second executor of one type would be another process to them, meeting the first only at the optimistic
/// check.
#[test]
fn the_process_builds_one_command_executor_per_aggregate_type() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&src, &mut files);
    let stripped: Vec<(PathBuf, String)> = files
        .iter()
        .map(|file| {
            let code = fs::read_to_string(file).unwrap_or_else(|e| panic!("{}: {e}", file.display()));
            (file.clone(), strip(&code))
        })
        .collect();
    let test_files = test_files(&src, &stripped);
    let mut built = Vec::new();
    for (file, code) in stripped.iter().filter(|(file, _)| !test_files.contains(file)) {
        let relative = file.strip_prefix(&src).unwrap_or(file).display().to_string();
        let production = without_test_modules(code);
        for executor in ["StoreCommandExecutor", "TestCommandExecutor"] {
            if production.contains(executor) {
                built.push((relative.clone(), executor));
            }
        }
    }
    assert!(
        built.is_empty(),
        "command executors in production code: the framework builds them: {built:?}"
    );
    let main = src.join("main.rs");
    let main = strip(&fs::read_to_string(&main).unwrap_or_else(|e| panic!("{}: {e}", main.display())));
    assert_eq!(
        main.matches("Cqrsx::from_env(").count(),
        1,
        "main.rs builds the framework once"
    );
    for module in ["concert", "fan", "operations"] {
        assert_eq!(
            main.matches(&format!(".module({module}::module)")).count(),
            1,
            "main.rs registers the {module} module once"
        );
    }
}
