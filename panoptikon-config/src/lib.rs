//! Lossless editors for Panoptikon's user-owned configuration files.
//!
//! Typed configuration remains the source of validation and defaults. This
//! crate owns the other half of the problem: applying the typed before/after
//! delta to the concrete file without reserializing unrelated syntax.

use anyhow::{Context as _, Result, bail};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write as _,
    path::{Path, PathBuf},
    str::FromStr as _,
    sync::atomic::{AtomicU64, Ordering},
};
use toml_edit::{
    Array, ArrayOfTables, Decor, DocumentMut, InlineTable, Item, KeyMut, RawString, Table, Value,
};

/// An editable TOML document which retains comments, whitespace, key order,
/// table order, and the spelling of every unchanged value.
#[derive(Debug, Clone)]
pub struct TomlDocument {
    document: DocumentMut,
    // `toml_edit` renders LF regardless of the source's line endings, so a
    // CRLF file would be silently rewritten wholesale on the first save (the
    // callers' `rendered != source` no-op guards would never hold again).
    // Remember the style and re-apply it on render, like `DotenvDocument`.
    crlf: bool,
}

impl TomlDocument {
    pub fn parse(source: &str) -> Result<Self> {
        Ok(Self {
            document: DocumentMut::from_str(source).context("invalid TOML document")?,
            crlf: source.contains("\r\n"),
        })
    }

    pub fn from_serializable<T: Serialize>(value: &T) -> Result<Self> {
        let source = toml::to_string_pretty(value).context("failed to serialize TOML value")?;
        Self::parse(&source)
    }

    /// Apply only fields whose serialized values differ between `before` and
    /// `after`. Defaults absent from the concrete file therefore stay absent.
    pub fn patch_serialized<T: Serialize>(&mut self, before: &T, after: &T) -> Result<()> {
        let before = toml::Value::try_from(before).context("failed to serialize old TOML value")?;
        let after = toml::Value::try_from(after).context("failed to serialize new TOML value")?;
        self.patch_values(&before, &after)
    }

    pub fn patch_values(&mut self, before: &toml::Value, after: &toml::Value) -> Result<()> {
        let before = before
            .as_table()
            .context("old TOML document value is not a table")?;
        let after = after
            .as_table()
            .context("new TOML document value is not a table")?;
        let root = self.document.as_table_mut();
        let mut removed_headers = Vec::new();
        let block = patch_table(root, before, after, root.position(), &mut removed_headers)?;
        // The root has no header: its body starts after its decor prefix.
        append_to_root_prefix(root, &block);
        place_removed_headers(root, removed_headers);
        Ok(())
    }

    /// Rebuilds the root array `key` from its current elements before a typed
    /// patch: element `j` becomes current element `rows[j]`, moved whole with
    /// its comments and the keys a typed value does not know, or `after[j]`
    /// when `rows[j]` is `None`. Elements no row names are removed. A later
    /// `patch_values` whose old array is the current elements arranged the
    /// same way then patches each element in place of its own row.
    pub fn rearrange_root_array(
        &mut self,
        key: &str,
        rows: &[Option<usize>],
        after: &[toml::Value],
    ) -> Result<()> {
        if rows.len() != after.len() {
            bail!(
                "rearranged array `{key}` has {} rows for {} values",
                rows.len(),
                after.len()
            );
        }
        let root = self.document.as_table_mut();
        let len = match root.get(key) {
            Some(Item::Value(Value::Array(array))) => array.len(),
            Some(Item::ArrayOfTables(tables)) => tables.len(),
            Some(_) => bail!("`{key}` is not an array"),
            None => 0,
        };
        let mut named = vec![false; len];
        for &index in rows.iter().flatten() {
            if index >= len || std::mem::replace(&mut named[index], true) {
                bail!("row {index} of `{key}` is missing or named twice");
            }
        }
        let mut removed_headers = Vec::new();
        match root.get_mut(key) {
            Some(Item::Value(Value::Array(array))) => rearrange_values(array, rows, after)?,
            Some(Item::ArrayOfTables(tables)) => {
                rearrange_tables(tables, rows, after, &mut removed_headers)?
            }
            _ if rows.is_empty() => {}
            _ => bail!("`{key}` is missing from the document"),
        }
        place_removed_headers(root, removed_headers);
        Ok(())
    }

    pub fn write_atomic(&self, path: &Path) -> Result<()> {
        atomic_write(path, self.to_string().as_bytes())
    }

    pub fn write_private_atomic(&self, path: &Path) -> Result<()> {
        atomic_write_with_mode(path, self.to_string().as_bytes(), Some(0o600))
    }
}

impl std::fmt::Display for TomlDocument {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.crlf {
            // Normalize before expanding so any `\r\n` toml_edit did carry
            // through (e.g. inside multi-line strings) is not doubled.
            let rendered = self.document.to_string().replace("\r\n", "\n");
            formatter.write_str(&rendered.replace('\n', "\r\n"))
        } else {
            self.document.fmt(formatter)
        }
    }
}

/// Returns the comment blocks of removed keys that had no key-value above them
/// in this body: they belong after the line rendered before the body.
fn patch_table(
    concrete: &mut Table,
    before: &toml::Table,
    after: &toml::Table,
    parent_position: Option<usize>,
    removed_headers: &mut Vec<(usize, String)>,
) -> Result<String> {
    // A block reaches `first` only when no key-value is left above it, so the
    // blocks already there were above it.
    let mut first = String::new();
    for key in before.keys().filter(|key| !after.contains_key(*key)) {
        let Some(index) = concrete.iter().position(|(name, _)| name == key) else {
            continue;
        };
        let (key, item) = concrete.remove_entry(key).expect("the key was found above");
        let block = match &item {
            Item::Value(value) => removed_lines(key.leaf_decor(), value.decor()),
            Item::Table(table) if table.is_dotted() => {
                if let Some(header) = first_visible_header(table) {
                    push_removed_header(removed_headers, header);
                }
                table
                    .get_values()
                    .iter()
                    .filter_map(|(path, value)| {
                        path.last()
                            .map(|key| removed_lines(key.leaf_decor(), value.decor()))
                    })
                    .collect()
            }
            Item::Table(table) => {
                if let Some(header) = first_visible_header(table) {
                    push_removed_header(removed_headers, header);
                }
                continue;
            }
            Item::ArrayOfTables(tables) => {
                if let Some(first) = tables.get(0) {
                    push_removed_header(removed_headers, first);
                }
                continue;
            }
            _ => continue,
        };
        if let Some(block) = append_to_previous_key(concrete, index, block) {
            first.push_str(&block);
        }
    }
    let table_position = concrete.position().or(parent_position);
    for (key, new_value) in after {
        let old_value = before.get(key);
        if old_value == Some(new_value) {
            continue;
        }
        match (concrete.get_key_value_mut(key), old_value, new_value) {
            (
                Some((_, Item::Table(table))),
                Some(toml::Value::Table(old_value)),
                toml::Value::Table(new_value),
            ) if table.is_dotted() => {
                let block =
                    patch_table(table, old_value, new_value, table_position, removed_headers)?;
                let index = concrete.iter().position(|(name, _)| name == key);
                let index = index.expect("the patched key is in the table");
                if let Some(block) = append_to_previous_key(concrete, index, block) {
                    first.push_str(&block);
                }
            }
            (Some((mut key_mut, item)), Some(old_value), _) => patch_item(
                &mut key_mut,
                item,
                old_value,
                new_value,
                table_position,
                removed_headers,
            )?,
            _ => {
                concrete.insert(key, item_from_toml(new_value, table_position)?);
            }
        }
    }
    Ok(first)
}

/// The whole lines above `prefix` and any lines `append_lines` parked in `suffix`.
fn removed_lines(prefix: &Decor, suffix: &Decor) -> String {
    let prefix = prefix.prefix().and_then(RawString::as_str).unwrap_or("");
    let above = &prefix[..prefix.rfind('\n').map_or(0, |end| end + 1)];
    let suffix = suffix.suffix().and_then(RawString::as_str);
    match suffix.unwrap_or("").split_once('\n') {
        Some((_, below)) => format!("{above}{below}\n"),
        None => above.to_owned(),
    }
}

fn append_to_root_prefix(root: &mut Table, block: &str) {
    if block.is_empty() {
        return;
    }
    let prefix = root.decor().prefix().and_then(RawString::as_str);
    let prefix = format!("{}{block}", prefix.unwrap_or(""));
    root.decor_mut().set_prefix(prefix);
}

/// Returns the first rendered header table within `table` (itself if visible,
/// else its lowest-position visible descendant).
fn first_visible_header(table: &Table) -> Option<&Table> {
    if !table.is_dotted() && (!table.is_implicit() || !table.get_values().is_empty()) {
        return Some(table);
    }
    table
        .iter()
        .filter_map(|(_, item)| match item {
            Item::Table(child) => first_visible_header(child),
            Item::ArrayOfTables(children) => children.get(0),
            _ => None,
        })
        .min_by_key(|header| header.position().unwrap_or(usize::MAX))
}

fn push_removed_header(removed_headers: &mut Vec<(usize, String)>, table: &Table) {
    let block = removed_lines(table.decor(), table.decor());
    if !block.is_empty() {
        removed_headers.push((table.position().unwrap_or(0), block));
    }
}

/// Visits every rendered table in document tree order, passing its effective
/// position (inheriting the last explicit position, matching `toml_edit`).
fn visit_tables_mut(
    table: &mut Table,
    is_root: bool,
    is_array: bool,
    last_position: &mut usize,
    visit: &mut impl FnMut(&mut Table, bool, usize),
) {
    if !table.is_dotted() {
        if let Some(pos) = table.position() {
            *last_position = pos;
        }
        if is_root || is_array || !table.is_implicit() || !table.get_values().is_empty() {
            visit(table, is_root, *last_position);
        }
    }
    for (_, item) in table.iter_mut() {
        match item {
            Item::Table(child) => visit_tables_mut(child, false, false, last_position, visit),
            Item::ArrayOfTables(children) => {
                for child in children.iter_mut() {
                    visit_tables_mut(child, false, true, last_position, visit);
                }
            }
            _ => {}
        }
    }
}

/// Places comment blocks from removed headers after the visible table rendered
/// immediately before each header, in ascending position order.
fn place_removed_headers(root: &mut Table, mut removed_headers: Vec<(usize, String)>) {
    removed_headers.sort_by_key(|(position, _)| *position);
    for (target, block) in removed_headers {
        let mut best = (0, 0);
        let mut count = 0;
        visit_tables_mut(root, true, false, &mut 0, &mut |_, _, pos| {
            if pos < target && pos >= best.0 {
                best = (pos, count);
            }
            count += 1;
        });
        let mut count = 0;
        let mut pending = Some(block);
        visit_tables_mut(root, true, false, &mut 0, &mut |table, is_root, _| {
            if count == best.1
                && let Some(text) = pending.take()
                && let Some(rest) = append_to_previous_key(table, usize::MAX, text)
            {
                if is_root {
                    append_to_root_prefix(table, &rest);
                } else {
                    append_lines(table.decor_mut(), &rest);
                }
            }
            count += 1;
        });
    }
}

/// Appends `block` after the last key-value rendered before item `index`,
/// descending into dotted-key tables; gives it back when there is none.
fn append_to_previous_key(table: &mut Table, index: usize, mut block: String) -> Option<String> {
    let items: Vec<_> = table.iter_mut().take(index).collect();
    for (_, item) in items.into_iter().rev() {
        match item {
            Item::Value(value) => {
                append_lines(value.decor_mut(), &block);
                return None;
            }
            Item::Table(table) if table.is_dotted() => {
                block = append_to_previous_key(table, usize::MAX, block)?
            }
            _ => {}
        }
    }
    Some(block)
}

/// Puts the whole lines of `block` after the line that `decor` ends.
fn append_lines(decor: &mut Decor, block: &str) {
    let Some(lines) = block.strip_suffix('\n') else {
        return;
    };
    let suffix = decor.suffix().and_then(RawString::as_str).unwrap_or("");
    let suffix = format!("{suffix}\n{lines}");
    decor.set_suffix(suffix);
}

fn patch_item(
    key: &mut KeyMut<'_>,
    concrete: &mut Item,
    before: &toml::Value,
    after: &toml::Value,
    parent_position: Option<usize>,
    removed_headers: &mut Vec<(usize, String)>,
) -> Result<()> {
    match (concrete, before, after) {
        (Item::Table(table), toml::Value::Table(before), toml::Value::Table(after)) => {
            let block = patch_table(table, before, after, parent_position, removed_headers)?;
            append_lines(table.decor_mut(), &block);
        }
        (
            Item::Value(Value::InlineTable(table)),
            toml::Value::Table(before),
            toml::Value::Table(after),
        ) => patch_inline_table(table, before, after)?,
        (
            Item::Value(Value::Array(array)),
            toml::Value::Array(before),
            toml::Value::Array(after),
        ) => patch_array(array, before, after)?,
        (Item::ArrayOfTables(tables), toml::Value::Array(before), toml::Value::Array(after))
            if before.iter().all(toml::Value::is_table)
                && after.iter().all(toml::Value::is_table) =>
        {
            patch_array_of_tables(tables, before, after, removed_headers)?
        }
        (slot, _, after) => {
            replace_item_preserving_decor(key, slot, item_from_toml(after, parent_position)?)
        }
    }
    Ok(())
}

fn patch_inline_table(
    concrete: &mut InlineTable,
    before: &toml::Table,
    after: &toml::Table,
) -> Result<()> {
    for key in before.keys().filter(|key| !after.contains_key(*key)) {
        concrete.remove(key);
    }
    for (key, new_value) in after {
        let old_value = before.get(key);
        if old_value == Some(new_value) {
            continue;
        }
        match (concrete.get_mut(key), old_value) {
            (Some(value), Some(old_value)) => patch_value(value, old_value, new_value)?,
            _ => {
                concrete.insert(key, value_from_toml(new_value)?);
            }
        }
    }
    Ok(())
}

/// If `after` is a strict ordered subsequence of `before`, returns the indices
/// removed from `before` in ascending order.
fn removed_subsequence_indices(
    before: &[toml::Value],
    after: &[toml::Value],
) -> Option<Vec<usize>> {
    if after.len() >= before.len() {
        return None;
    }
    let mut kept = after.iter().peekable();
    let mut removed = Vec::with_capacity(before.len() - after.len());
    for (index, item) in before.iter().enumerate() {
        if kept.peek() == Some(&item) {
            kept.next();
        } else {
            removed.push(index);
        }
    }
    kept.peek().is_none().then_some(removed)
}

fn patch_array(concrete: &mut Array, before: &[toml::Value], after: &[toml::Value]) -> Result<()> {
    if concrete.len() == before.len()
        && let Some(removed) = removed_subsequence_indices(before, after)
    {
        for index in removed.into_iter().rev() {
            concrete.remove(index);
        }
        return Ok(());
    }
    let shared = before.len().min(after.len()).min(concrete.len());
    for index in 0..shared {
        if before[index] != after[index] {
            patch_value(
                concrete.get_mut(index).expect("shared array index exists"),
                &before[index],
                &after[index],
            )?;
        }
    }
    while concrete.len() > after.len() {
        concrete.remove(concrete.len() - 1);
    }
    for value in after.iter().skip(concrete.len()) {
        concrete.push(value_from_toml(value)?);
    }
    Ok(())
}

fn patch_value(concrete: &mut Value, before: &toml::Value, after: &toml::Value) -> Result<()> {
    match (concrete, before, after) {
        (Value::InlineTable(table), toml::Value::Table(before), toml::Value::Table(after)) => {
            patch_inline_table(table, before, after)
        }
        (Value::Array(array), toml::Value::Array(before), toml::Value::Array(after)) => {
            patch_array(array, before, after)
        }
        (slot, _, after) => {
            let decor = slot.decor().clone();
            *slot = value_from_toml(after)?;
            *slot.decor_mut() = decor;
            Ok(())
        }
    }
}

fn patch_array_of_tables(
    concrete: &mut ArrayOfTables,
    before: &[toml::Value],
    after: &[toml::Value],
    removed_headers: &mut Vec<(usize, String)>,
) -> Result<()> {
    // Capture the array's last position before removals so appended elements
    // stay inside the array under `toml_edit`'s stable position sort.
    let position = concrete
        .iter()
        .filter_map(max_table_position)
        .max()
        .unwrap_or(0);
    if concrete.len() == before.len()
        && let Some(removed) = removed_subsequence_indices(before, after)
    {
        for index in removed.into_iter().rev() {
            if let Some(table) = concrete.get(index) {
                push_removed_header(removed_headers, table);
            }
            concrete.remove(index);
        }
        return Ok(());
    }
    let shared = before.len().min(after.len()).min(concrete.len());
    for index in 0..shared {
        if before[index] != after[index] {
            let table = concrete.get_mut(index).expect("shared table index exists");
            let block = patch_table(
                table,
                before[index].as_table().expect("guarded above"),
                after[index].as_table().expect("guarded above"),
                table.position(),
                removed_headers,
            )?;
            append_lines(table.decor_mut(), &block);
        }
    }
    while concrete.len() > after.len() {
        let last = concrete.len() - 1;
        if let Some(table) = concrete.get(last) {
            push_removed_header(removed_headers, table);
        }
        concrete.remove(last);
    }
    for value in after.iter().skip(concrete.len()) {
        let table = item_from_toml(value, Some(position))?
            .into_table()
            .map_err(|_| anyhow::anyhow!("TOML value is not a table"))?;
        concrete.push(table);
    }
    Ok(())
}

fn rearrange_values(
    concrete: &mut Array,
    rows: &[Option<usize>],
    after: &[toml::Value],
) -> Result<()> {
    let old: Vec<Value> = concrete.iter().cloned().collect();
    // A new element of a one-per-line array starts its own line too.
    let line = old.iter().find_map(|value| {
        let prefix = value.decor().prefix()?.as_str()?;
        prefix
            .rfind('\n')
            .map(|end| format!("\n{}", &prefix[end + 1..]))
    });
    concrete.clear();
    for (row, value) in rows.iter().zip(after) {
        match (row, &line) {
            (Some(index), Some(_)) => concrete.push_formatted(old[*index].clone()),
            // On one line, a moved element takes the spacing of its new place.
            (Some(index), None) => {
                let mut value = old[*index].clone();
                let prefix = value.decor().prefix().and_then(RawString::as_str);
                if prefix.unwrap_or("").trim().is_empty() {
                    let spacing = if concrete.is_empty() { "" } else { " " };
                    value.decor_mut().set_prefix(spacing);
                }
                concrete.push_formatted(value)
            }
            (None, Some(line)) => {
                concrete.push_formatted(value_from_toml(value)?.decorated(line.as_str(), ""))
            }
            (None, None) => concrete.push(value_from_toml(value)?),
        }
    }
    Ok(())
}

/// Tables render in position order, so a moved table takes the positions of
/// the kept tables in its new order; a sub-table keeps following its parent.
/// A new table shares the position of the table rendered before it.
/// Comments parked from removed tables go after the array's last table.
fn rearrange_tables(
    concrete: &mut ArrayOfTables,
    rows: &[Option<usize>],
    after: &[toml::Value],
    removed_headers: &mut Vec<(usize, String)>,
) -> Result<()> {
    let old: Vec<Table> = concrete.iter().cloned().collect();
    let fallback = old.iter().filter_map(max_table_position).max().unwrap_or(0);
    let mut slots: Vec<usize> = rows
        .iter()
        .flatten()
        .flat_map(|&index| table_positions(&old[index]))
        .collect();
    slots.sort_unstable();
    let mut slots = slots.into_iter().peekable();
    let mut removed = Vec::new();
    for (index, table) in old.iter().enumerate() {
        if !rows.contains(&Some(index)) {
            push_removed_header(&mut removed, table);
        }
    }
    concrete.clear();
    let mut last = None;
    for (row, value) in rows.iter().zip(after) {
        let table = match row {
            Some(index) => {
                let mut table = old[*index].clone();
                let mut positions = table_positions(&table);
                positions.sort_unstable();
                let moved: BTreeMap<usize, usize> =
                    positions.into_iter().zip(slots.by_ref()).collect();
                last = moved.values().max().copied().or(last);
                set_table_positions(&mut table, &moved);
                table
            }
            None => {
                let position = last.or(slots.peek().copied()).unwrap_or(fallback);
                last = Some(position);
                item_from_toml(value, Some(position))?
                    .into_table()
                    .map_err(|_| anyhow::anyhow!("TOML value is not a table"))?
            }
        };
        concrete.push(table);
    }
    // Old positions no longer say which table rendered before a removed one:
    // its parked comment goes after the array's last table. A header with only
    // blank lines above it has no comment to keep, and parking those lines
    // would double the blank line before the next table.
    let end = last.map_or(fallback, |position| position + 1);
    removed_headers.extend(
        removed
            .into_iter()
            .filter(|(_, block)| !block.trim().is_empty())
            .map(|(_, block)| (end, block)),
    );
    Ok(())
}

/// The distinct explicit positions of `table` and its descendant tables.
fn table_positions(table: &Table) -> Vec<usize> {
    let mut positions: Vec<usize> = table.position().into_iter().collect();
    for (_, item) in table.iter() {
        match item {
            Item::Table(child) => positions.extend(table_positions(child)),
            Item::ArrayOfTables(children) => {
                positions.extend(children.iter().flat_map(table_positions))
            }
            _ => {}
        }
    }
    positions.sort_unstable();
    positions.dedup();
    positions
}

fn set_table_positions(table: &mut Table, moved: &BTreeMap<usize, usize>) {
    if let Some(position) = table.position().and_then(|position| moved.get(&position)) {
        table.set_position(*position);
    }
    for (_, item) in table.iter_mut() {
        match item {
            Item::Table(child) => set_table_positions(child, moved),
            Item::ArrayOfTables(children) => {
                for child in children.iter_mut() {
                    set_table_positions(child, moved);
                }
            }
            _ => {}
        }
    }
}

fn max_table_position(table: &Table) -> Option<usize> {
    let mut maximum = table.position();
    for (_, item) in table.iter() {
        match item {
            Item::Table(child) => maximum = maximum.max(max_table_position(child)),
            Item::ArrayOfTables(children) => {
                for child in children.iter() {
                    maximum = maximum.max(max_table_position(child));
                }
            }
            _ => {}
        }
    }
    maximum
}

fn replace_item_preserving_decor(key: &mut KeyMut<'_>, slot: &mut Item, mut replacement: Item) {
    match (&*slot, &mut replacement) {
        (Item::Value(old), Item::Value(new)) => *new.decor_mut() = old.decor().clone(),
        (Item::Table(old), Item::Table(new)) => *new.decor_mut() = old.decor().clone(),
        (Item::Value(old), item) => {
            let first = match item {
                Item::Table(table) => Some(table),
                Item::ArrayOfTables(tables) => tables.get_mut(0),
                _ => None,
            };
            if let Some(header) = first {
                header
                    .decor_mut()
                    .set_prefix(removed_lines(key.leaf_decor(), old.decor()));
                key.leaf_decor_mut().clear();
            }
        }
        _ => {}
    }
    *slot = replacement;
}

fn item_from_toml(value: &toml::Value, position: Option<usize>) -> Result<Item> {
    use toml_edit::visit_mut::{self, VisitMut};

    // Positions from the standalone wrapper would attach nested headers to
    // the wrong element of an array of tables. Keep the whole subtree together.
    struct Position(usize);
    impl VisitMut for Position {
        fn visit_table_mut(&mut self, table: &mut Table) {
            table.set_position(self.0);
            visit_mut::visit_table_mut(self, table);
        }
    }

    const WRAPPER: &str = "__panoptikon_edit_value";
    let mut wrapper = toml::Table::new();
    wrapper.insert(WRAPPER.to_owned(), value.clone());
    let source = toml::to_string(&wrapper).context("failed to render TOML patch value")?;
    let mut document =
        DocumentMut::from_str(&source).context("failed to parse TOML patch value")?;
    let mut item = document
        .as_table_mut()
        .remove(WRAPPER)
        .context("serialized TOML patch value disappeared")?;
    if let Some(position) = position {
        Position(position).visit_item_mut(&mut item);
    }
    Ok(item)
}

fn value_from_toml(value: &toml::Value) -> Result<Value> {
    item_from_toml(value, None)?
        .into_value()
        .map_err(|_| anyhow::anyhow!("TOML table cannot be embedded as a value"))
}

/// A whole-value environment reference such as `${PORT:-6342}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvBinding<'a> {
    pub variable: &'a str,
    pub fallback: Option<&'a str>,
    pub fallback_on_empty: bool,
}

/// Recognize only a single whole-value template. Embedded templates are
/// deliberately not editable as one environment-backed setting.
pub fn whole_value_env_binding(value: &str) -> Option<EnvBinding<'_>> {
    let body = value.strip_prefix("${")?.strip_suffix('}')?;
    let split = body.find([':', '-']);
    let (variable, fallback, fallback_on_empty) = match split {
        None => (body, None, false),
        Some(index) if body[index..].starts_with(":-") => {
            (&body[..index], Some(&body[index + 2..]), true)
        }
        Some(index) if body[index..].starts_with('-') => {
            (&body[..index], Some(&body[index + 1..]), false)
        }
        _ => return None,
    };
    is_env_name(variable).then_some(EnvBinding {
        variable,
        fallback,
        fallback_on_empty,
    })
}

fn is_env_name(value: &str) -> bool {
    let mut chars = value.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|character| character.is_ascii_alphanumeric() || character == '_')
}

/// Comment- and order-preserving `.env` editor used by every managed
/// environment-backed configuration surface.
#[derive(Debug, Clone)]
pub struct DotenvDocument {
    lines: Vec<String>,
    newline: &'static str,
    trailing_newline: bool,
}

impl DotenvDocument {
    pub fn parse(source: &str) -> Self {
        let newline = if source.contains("\r\n") {
            "\r\n"
        } else {
            "\n"
        };
        let trailing_newline = source.ends_with('\n');
        let normalized = source.replace("\r\n", "\n");
        let lines = if normalized.is_empty() {
            Vec::new()
        } else {
            normalized
                .strip_suffix('\n')
                .unwrap_or(&normalized)
                .split('\n')
                .map(str::to_owned)
                .collect()
        };
        Self {
            lines,
            newline,
            trailing_newline,
        }
    }

    pub fn load(path: &Path) -> Result<Self> {
        match fs::read_to_string(path) {
            Ok(source) => Ok(Self::parse(&source)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::parse("")),
            Err(error) => {
                Err(error).with_context(|| format!("failed to read '{}'", path.display()))
            }
        }
    }

    pub fn apply(&mut self, values: &BTreeMap<String, String>, remove: &BTreeSet<String>) {
        let mut written = BTreeSet::new();
        self.lines.retain_mut(|line| {
            let Some(assignment) = dotenv_assignment(line) else {
                return true;
            };
            if remove.contains(assignment.key) {
                return false;
            }
            let Some(value) = values.get(assignment.key) else {
                return true;
            };
            if !written.insert(assignment.key.to_owned()) {
                return false;
            }
            let mut replacement = String::with_capacity(line.len() + value.len());
            replacement.push_str(&line[..=assignment.equals]);
            replacement.push_str(&encode_dotenv_value(value));
            replacement.push_str(assignment.comment_suffix);
            *line = replacement;
            true
        });
        for (key, value) in values {
            if !remove.contains(key) && written.insert(key.clone()) {
                self.lines
                    .push(format!("{key}={}", encode_dotenv_value(value)));
            }
        }
        if !self.lines.is_empty() {
            self.trailing_newline = true;
        }
    }

    pub fn write_private_atomic(&self, path: &Path) -> Result<()> {
        atomic_write_with_mode(path, self.to_string().as_bytes(), Some(0o600))
    }
}

impl std::fmt::Display for DotenvDocument {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.lines.join(self.newline))?;
        if self.trailing_newline && !self.lines.is_empty() {
            formatter.write_str(self.newline)?;
        }
        Ok(())
    }
}

struct DotenvAssignment<'a> {
    key: &'a str,
    equals: usize,
    comment_suffix: &'a str,
}

fn dotenv_assignment(line: &str) -> Option<DotenvAssignment<'_>> {
    let equals = line.find('=')?;
    let prefix = line[..equals].trim_start();
    let prefix = prefix
        .strip_prefix("export ")
        .unwrap_or(prefix)
        .trim_start();
    let key = prefix.trim_end();
    if !is_env_name(key) {
        return None;
    }
    let value = &line[equals + 1..];
    let comment = dotenv_comment_start(value).unwrap_or(value.len());
    let whitespace = value[..comment]
        .char_indices()
        .rev()
        .take_while(|(_, character)| character.is_whitespace())
        .last()
        .map(|(index, _)| index)
        .unwrap_or(comment);
    Some(DotenvAssignment {
        key,
        equals,
        comment_suffix: &value[whitespace..],
    })
}

fn dotenv_comment_start(value: &str) -> Option<usize> {
    let mut quote = None;
    let mut escaped = false;
    for (index, character) in value.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if character == '\\' && quote == Some('"') {
            escaped = true;
            continue;
        }
        if matches!(character, '\'' | '"') {
            if quote == Some(character) {
                quote = None;
            } else if quote.is_none() {
                quote = Some(character);
            }
            continue;
        }
        if character == '#'
            && quote.is_none()
            && value[..index]
                .chars()
                .next_back()
                .is_some_and(char::is_whitespace)
        {
            return Some(index);
        }
    }
    None
}

fn encode_dotenv_value(value: &str) -> String {
    format!(
        "\"{}\"",
        value
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\n', "\\n")
            .replace('\r', "\\r")
    )
}

/// Parsed `.env` content: assignments in file order plus diagnostics for the
/// lines that could not be parsed. Parsing never fails as a whole — a
/// malformed line is skipped and reported, so it cannot take every other
/// value in the file down with it.
#[derive(Debug, Clone)]
pub struct DotenvParse {
    /// `(key, value)` in file order; collect into a map for last-wins.
    pub values: Vec<(String, String)>,
    /// One message per skipped line, naming the line number and reason but
    /// never echoing the line's text (values may hold secrets).
    pub diagnostics: Vec<String>,
}

/// Parse `.env` text with shell/docker-compose-style literal semantics:
///
/// - Unquoted values are literal — no escape processing, so Windows paths
///   like `DIRS=C:\msys64\mingw64\bin` parse as written. An inline comment
///   starts at a `#` preceded by whitespace; quote the value to keep ` #`.
/// - `'single-quoted'` values are fully literal.
/// - `"double-quoted"` values decode `\\`, `\"`, `\'`, `\$`, `\n`, `\r` and
///   `\t`; an unrecognized escape is kept literally instead of rejected.
/// - `export KEY=value`, whitespace around `=`, blank lines, `#` comments,
///   and a leading UTF-8 BOM are accepted; later duplicate keys win.
/// - No `$VAR` interpolation: values are always literal. Templating belongs
///   to the TOML config layer (`${VAR}` placeholders), not the file itself.
pub fn parse_dotenv(source: &str) -> DotenvParse {
    let source = source.strip_prefix('\u{feff}').unwrap_or(source);
    let mut values = Vec::new();
    let mut diagnostics = Vec::new();
    for (index, line) in source.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let number = index + 1;
        let Some(equals) = line.find('=') else {
            diagnostics.push(format!(
                "line {number}: not a KEY=value assignment (line skipped)"
            ));
            continue;
        };
        let mut key = line[..equals].trim_end();
        if let Some(exported) = key.strip_prefix("export ") {
            key = exported.trim_start();
        }
        if !is_env_name(key) {
            diagnostics.push(format!(
                "line {number}: invalid variable name before '=' (line skipped)"
            ));
            continue;
        }
        match parse_dotenv_value(line[equals + 1..].trim_start()) {
            Ok(value) => values.push((key.to_owned(), value)),
            Err(reason) => {
                diagnostics.push(format!("line {number} ({key}): {reason} (line skipped)"));
            }
        }
    }
    DotenvParse {
        values,
        diagnostics,
    }
}

fn parse_dotenv_value(text: &str) -> Result<String, String> {
    let mut characters = text.char_indices();
    let Some((_, quote @ ('\'' | '"'))) = characters.next() else {
        // Unquoted: literal up to an inline comment (`#` after whitespace).
        let mut end = text.len();
        let mut after_whitespace = false;
        for (index, character) in text.char_indices() {
            if character == '#' && after_whitespace {
                end = index;
                break;
            }
            after_whitespace = character.is_whitespace();
        }
        return Ok(text[..end].trim_end().to_owned());
    };
    let mut output = String::new();
    let mut escaped = false;
    for (index, character) in characters {
        if escaped {
            escaped = false;
            match character {
                '\\' | '"' | '\'' | '$' => output.push(character),
                'n' => output.push('\n'),
                'r' => output.push('\r'),
                't' => output.push('\t'),
                // An unknown escape stays literal rather than rejecting the
                // line: erroring on `\m` in a Windows path is exactly the
                // trap this parser exists to remove.
                other => {
                    output.push('\\');
                    output.push(other);
                }
            }
        } else if quote == '"' && character == '\\' {
            escaped = true;
        } else if character == quote {
            let tail = text[index + 1..].trim_start();
            if tail.is_empty() || tail.starts_with('#') {
                return Ok(output);
            }
            return Err("unexpected text after the closing quote".into());
        } else {
            output.push(character);
        }
    }
    Err("unterminated quoted value".into())
}

pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    atomic_write_with_mode(path, bytes, None)
}

pub fn atomic_write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    atomic_write_with_mode(path, bytes, Some(0o600))
}

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn atomic_write_with_mode(path: &Path, bytes: &[u8], unix_mode: Option<u32>) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).with_context(|| {
        format!(
            "failed to create configuration directory '{}'",
            parent.display()
        )
    })?;
    let (temp, mut file) = create_temp(path)?;
    let result = (|| -> Result<()> {
        file.write_all(bytes)
            .with_context(|| format!("failed to write temporary file '{}'", temp.display()))?;
        file.sync_all()
            .with_context(|| format!("failed to flush temporary file '{}'", temp.display()))?;
        drop(file);

        if let Ok(metadata) = fs::metadata(path) {
            fs::set_permissions(&temp, metadata.permissions())?;
        } else if let Some(mode) = unix_mode {
            set_unix_mode(&temp, mode)?;
        }
        replace_file(&temp, path)?;
        sync_parent(parent)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

fn create_temp(path: &Path) -> Result<(PathBuf, fs::File)> {
    for _ in 0..100 {
        let temp = unique_temp_path(path);
        match OpenOptions::new().write(true).create_new(true).open(&temp) {
            Ok(file) => return Ok((temp, file)),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("failed to create temporary file '{}'", temp.display())
                });
            }
        }
    }
    bail!(
        "failed to allocate a temporary file beside '{}' after 100 attempts",
        path.display()
    )
}

fn unique_temp_path(path: &Path) -> PathBuf {
    let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    path.with_file_name(format!(".{name}.{}.{}.tmp", std::process::id(), sequence))
}

#[cfg(unix)]
fn set_unix_mode(path: &Path, mode: u32) -> Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    Ok(())
}

#[cfg(not(unix))]
fn set_unix_mode(_path: &Path, _mode: u32) -> Result<()> {
    Ok(())
}

#[cfg(not(windows))]
fn replace_file(temp: &Path, target: &Path) -> Result<()> {
    fs::rename(temp, target)
        .with_context(|| format!("failed to commit configuration '{}'", target.display()))
}

#[cfg(windows)]
fn replace_file(temp: &Path, target: &Path) -> Result<()> {
    use std::os::windows::ffi::OsStrExt as _;
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };
    let temp: Vec<u16> = temp.as_os_str().encode_wide().chain(Some(0)).collect();
    let target: Vec<u16> = target.as_os_str().encode_wide().chain(Some(0)).collect();
    // Antivirus and search indexers briefly hold freshly written files open
    // without delete sharing, making the rename fail with ERROR_ACCESS_DENIED
    // (5) or ERROR_SHARING_VIOLATION (32). Retry those for a bounded ~1.5s.
    let mut delay = std::time::Duration::from_millis(10);
    for attempt in 0..10 {
        let succeeded = unsafe {
            MoveFileExW(
                temp.as_ptr(),
                target.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if succeeded != 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if attempt == 9 || !matches!(error.raw_os_error(), Some(5) | Some(32)) {
            bail!(
                "failed to commit configuration '{}': {}",
                PathBuf::from(String::from_utf16_lossy(&target[..target.len() - 1])).display(),
                error
            );
        }
        std::thread::sleep(delay);
        delay = (delay * 2).min(std::time::Duration::from_millis(250));
    }
    unreachable!("the final rename attempt either returned or bailed")
}

#[cfg(unix)]
fn sync_parent(parent: &Path) -> Result<()> {
    fs::File::open(parent)?.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn sync_parent(_parent: &Path) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;

    #[derive(Serialize)]
    struct Example {
        server: Server,
        #[serde(default)]
        absent_default: bool,
    }

    #[derive(Serialize)]
    struct Server {
        host: String,
        port: u16,
    }

    #[test]
    fn typed_patch_preserves_comments_order_and_absent_defaults() {
        let source = concat!(
            "# heading\n",
            "future = 42\n\n",
            "[server]\n",
            "host = '127.0.0.1' # keep this spelling\n",
            "# port explanation\n",
            "port = 6342 # keep inline\n",
        );
        let before = Example {
            server: Server {
                host: "127.0.0.1".into(),
                port: 6342,
            },
            absent_default: false,
        };
        let after = Example {
            server: Server {
                host: "127.0.0.1".into(),
                port: 7777,
            },
            absent_default: false,
        };
        let mut document = TomlDocument::parse(source).unwrap();
        document.patch_serialized(&before, &after).unwrap();
        assert_eq!(
            document.to_string(),
            source.replace("port = 6342", "port = 7777")
        );
        assert!(!document.to_string().contains("absent_default"));
    }

    /// Resetting a key to its default removes only its line: the comment block
    /// above it stays where it was, before the comments of whatever follows.
    #[test]
    fn removing_a_key_keeps_the_comment_block_above_it() {
        let dotted = "[vram]\ntop = 1\n# a note\ngpu.CPU.a = 1\n# b note\ngpu.CPU.b = 2\n# k\n# k2\nkeep = 1\n# n\n[next]\n";
        let cases: [(&str, &[&str]); 22] = [
            // Next key in the same table.
            (
                "[vram]\n# margin note\nmargin = 0.10\n# cap note\ncap_fraction = 0.90\n",
                &["margin = 0.10\n"],
            ),
            // Last key of its table, before the next table header (the
            // implicit `vram.gpu` renders nothing).
            (
                "[vram]\nkeep = 1\n\n# margin note\n\nmargin = 0.10 # inline\n# cap_fraction = 0.90\n\n\
                 # overrides\n[vram.gpu.CPU]\nmargin = 0.25\n",
                &["margin = 0.10 # inline\n"],
            ),
            // Last key of the document.
            (
                "[vram]\n# margin note\nmargin = 0.10\n# cap_fraction = 0.90\n",
                &["margin = 0.10\n"],
            ),
            // A root key.
            (
                "# top\n\n# margin note\nmargin = 0.10\n\n[vram]\nkeep = 1\n",
                &["margin = 0.10\n"],
            ),
            // Two adjacent keys, the second one last in its table; a key with no comment removed with the next one.
            (
                "[vram]\n  # m\n  margin = 0.10\n  # c\n  cap_fraction = 0.90\n  # k\n[next]\n  n = 1\n  # x\n  keep = 1\n[after]\n",
                &[
                    "  margin = 0.10\n",
                    "  cap_fraction = 0.90\n",
                    "  n = 1\n",
                    "  keep = 1\n",
                ],
            ),
            // Keys of a dotted-key table, which renders in its parent's body.
            (dotted, &["gpu.CPU.a = 1\n"]),
            (dotted, &["gpu.CPU.b = 2\n"]),
            (dotted, &["gpu.CPU.b = 2\n", "keep = 1\n"]),
            // The whole dotted-key table.
            (dotted, &["gpu.CPU.a = 1\n", "gpu.CPU.b = 2\n"]),
            // A header table inside a dotted-key table.
            (
                "[f]\napple.color = 1\n# m\nm = 1\n[f.apple.texture]\ns = 1\n",
                &["m = 1\n"],
            ),
            // Last key of an array-of-tables element.
            ("[[p]]\nn = 1 # n\n# x\nx = 1\n[[p]]\nn = 2\n", &["x = 1\n"]),
            // Its first two keys.
            ("[[p]]\n# a\na = 1\n# b\nb = 1\n", &["a = 1\n", "b = 1\n"]),
            // A whole [table]: its keys' comments go with it.
            (
                "[a]\nx = 1\n[t]\n# n note\nn = 1\n[z]\nq = 1\n",
                &["[t]\n# n note\nn = 1\n"],
            ),
            // The next line is a dotted key.
            (
                "[vram]\n# a note\na = 1\n# g note\ngpu.x = 1\ngpu.y = 2\n",
                &["a = 1\n", "gpu.x = 1\n"],
            ),
            // A removed header table keeps the lines above it under the preceding sibling.
            (
                "[a]\nx = 1\n[a.s]\nk = 1\n# s examples\n[a.t]\nq = 1\n",
                &["[a.t]\nq = 1\n"],
            ),
            // An out-of-order removed header table keeps its lines under the preceding table.
            (
                "[a]\nx = 1\n[b]\ny = 1\n# b examples\n[a.t]\nq = 1\n",
                &["[a.t]\nq = 1\n"],
            ),
            // A removed array-of-tables element keeps the lines above its header.
            (
                "[[p]]\nn = 1\n# el2\n[[p]]\n# a\na = 1\n[z]\nq = 1\n",
                &["[[p]]\n# a\na = 1\n"],
            ),
            // Removing a middle array-of-tables element matches by value and keeps surrounding comments.
            (
                "[[p]]\nn = 1\n# el2\n[[p]]\nn = 2\n# el3\n[[p]]\nn = 3\n",
                &["[[p]]\nn = 2\n"],
            ),
            // Removing a whole array of tables keeps the lines above its first header.
            (
                "[a]\nx = 1\n# a examples\n[[p]]\nn = 1\n",
                &["[[p]]\nn = 1\n"],
            ),
            // Multiple removed headers preserve their comment order.
            (
                "[a]\nx = 1\n# b\n[b]\ny = 1\n# c\n[c]\nz = 1\n",
                &["[b]\ny = 1\n", "[c]\nz = 1\n"],
            ),
            // Removing an implicit parent table keeps the lines above its first visible header.
            (
                "[vram]\nkeep = 1\n# gpu examples\n[vram.gpu.CPU]\nmargin = 0.25\n",
                &["[vram.gpu.CPU]\nmargin = 0.25\n"],
            ),
            // Removing a middle array element matches by value and keeps the next element's comment.
            (
                "items = [\n  # one\n  \"a\",\n  # two\n  \"b\",\n  # three\n  \"c\",\n]\n",
                &["  # two\n  \"b\",\n"],
            ),
        ];
        for (source, removed) in cases {
            let expected = removed
                .iter()
                .fold(source.to_owned(), |text, line| text.replace(line, ""));
            let mut document = TomlDocument::parse(source).unwrap();
            document
                .patch_values(
                    &toml::from_str(source).unwrap(),
                    &toml::from_str(&expected).unwrap(),
                )
                .unwrap();
            assert_eq!(document.to_string(), expected, "source:\n{source}");
        }
        // A table added in the same save renders after the kept block.
        let mut document = TomlDocument::parse("[a]\nx = 1\n# m\nm = 1\n").unwrap();
        let before = toml::from_str("[a]\nx = 1\nm = 1\n").unwrap();
        let after = toml::from_str("[a]\nx = 1\n[a.new]\nk = 1\n").unwrap();
        document.patch_values(&before, &after).unwrap();
        assert_eq!(document.to_string(), "[a]\nx = 1\n# m\n[a.new]\nk = 1\n");
    }

    #[test]
    fn added_children_belong_to_the_edited_policy() {
        let source =
            "[settings]\nx=1\n[[policies]]\nname='one'\n[[policies]]\nname='two'\n[logging]\n";
        let before: toml::Value = toml::from_str(source).unwrap();
        let mut after = before.clone();
        let rule = toml::from_str("allowed=true\n[client]\nfoo=1\n").unwrap();
        after["policies"][1]
            .as_table_mut()
            .unwrap()
            .insert("rule".into(), rule);
        let mut document = TomlDocument::parse(source).unwrap();
        document.patch_values(&before, &after).unwrap();
        assert_eq!(
            toml::from_str::<toml::Value>(&document.to_string()).unwrap(),
            after
        );
    }

    #[test]
    fn appended_array_of_tables_stays_before_following_table_in_desktop_toml() {
        let source = include_str!("../../config/server/desktop.toml");
        let before: toml::Value = toml::from_str(source).unwrap();
        let mut after = before.clone();
        let mut lan_policy = before["policies"][0].clone();
        lan_policy["name"] = toml::Value::String("lan".into());
        after["policies"].as_array_mut().unwrap().push(lan_policy);

        let mut document = TomlDocument::parse(source).unwrap();
        document.patch_values(&before, &after).unwrap();
        let rendered = document.to_string();

        let reparsed: toml::Value = toml::from_str(&rendered).unwrap();
        assert_eq!(reparsed, after);

        let (_, after_last_policy) = rendered
            .rsplit_once("\n[policies.")
            .expect("expected policy sub-table header");
        let (between, after_logging) = after_last_policy
            .split_once("\n[logging]\n")
            .expect("expected [logging] after the last [policies.*] header");
        assert!(
            !between.contains("\n["),
            "unexpected header between last [policies.*] and [logging]:\n{between}"
        );
        assert!(
            after_logging.contains("# level = \"info\""),
            "expected # level = \"info\" under [logging]:\n{after_logging}"
        );

        let uncommented = rendered.replace("# level = \"info\"", "level = \"debug\"");
        let parsed_uncommented: toml::Value = toml::from_str(&uncommented).unwrap();
        assert_eq!(
            parsed_uncommented["logging"].get("level"),
            Some(&toml::Value::String("debug".into()))
        );
    }

    #[test]
    fn rearranged_rows_move_whole_and_new_rows_take_their_place() {
        // One per line: moved rows keep their comments, a new row starts its own line.
        let source =
            "rows = [\n  # a\n  { id = 'a', x = 1 },\n  { id = 'b' },\n  { id = 'c' },\n]\n";
        let mut document = TomlDocument::parse(source).unwrap();
        let new: toml::Value = toml::from_str("id = 'n'").unwrap();
        let after = [toml::Value::Integer(0), new, toml::Value::Integer(0)];
        document
            .rearrange_root_array("rows", &[Some(2), None, Some(0)], &after)
            .unwrap();
        assert_eq!(
            document.to_string(),
            "rows = [\n  { id = 'c' },\n  { id = \"n\" },\n  # a\n  { id = 'a', x = 1 },\n]\n"
        );

        // Tables: a moved row keeps its sub-table, a removed row's header
        // comment is parked, and the following table stays after the array.
        let source = concat!(
            "[[rows]]\nid = 'a'\n[rows.sub]\nwhen = 2026-12-01\n",
            "# b\n[[rows]]\nid = 'b'\n",
            "# c\n[[rows]]\nid = 'c'\n",
            "[next]\nk = 1\n",
        );
        let mut document = TomlDocument::parse(source).unwrap();
        let new: toml::Value = toml::from_str("id = 'n'").unwrap();
        let after = [new, toml::Value::Integer(0), toml::Value::Integer(0)];
        document
            .rearrange_root_array("rows", &[None, Some(2), Some(0)], &after)
            .unwrap();
        let rendered = document.to_string();
        assert_eq!(
            rendered,
            concat!(
                "[[rows]]\nid = \"n\"\n",
                "# c\n[[rows]]\nid = 'c'\n",
                "[[rows]]\nid = 'a'\n[rows.sub]\nwhen = 2026-12-01\n",
                "# b\n",
                "[next]\nk = 1\n",
            )
        );
        let reparsed: toml::Value = toml::from_str(&rendered).unwrap();
        let ids: Vec<_> = reparsed["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["n", "c", "a"]);
        assert!(reparsed["rows"][2].get("sub").is_some());

        // A removed table with only a blank line above it parks nothing.
        let source = "[[rows]]\nid = 'a'\n\n[[rows]]\nid = 'b'\n\n[next]\nk = 1\n";
        let mut document = TomlDocument::parse(source).unwrap();
        document
            .rearrange_root_array("rows", &[Some(0)], &[toml::Value::Integer(0)])
            .unwrap();
        assert_eq!(
            document.to_string(),
            "[[rows]]\nid = 'a'\n\n[next]\nk = 1\n"
        );

        let mut document = TomlDocument::parse("rows = [1, 2, 3] # kept\n").unwrap();
        let after = [toml::Value::Integer(3), toml::Value::Integer(1)];
        document
            .rearrange_root_array("rows", &[Some(2), Some(0)], &after)
            .unwrap();
        assert_eq!(document.to_string(), "rows = [3, 1] # kept\n");

        let mut document = TomlDocument::parse("rows = [1, 2]\n").unwrap();
        let after = [toml::Value::Integer(0), toml::Value::Integer(0)];
        assert!(
            document
                .rearrange_root_array("rows", &[Some(0), Some(0)], &after)
                .is_err()
        );
        assert!(
            document
                .rearrange_root_array("rows", &[Some(2), None], &after)
                .is_err()
        );
        assert!(
            document
                .rearrange_root_array("rows", &[Some(0)], &after)
                .is_err()
        );
        assert_eq!(document.to_string(), "rows = [1, 2]\n");
    }

    #[test]
    fn parked_comments_survive_header_removal_and_value_to_table_replacement() {
        // Save 1 resets `m`, parking `# m` on `[t]`; Save 2 removes `[t]`.
        let mut document = TomlDocument::parse("[a]\nv = 0\n[t]\n# m\nm = 1\n").unwrap();
        let step0: toml::Value = toml::from_str("[a]\nv = 0\n[t]\nm = 1\n").unwrap();
        let step1: toml::Value = toml::from_str("[a]\nv = 0\n[t]\n").unwrap();
        let step2: toml::Value = toml::from_str("[a]\nv = 0\n").unwrap();
        document.patch_values(&step0, &step1).unwrap();
        document.patch_values(&step1, &step2).unwrap();
        assert_eq!(document.to_string(), "[a]\nv = 0\n# m\n");

        // Save 1 resets `m`, parking `# m` on `x`; Save 2 turns `x` into a table.
        let mut document = TomlDocument::parse("[a]\nx = 1\n# m\nm = 1\n").unwrap();
        let step0: toml::Value = toml::from_str("[a]\nx = 1\nm = 1\n").unwrap();
        let step1: toml::Value = toml::from_str("[a]\nx = 1\n").unwrap();
        let step2: toml::Value = toml::from_str("[a]\n[a.x]\ny = 1\n").unwrap();
        document.patch_values(&step0, &step1).unwrap();
        document.patch_values(&step1, &step2).unwrap();
        let rendered = document.to_string();
        assert_eq!(rendered, "[a]\n# m\n[a.x]\ny = 1\n");
        let reparsed: toml::Value = toml::from_str(&rendered).unwrap();
        assert_eq!(reparsed, step2);

        // Value-to-table inside a non-first table keeps the new header under its parent.
        let mut document = TomlDocument::parse("[z]\nk = 1\n[a]\n# x\nx = 1\n").unwrap();
        let before: toml::Value = toml::from_str("[z]\nk = 1\n[a]\nx = 1\n").unwrap();
        let after: toml::Value = toml::from_str("[z]\nk = 1\n[a]\n[a.x]\ny = 1\n").unwrap();
        document.patch_values(&before, &after).unwrap();
        let rendered = document.to_string();
        assert_eq!(rendered, "[z]\nk = 1\n[a]\n# x\n[a.x]\ny = 1\n");
        assert_eq!(toml::from_str::<toml::Value>(&rendered).unwrap(), after);

        // Value-to-array-of-tables also moves the key's comment onto the new header.
        let mut document = TomlDocument::parse("[a]\n# x\nx = 1\n").unwrap();
        let before: toml::Value = toml::from_str("[a]\nx = 1\n").unwrap();
        let after: toml::Value = toml::from_str("[a]\n[[a.x]]\ny = 1\n").unwrap();
        document.patch_values(&before, &after).unwrap();
        let rendered = document.to_string();
        assert_eq!(rendered, "[a]\n# x\n[[a.x]]\ny = 1\n");
        assert_eq!(toml::from_str::<toml::Value>(&rendered).unwrap(), after);
    }

    /// A CRLF source (a Windows-authored or autocrlf-checked-out file) must
    /// render back as CRLF, edited and unedited alike — otherwise the callers'
    /// `rendered != source` no-op guards trip on every save and rewrite the
    /// whole user-owned file to LF.
    #[test]
    fn toml_render_preserves_the_source_line_ending_style() {
        let crlf = "# heading\r\n[server]\r\nport = 6342\r\n";
        let document = TomlDocument::parse(crlf).unwrap();
        assert_eq!(document.to_string(), crlf);

        let mut document = TomlDocument::parse(crlf).unwrap();
        document
            .patch_values(
                &toml::from_str("[server]\nport = 6342").unwrap(),
                &toml::from_str("[server]\nport = 7777").unwrap(),
            )
            .unwrap();
        assert_eq!(document.to_string(), crlf.replace("6342", "7777"));

        let lf = "# heading\n[server]\nport = 6342\n";
        assert_eq!(TomlDocument::parse(lf).unwrap().to_string(), lf);
    }

    #[test]
    fn whole_value_binding_does_not_claim_embedded_templates() {
        assert_eq!(
            whole_value_env_binding("${PORT:-6342}"),
            Some(EnvBinding {
                variable: "PORT",
                fallback: Some("6342"),
                fallback_on_empty: true,
            })
        );
        assert_eq!(whole_value_env_binding("prefix-${PORT}"), None);
        assert_eq!(whole_value_env_binding("${9BAD}"), None);
    }

    #[test]
    fn dotenv_patch_preserves_comments_order_and_newlines() {
        let mut document = DotenvDocument::parse(
            "# keys\r\nexport TOKEN = old  # account key\r\nOTHER='same'\r\nTOKEN=duplicate\r\n",
        );
        document.apply(
            &BTreeMap::from([
                ("ADDED".into(), "new".into()),
                ("TOKEN".into(), "a\"b".into()),
            ]),
            &BTreeSet::new(),
        );
        assert_eq!(
            document.to_string(),
            "# keys\r\nexport TOKEN =\"a\\\"b\"  # account key\r\nOTHER='same'\r\nADDED=\"new\"\r\n"
        );
    }

    #[test]
    fn atomic_write_replaces_existing_file() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("config.toml");
        fs::write(&path, "old").unwrap();
        atomic_write(&path, b"new").unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "new");
    }

    /// The regression this parser exists for: an unquoted Windows path is
    /// literal — dotenvy treated `\m` as an invalid escape and rejected the
    /// whole file.
    #[test]
    fn dotenv_parse_keeps_unquoted_windows_paths_literal() {
        let parsed = parse_dotenv("WEASYPRINT_DLL_DIRECTORIES=C:\\msys64\\mingw64\\bin\n");
        assert_eq!(parsed.diagnostics, Vec::<String>::new());
        assert_eq!(
            parsed.values,
            vec![(
                "WEASYPRINT_DLL_DIRECTORIES".into(),
                "C:\\msys64\\mingw64\\bin".into()
            )]
        );
    }

    /// Quoting forms: single quotes are fully literal, double quotes decode
    /// the writer's escapes, and an unknown double-quote escape stays
    /// literal instead of rejecting the line.
    #[test]
    fn dotenv_parse_quoting_forms() {
        let parsed = parse_dotenv(concat!(
            "SINGLE='C:\\msys64\\mingw64\\bin'\n",
            "DOUBLE=\"a\\\\b \\\"q\\\" \\n\\r\\t\\$\"\n",
            "UNKNOWN_ESCAPE=\"C:\\msys64\"\n",
        ));
        assert_eq!(parsed.diagnostics, Vec::<String>::new());
        assert_eq!(
            parsed.values,
            vec![
                ("SINGLE".into(), "C:\\msys64\\mingw64\\bin".into()),
                ("DOUBLE".into(), "a\\b \"q\" \n\r\t$".into()),
                ("UNKNOWN_ESCAPE".into(), "C:\\msys64".into()),
            ]
        );
    }

    /// Everything `encode_dotenv_value` can emit parses back to the original
    /// value (the Desktop settings writer and the readers share the format).
    #[test]
    fn dotenv_parse_round_trips_writer_encoding() {
        for value in [
            "C:\\msys64\\mingw64\\bin",
            "with \"quotes\" and 'single'",
            "line\nbreak\rreturn",
            "trailing backslash \\",
            "",
            "  spaced  ",
            "hash # inside",
        ] {
            let line = format!("KEY={}", encode_dotenv_value(value));
            let parsed = parse_dotenv(&line);
            assert_eq!(parsed.diagnostics, Vec::<String>::new(), "{line}");
            assert_eq!(parsed.values, vec![("KEY".into(), value.into())], "{line}");
        }
    }

    /// Structure tolerance: BOM, blank lines, full-line and inline comments,
    /// `export`, whitespace around `=`, empty values, `#` without preceding
    /// whitespace staying part of the value, and later duplicates winning.
    #[test]
    fn dotenv_parse_structure_and_comments() {
        let parsed = parse_dotenv(concat!(
            "\u{feff}# full-line comment\n",
            "\n",
            "export EXPORTED = value # trailing comment\n",
            "ANCHOR=a#not-a-comment\n",
            "EMPTY=\n",
            "DUP=first\n",
            "DUP=second\n",
        ));
        assert_eq!(parsed.diagnostics, Vec::<String>::new());
        assert_eq!(
            parsed.values,
            vec![
                ("EXPORTED".into(), "value".into()),
                ("ANCHOR".into(), "a#not-a-comment".into()),
                ("EMPTY".into(), String::new()),
                ("DUP".into(), "first".into()),
                ("DUP".into(), "second".into()),
            ]
        );
    }

    /// Malformed lines are skipped with a diagnostic naming the line number
    /// — never echoing the line's content — while every other line still
    /// parses.
    #[test]
    fn dotenv_parse_skips_malformed_lines_without_echoing_values() {
        let parsed = parse_dotenv(concat!(
            "GOOD=one\n",
            "C:\\msys64\\mingw64\\bin\n",
            "9BAD=x\n",
            "OPEN=\"secret-never-closed\n",
            "ALSO_GOOD=two\n",
        ));
        assert_eq!(
            parsed.values,
            vec![
                ("GOOD".into(), "one".into()),
                ("ALSO_GOOD".into(), "two".into()),
            ]
        );
        assert_eq!(parsed.diagnostics.len(), 3);
        assert!(parsed.diagnostics[0].contains("line 2"), "{parsed:?}");
        assert!(parsed.diagnostics[1].contains("line 3"), "{parsed:?}");
        assert!(parsed.diagnostics[2].contains("line 4"), "{parsed:?}");
        for diagnostic in &parsed.diagnostics {
            assert!(!diagnostic.contains("msys64"), "{diagnostic}");
            assert!(!diagnostic.contains("secret"), "{diagnostic}");
        }
    }
}
