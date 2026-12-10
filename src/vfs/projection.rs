use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use rusqlite::{Connection, OptionalExtension, params};

use super::*;

pub(super) const RECOVERED: &str = "_recovered";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Node {
    Root,
    Recovered,
    Entry(EntryId),
}

#[derive(Clone, Copy)]
pub(super) struct Location {
    pub node: Node,
    // The one suppressed parent edge of a component under /_recovered.
    pub(super) cut: Option<EntryId>,
}

impl Location {
    pub(super) const ROOT: Self = Self {
        node: Node::Root,
        cut: None,
    };

    pub(super) fn descend(self, id: EntryId) -> Self {
        Self {
            node: Node::Entry(id),
            cut: self.cut,
        }
    }

    pub(super) fn id(self) -> Option<EntryId> {
        match self.node {
            Node::Entry(id) => Some(id),
            _ => None,
        }
    }
}

struct Edge {
    id: EntryId,
    parent: Option<EntryId>,
    name: String,
    ts: String,
    kind: String,
}

fn edge(row: &rusqlite::Row<'_>) -> rusqlite::Result<Edge> {
    Ok(Edge {
        id: row.get(0)?,
        parent: row.get(1)?,
        name: row.get(2)?,
        ts: row.get(3)?,
        kind: row.get(4)?,
    })
}

fn by_id(conn: &Connection, id: EntryId) -> Result<Option<Edge>> {
    Ok(conn
        .prepare_cached(
            "SELECT id,parent_id,name,place_ts,kind FROM entries WHERE id=? AND deleted=0",
        )?
        .query_row([id], edge)
        .optional()?)
}

fn first_named(conn: &Connection, dir: Location, name: &str) -> Result<Option<EntryId>> {
    Ok(conn.prepare_cached("SELECT id FROM entries WHERE parent_id IS ?1 AND name=?2 AND deleted=0 AND id IS NOT ?3 ORDER BY place_ts,id LIMIT 1")?
        .query_row(params![dir.id(), name, dir.cut], |r| r.get(0)).optional()?)
}

fn keeps_stored_name(conn: &Connection, dir: Location, id: EntryId, name: &str) -> Result<bool> {
    Ok(dir.node != Node::Recovered
        && !(dir.node == Node::Root && name == RECOVERED)
        && first_named(conn, dir, name)? == Some(id))
}

// Only opening the recovery directory needs to discover disconnected components. Ordinary
// path traversal uses the (parent_id,name,id) index and never scans unrelated directories.
fn recovery_roots(conn: &Connection) -> Result<Vec<Edge>> {
    let mut roots = Vec::new();
    let mut orphans = conn.prepare_cached("SELECT e.id,e.parent_id,e.name,e.place_ts,e.kind FROM entries e WHERE e.deleted=0 AND e.parent_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM entries p WHERE p.id=e.parent_id AND p.kind='dir' AND p.deleted=0) LIMIT ?")?;
    for e in orphans.query_map([MAX_ENTRIES as i64 + 1], edge)? {
        roots.push(e?);
    }
    check_count(roots.len())?;

    // Only directories can form ownership cycles. Each directory is visited once.
    const RECOVERY_DIR_LIMIT: usize = 65_536;
    let mut dirs = HashMap::new();
    let mut st = conn.prepare_cached(
        "SELECT id,parent_id,place_ts FROM entries WHERE kind='dir' AND deleted=0 LIMIT ?",
    )?;
    for row in st.query_map([RECOVERY_DIR_LIMIT as i64 + 1], |r| {
        Ok((
            r.get::<_, EntryId>(0)?,
            r.get::<_, Option<EntryId>>(1)?,
            r.get::<_, String>(2)?,
        ))
    })? {
        let (id, parent, ts) = row?;
        if dirs.len() == RECOVERY_DIR_LIMIT {
            return Err(Error::bad(
                "recovery directory scan exceeds its directory budget",
            ));
        }
        dirs.insert(id, (parent, ts));
    }
    let mut done = HashSet::new();
    let mut chain = Vec::new();
    let mut positions = HashMap::new();
    for &start in dirs.keys() {
        let mut next = Some(start);
        while let Some(id) = next {
            let Some((parent, _)) = dirs.get(&id) else {
                break;
            };
            if done.contains(&id) {
                break;
            }
            if let Some(index) = positions.insert(id, chain.len()) {
                let cut = chain[index..]
                    .iter()
                    .min_by_key(|&&id| (&dirs[&id].1, id))
                    .unwrap();
                roots.push(
                    by_id(conn, *cut)?.ok_or_else(|| Error::conflict("missing cycle member"))?,
                );
                check_count(roots.len())?;
                break;
            }
            chain.push(id);
            next = *parent;
        }
        done.extend(chain.drain(..));
        positions.clear();
    }
    Ok(roots)
}

fn conflict_name(name: &str, suffix: &str) -> String {
    let (stem, ext) = name
        .rfind('.')
        .filter(|i| *i != 0)
        .map_or((name, ""), |i| name.split_at(i));
    let marker = format!(" (conflict-{suffix})");
    // Long legal UTF-8 names must remain legal and addressable after projection.
    let ext = &ext[..ext.floor_char_boundary((255 - marker.len()).min(ext.len()))];
    let stem = &stem[..stem.floor_char_boundary((255 - marker.len() - ext.len()).min(stem.len()))];
    format!("{stem}{marker}{ext}")
}

pub(super) fn children(
    conn: &Connection,
    dir: Location,
    limit: usize,
) -> Result<Vec<(String, Location)>> {
    let mut edges = if dir.node == Node::Recovered {
        recovery_roots(conn)?
    } else {
        let mut stmt = conn.prepare_cached("SELECT id,parent_id,name,place_ts,kind FROM entries WHERE parent_id IS ?1 AND deleted=0 AND id IS NOT ?2 LIMIT ?3")?;
        stmt.query_map(params![dir.id(), dir.cut, limit as i64 + 1], edge)?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    if edges.len() > limit {
        return Err(Error::bad("VFS traversal exceeds its entry budget"));
    }
    edges.sort_unstable_by(|a, b| (&a.ts, a.id).cmp(&(&b.ts, b.id)));
    let mut reserved: BTreeSet<String> = edges.iter().map(|e| e.name.clone()).collect();
    let mut named = BTreeMap::new();
    if dir.node == Node::Root {
        reserved.insert(RECOVERED.into());
        named.insert(
            RECOVERED.into(),
            Location {
                node: Node::Recovered,
                cut: None,
            },
        );
    }
    for e in edges {
        validate_name(&e.name)?;
        let name = if named.contains_key(&e.name) {
            let suffix = e.id.suffix();
            let mut width = 6;
            loop {
                let candidate = conflict_name(&e.name, &suffix[suffix.len() - width..]);
                if reserved.insert(candidate.clone()) {
                    break candidate;
                }
                if width < suffix.len() {
                    width += 1;
                    continue;
                }
                // An actual sibling can have the complete generated name too.
                let mut i = 1;
                break loop {
                    let candidate = conflict_name(&e.name, &format!("{suffix}-{i}"));
                    if reserved.insert(candidate.clone()) {
                        break candidate;
                    }
                    i += 1;
                };
            }
        } else {
            e.name
        };
        let cut = if dir.node == Node::Recovered {
            Some(e.id)
        } else {
            dir.cut
        };
        named.insert(
            name,
            Location {
                node: Node::Entry(e.id),
                cut,
            },
        );
    }
    Ok(named.into_iter().collect())
}

pub(super) fn child(conn: &Connection, dir: Location, name: &str) -> Result<Option<Location>> {
    if dir.node == Node::Root && name == RECOVERED {
        return Ok(Some(Location {
            node: Node::Recovered,
            cut: None,
        }));
    }
    if dir.node != Node::Recovered {
        if let Some(id) = first_named(conn, dir, name)? {
            return Ok(Some(Location {
                node: Node::Entry(id),
                cut: dir.cut,
            }));
        }
        if !name.contains(" (conflict-") {
            return Ok(None);
        }
    }
    Ok(children(conn, dir, MAX_ENTRIES)?
        .into_iter()
        .find(|(n, _)| n == name)
        .map(|(_, loc)| loc))
}

pub(super) fn is_dir(conn: &Connection, loc: Location) -> Result<bool> {
    let Some(id) = loc.id() else { return Ok(true) };
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM entries WHERE id=? AND kind='dir' AND deleted=0)",
        )?
        .query_row([id], |r| r.get(0))?)
}

pub(super) fn locate(conn: &Connection, path: &str) -> Result<Option<Location>> {
    let mut at = Location::ROOT;
    for name in path.split('/').filter(|p| !p.is_empty()) {
        if !is_dir(conn, at)? {
            return Ok(None);
        }
        let Some(next) = child(conn, at, name)? else {
            return Ok(None);
        };
        at = next;
    }
    Ok(Some(at))
}

fn parent_chain(conn: &Connection, id: EntryId) -> Result<Option<(Vec<Edge>, bool)>> {
    let Some(first) = by_id(conn, id)? else {
        return Ok(None);
    };
    let mut chain = vec![first];
    let mut positions = HashMap::from([(id, 0)]);
    let recovered = loop {
        let Some(parent) = chain.last().unwrap().parent else {
            break false;
        };
        if let Some(&start) = positions.get(&parent) {
            let cut = chain[start..]
                .iter()
                .enumerate()
                .min_by_key(|(_, e)| (&e.ts, e.id))
                .unwrap()
                .0
                + start;
            chain.truncate(cut + 1);
            break true;
        }
        let Some(p) = by_id(conn, parent)?.filter(|p| p.kind == "dir") else {
            break true;
        };
        check_count(chain.len() + 1)?;
        positions.insert(parent, chain.len());
        chain.push(p);
    };
    Ok(Some((chain, recovered)))
}

pub(super) fn path_for_id(conn: &Connection, id: EntryId) -> Result<Option<(String, Location)>> {
    let Some((chain, recovered)) = parent_chain(conn, id)? else {
        return Ok(None);
    };
    let mut dir = Location::ROOT;
    let mut path = String::new();
    if recovered {
        dir.node = Node::Recovered;
        path.push_str("/_recovered");
    }
    for e in chain.into_iter().rev() {
        let (name, next) = if keeps_stored_name(conn, dir, e.id, &e.name)? {
            (e.name, dir.descend(e.id))
        } else {
            children(conn, dir, MAX_ENTRIES)?
                .into_iter()
                .find(|(_, loc)| loc.id() == Some(e.id))
                .ok_or_else(|| Error::conflict("entry missing from its projected directory"))?
        };
        path.push('/');
        path.push_str(&name);
        dir = next;
    }
    Ok(Some((path, dir)))
}

/// Page physical members by stable ID using the same names and cycle cut as VFS paths.
pub(crate) fn directory_member_page(
    conn: &Connection,
    directory: Option<EntryId>,
    after: Option<EntryId>,
    take: usize,
) -> Result<Vec<(EntryId, String, String)>> {
    let dir = match directory {
        None => Location::ROOT,
        Some(id) => {
            let (chain, recovered) =
                parent_chain(conn, id)?.ok_or_else(|| Error::not_found("directory not found"))?;
            if chain[0].kind != "dir" {
                return Err(Error::bad("directory_id must identify a directory"));
            }
            Location {
                node: Node::Entry(id),
                cut: recovered.then(|| chain.last().unwrap().id),
            }
        }
    };
    let mut members = conn.prepare_cached(
        "SELECT id,name,kind FROM entries WHERE parent_id IS ?1 AND deleted=0 AND id>coalesce(?2,'')
         AND id IS NOT ?3 ORDER BY id LIMIT ?4",
    )?.query_map(params![directory, after, dir.cut, take as i64], |r| {
        Ok((r.get::<_, EntryId>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    // Ordinary pages only probe indexed names. A collision needs the whole directory's
    // reserved names, including siblings on other pages. Resolve them once for this page.
    let mut names = HashMap::new();
    for (id, name, _) in &mut members {
        if names.is_empty() {
            if keeps_stored_name(conn, dir, *id, name)? {
                continue;
            }
            names.extend(
                children(conn, dir, MAX_ENTRIES)?
                    .into_iter()
                    .filter_map(|(name, loc)| loc.id().map(|id| (id, name))),
            );
        }
        *name = names
            .remove(id)
            .ok_or_else(|| Error::conflict("entry missing from its projected directory"))?;
    }
    Ok(members)
}

pub fn resolve_entry_id(conn: &Connection, path: &str) -> Result<Option<EntryId>> {
    Ok(locate(conn, &normalize_path(path)?)?.and_then(Location::id))
}

pub fn check_destination(conn: &Connection, parent: Option<EntryId>, name: &str) -> Result<()> {
    validate_name(name)?;
    let dir = Location {
        node: parent.map_or(Node::Root, Node::Entry),
        cut: None,
    };
    if !is_dir(conn, dir)? {
        return Err(Error::bad("destination parent is not a live directory"));
    }
    if child(conn, dir, name)?.is_some() {
        return Err(Error::conflict("destination name already exists"));
    }
    Ok(())
}

pub(super) fn reject_descendant(
    conn: &Connection,
    source: EntryId,
    mut parent: Option<EntryId>,
) -> Result<()> {
    let mut seen = HashSet::new();
    while let Some(id) = parent {
        if id == source {
            return Err(Error::bad("destination is inside the source tree"));
        }
        if !seen.insert(id) {
            break;
        }
        parent = by_id(conn, id)?.and_then(|e| e.parent);
    }
    Ok(())
}
