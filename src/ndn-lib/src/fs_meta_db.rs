use crate::{NdnError, NdnResult, ObjId};
use buckyos_kit::buckyos_get_unix_timestamp;
use rand::random;
use rusqlite::{params, params_from_iter, Connection, OptionalExtension, Transaction};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

pub trait ObjectGraphResolver: Send + Sync {
    fn collect_reachable(&self, root: &ObjId) -> NdnResult<Vec<ObjId>>;
}

pub trait ObjectDeleter: Send + Sync {
    fn erase_object(&self, obj_id: &ObjId) -> NdnResult<()>;
}

pub trait InnerPathLister: Send + Sync {
    fn list_children(&self, root: &ObjId, inner_path: &str) -> NdnResult<Vec<InnerChild>>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PathKind {
    File,
    Dir,
}

impl PathKind {
    fn to_i32(&self) -> i32 {
        match self {
            PathKind::File => 0,
            PathKind::Dir => 1,
        }
    }

    fn from_i32(v: i32) -> NdnResult<Self> {
        match v {
            0 => Ok(PathKind::File),
            1 => Ok(PathKind::Dir),
            _ => Err(NdnError::InvalidData(format!("invalid path kind: {}", v))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PathState {
    Bound,
    Writing,
}

impl PathState {
    fn to_i32(&self) -> i32 {
        match self {
            PathState::Bound => 0,
            PathState::Writing => 1,
        }
    }

    fn from_i32(v: i32) -> NdnResult<Self> {
        match v {
            0 => Ok(PathState::Bound),
            1 => Ok(PathState::Writing),
            _ => Err(NdnError::InvalidData(format!("invalid path state: {}", v))),
        }
    }
}

#[derive(Clone, Debug)]
pub struct WriteLease {
    pub session_id: String,
    pub fence: u64,
    pub lease_expire_at: i64,
}

#[derive(Clone, Debug)]
pub struct FileBufferMeta {
    pub path: String,
    pub buffer_id: String,
    pub expect_size: u64,
    pub lease: WriteLease,
}

#[derive(Clone, Debug)]
pub struct PathStatus {
    pub path: String,
    pub kind: PathKind,
    pub state: PathState,
    pub obj_id: Option<ObjId>,
    pub write_open: Option<bool>,
    pub lease: Option<WriteLease>,
}

#[derive(Clone, Debug)]
pub struct MountResolve {
    pub mount_path: String,
    pub root_obj_id: ObjId,
    pub tail_path: String,
}

#[derive(Clone, Debug)]
pub struct PathEntry {
    pub path: String,
    pub kind: PathKind,
    pub state: PathState,
    pub obj_id: Option<ObjId>,
}

#[derive(Clone, Debug)]
pub enum ResolvedChildren {
    Explicit(Vec<PathEntry>),
    Inner {
        mount_path: String,
        root_obj_id: ObjId,
        inner_path: String,
        children: Vec<InnerChild>,
    },
}

#[derive(Clone, Debug)]
pub struct InnerChild {
    pub name: String,
    pub obj_id: Option<ObjId>,
}

pub struct FsMetaDb {
    pub db_path: String,
    conn: Mutex<Connection>,
    resolver: Arc<dyn ObjectGraphResolver>,
}

impl FsMetaDb {
    pub fn new(db_path: String, resolver: Arc<dyn ObjectGraphResolver>) -> NdnResult<Self> {
        let conn = Connection::open(&db_path).map_err(|e| NdnError::DbError(e.to_string()))?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS paths (
                path TEXT PRIMARY KEY,
                obj_id TEXT,
                path_type INTEGER NOT NULL,
                state INTEGER NOT NULL,
                write_open INTEGER NOT NULL DEFAULT 0,
                mtime INTEGER,
                size INTEGER
            )",
            [],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS writing (
                path TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                fence INTEGER NOT NULL,
                lease_expire_at INTEGER NOT NULL,
                buffer_id TEXT NOT NULL,
                expect_size INTEGER NOT NULL
            )",
            [],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS path_meta (
                path TEXT PRIMARY KEY,
                meta_json TEXT NOT NULL
            )",
            [],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS obj_refcount (
                obj_id TEXT PRIMARY KEY,
                ref_count INTEGER NOT NULL,
                last_update INTEGER NOT NULL
            )",
            [],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS path_refset (
                path TEXT NOT NULL,
                obj_id TEXT NOT NULL,
                kind INTEGER NOT NULL,
                PRIMARY KEY(path, obj_id)
            )",
            [],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_path_refset_obj ON path_refset(obj_id)",
            [],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        Ok(Self {
            db_path,
            conn: Mutex::new(conn),
            resolver,
        })
    }

    pub fn bind_file(&self, path: &str, obj_id: &ObjId) -> NdnResult<()> {
        self.bind_object(path, obj_id, PathKind::File)
    }

    pub fn bind_dir(&self, path: &str, obj_id: &ObjId) -> NdnResult<()> {
        self.bind_object(path, obj_id, PathKind::Dir)
    }

    pub fn unbind_path(&self, path: &str) -> NdnResult<()> {
        let path = normalize_path(path)?;
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        self.ensure_path_exists(&tx, &path)?;
        self.update_refcounts_for_unbind(&tx, &path)?;

        tx.execute("DELETE FROM paths WHERE path = ?1", params![path])
            .map_err(|e| NdnError::DbError(e.to_string()))?;
        tx.execute("DELETE FROM writing WHERE path = ?1", params![path])
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        tx.commit().map_err(|e| NdnError::DbError(e.to_string()))?;
        Ok(())
    }

    pub fn rename_path(&self, old_path: &str, new_path: &str) -> NdnResult<()> {
        let old_path = normalize_path(old_path)?;
        let new_path = normalize_path(new_path)?;
        if old_path == new_path {
            return Ok(());
        }

        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        self.ensure_path_exists(&tx, &old_path)?;
        self.ensure_path_not_exists(&tx, &new_path)?;
        self.check_mount_exclusivity(&tx, &new_path, false)?;
        self.ensure_no_descendants(&tx, &new_path)?;

        tx.execute(
            "UPDATE paths SET path = ?1 WHERE path = ?2",
            params![new_path, old_path],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;
        tx.execute(
            "UPDATE writing SET path = ?1 WHERE path = ?2",
            params![new_path, old_path],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;
        tx.execute(
            "UPDATE path_refset SET path = ?1 WHERE path = ?2",
            params![new_path, old_path],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        tx.commit().map_err(|e| NdnError::DbError(e.to_string()))?;
        Ok(())
    }

    pub fn copy_path(&self, src: &str, target: &str) -> NdnResult<()> {
        let src = normalize_path(src)?;
        let target = normalize_path(target)?;
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let (obj_id_str, kind, state) = self.load_path_binding(&tx, &src)?;
        if state != PathState::Bound {
            return Err(NdnError::InvalidState("PATH_BUSY".to_string()));
        }
        let obj_id_str =
            obj_id_str.ok_or_else(|| NdnError::InvalidState("OBJ_ID_MISSING".to_string()))?;

        self.ensure_path_not_exists(&tx, &target)?;
        self.check_mount_exclusivity(&tx, &target, kind == PathKind::Dir)?;
        self.ensure_no_descendants(&tx, &target)?;

        let now = buckyos_get_unix_timestamp() as i64;
        tx.execute(
            "INSERT INTO paths (path, obj_id, path_type, state, write_open, mtime) VALUES (?1, ?2, ?3, ?4, 0, ?5)",
            params![target, obj_id_str, kind.to_i32(), state.to_i32(), now],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        self.copy_refset_and_inc_refcount(&tx, &src, &target)?;

        tx.commit().map_err(|e| NdnError::DbError(e.to_string()))?;
        Ok(())
    }

    pub fn list_children(&self, path: &str, pos: u32, page_size: u32) -> NdnResult<Vec<PathEntry>> {
        let path = normalize_path(path)?;
        let prefix = if path == "/" {
            "/".to_string()
        } else {
            format!("{}/", path)
        };

        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let mut stmt = conn
            .prepare("SELECT path, obj_id, path_type, state FROM paths WHERE path LIKE ?1 ORDER BY path LIMIT ?2 OFFSET ?3")
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let rows = stmt
            .query_map(
                params![format!("{}%", prefix), page_size as i64, pos as i64],
                |row| {
                    let path: String = row.get(0)?;
                    let obj_id: Option<String> = row.get(1)?;
                    let kind: i32 = row.get(2)?;
                    let state: i32 = row.get(3)?;
                    Ok((path, obj_id, kind, state))
                },
            )
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let mut items = Vec::new();
        for row in rows {
            let (child_path, obj_id, kind, state) =
                row.map_err(|e| NdnError::DbError(e.to_string()))?;
            if is_immediate_child(&path, &child_path) {
                let kind = PathKind::from_i32(kind)?;
                let state = PathState::from_i32(state)?;
                let obj_id = match obj_id {
                    Some(s) => Some(ObjId::new(&s)?),
                    None => None,
                };
                items.push(PathEntry {
                    path: child_path,
                    kind,
                    state,
                    obj_id,
                });
            }
        }

        Ok(items)
    }

    pub fn get_path_status(&self, path: &str) -> NdnResult<PathStatus> {
        let path = normalize_path(path)?;
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let mut stmt = conn
            .prepare("SELECT path, obj_id, path_type, state, write_open FROM paths WHERE path = ?1")
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let row = stmt
            .query_row(params![path], |row| {
                let path: String = row.get(0)?;
                let obj_id: Option<String> = row.get(1)?;
                let kind: i32 = row.get(2)?;
                let state: i32 = row.get(3)?;
                let write_open: i32 = row.get(4)?;
                Ok((path, obj_id, kind, state, write_open))
            })
            .optional()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let (path, obj_id, kind, state, write_open) = match row {
            Some(v) => v,
            None => return Err(NdnError::NotFound("PATH_NOT_FOUND".to_string())),
        };
        let kind = PathKind::from_i32(kind)?;
        let state = PathState::from_i32(state)?;

        let lease = if state == PathState::Writing {
            self.load_write_lease(&conn, &path)?
        } else {
            None
        };

        Ok(PathStatus {
            path,
            kind,
            state,
            obj_id: obj_id.map(|s| ObjId::new(&s)).transpose()?,
            write_open: Some(write_open != 0),
            lease,
        })
    }

    pub fn resolve_mount(&self, path: &str) -> NdnResult<MountResolve> {
        let path = normalize_path(path)?;
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;

        let mut candidates = Vec::new();
        candidates.push(path.clone());
        candidates.extend(parent_paths(&path));

        let prefix = if path == "/" {
            "/".to_string()
        } else {
            format!("{}/", path)
        };

        let rows = fetch_paths_for_resolution(&conn, &path, &prefix, &candidates)?;
        let map = build_path_state_map(rows)?;
        resolve_mount_from_map(&path, &candidates, &map)
    }

    pub fn list_resolved_children(
        &self,
        path: &str,
        pos: u32,
        page_size: u32,
        lister: &dyn InnerPathLister,
    ) -> NdnResult<ResolvedChildren> {
        let path = normalize_path(path)?;

        let prefix = if path == "/" {
            "/".to_string()
        } else {
            format!("{}/", path)
        };
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let mut candidates = Vec::new();
        candidates.push(path.clone());
        candidates.extend(parent_paths(&path));

        let rows = fetch_paths_for_resolution(&conn, &path, &prefix, &candidates)?;
        let map = build_path_state_map(rows)?;

        if let Some((_, state, _)) = map.get(&path) {
            if PathState::from_i32(*state)? == PathState::Writing {
                return Err(NdnError::InvalidState("PATH_BUSY".to_string()));
            }
        }

        let mut explicit = Vec::new();
        for (p, (obj_id, state, kind)) in &map {
            if !is_immediate_child(&path, p) {
                continue;
            }
            let kind = PathKind::from_i32(*kind)?;
            let state = PathState::from_i32(*state)?;
            let obj_id = obj_id.as_ref().map(|s| ObjId::new(s)).transpose()?;
            explicit.push(PathEntry {
                path: p.clone(),
                kind,
                state,
                obj_id,
            });
        }
        explicit.sort_by(|a, b| a.path.cmp(&b.path));

        let start = pos as usize;
        if start < explicit.len() {
            let end = (start + page_size as usize).min(explicit.len());
            return Ok(ResolvedChildren::Explicit(explicit[start..end].to_vec()));
        }

        let mount = resolve_mount_from_map(&path, &candidates, &map)?;
        let children = lister.list_children(&mount.root_obj_id, &mount.tail_path)?;
        Ok(ResolvedChildren::Inner {
            mount_path: mount.mount_path,
            root_obj_id: mount.root_obj_id,
            inner_path: mount.tail_path,
            children: paginate_children(children, pos, page_size),
        })
    }

    pub fn create_dir(&self, path: &str, obj_id: &ObjId) -> NdnResult<()> {
        self.bind_object(path, obj_id, PathKind::Dir)
    }

    pub fn reserve_write(
        &self,
        path: &str,
        buffer_id: &str,
        expect_size: u64,
        lease_ttl_secs: i64,
    ) -> NdnResult<FileBufferMeta> {
        let path = normalize_path(path)?;
        let now = buckyos_get_unix_timestamp() as i64;
        let lease = WriteLease {
            session_id: format!("{}-{}", now, random::<u64>()),
            fence: now as u64,
            lease_expire_at: now + lease_ttl_secs,
        };

        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        self.ensure_path_not_exists(&tx, &path)?;
        self.check_mount_exclusivity(&tx, &path, false)?;

        tx.execute(
            "INSERT INTO paths (path, obj_id, path_type, state, write_open, mtime) VALUES (?1, NULL, ?2, ?3, 1, ?4)",
            params![path, PathKind::File.to_i32(), PathState::Writing.to_i32(), now],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        tx.execute(
            "INSERT INTO writing (path, session_id, fence, lease_expire_at, buffer_id, expect_size) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                path,
                lease.session_id,
                lease.fence as i64,
                lease.lease_expire_at,
                buffer_id,
                expect_size as i64
            ],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        tx.commit().map_err(|e| NdnError::DbError(e.to_string()))?;

        Ok(FileBufferMeta {
            path,
            buffer_id: buffer_id.to_string(),
            expect_size,
            lease,
        })
    }

    pub fn seal_write(&self, path: &str, session_id: &str, fence: u64) -> NdnResult<()> {
        let path = normalize_path(path)?;
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        self.ensure_writing_session(&tx, &path, session_id, fence)?;

        tx.execute(
            "UPDATE paths SET write_open = 0 WHERE path = ?1",
            params![path],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        tx.commit().map_err(|e| NdnError::DbError(e.to_string()))?;
        Ok(())
    }

    pub fn commit_binding(
        &self,
        path: &str,
        obj_id: &ObjId,
        session_id: &str,
        fence: u64,
    ) -> NdnResult<()> {
        let path = normalize_path(path)?;
        let reachable = self.collect_refset(obj_id)?;

        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        self.ensure_writing_session(&tx, &path, session_id, fence)?;
        self.ensure_write_sealed(&tx, &path)?;

        self.update_refcounts_for_bind(&tx, &path, obj_id, &reachable)?;

        let now = buckyos_get_unix_timestamp() as i64;
        tx.execute(
            "UPDATE paths SET obj_id = ?1, state = ?2, write_open = 0, mtime = ?3 WHERE path = ?4",
            params![obj_id.to_string(), PathState::Bound.to_i32(), now, path],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        tx.execute("DELETE FROM writing WHERE path = ?1", params![path])
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        tx.commit().map_err(|e| NdnError::DbError(e.to_string()))?;
        Ok(())
    }

    pub fn gc_list_zero_refs(&self, limit: usize) -> NdnResult<Vec<ObjId>> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let mut stmt = conn
            .prepare(
                "SELECT obj_id FROM obj_refcount 
                 WHERE ref_count = 0 AND NOT EXISTS (
                     SELECT 1 FROM path_refset WHERE path_refset.obj_id = obj_refcount.obj_id
                 )
                 LIMIT ?1",
            )
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let rows = stmt
            .query_map(params![limit as i64], |row| {
                let obj_id: String = row.get(0)?;
                Ok(obj_id)
            })
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let mut items = Vec::new();
        for row in rows {
            let obj_id = row.map_err(|e| NdnError::DbError(e.to_string()))?;
            items.push(ObjId::new(&obj_id)?);
        }

        Ok(items)
    }

    pub fn gc_sweep_zero_refs(
        &self,
        deleter: &dyn ObjectDeleter,
        limit: usize,
    ) -> NdnResult<Vec<ObjId>> {
        let targets = self.gc_list_zero_refs(limit)?;
        if targets.is_empty() {
            return Ok(vec![]);
        }

        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        for obj_id in &targets {
            deleter.erase_object(obj_id)?;
            tx.execute(
                "DELETE FROM obj_refcount WHERE obj_id = ?1",
                params![obj_id.to_string()],
            )
            .map_err(|e| NdnError::DbError(e.to_string()))?;
        }

        tx.commit().map_err(|e| NdnError::DbError(e.to_string()))?;
        Ok(targets)
    }

    fn bind_object(&self, path: &str, obj_id: &ObjId, kind: PathKind) -> NdnResult<()> {
        let path = normalize_path(path)?;
        let reachable = self.collect_refset(obj_id)?;

        let mut conn = self
            .conn
            .lock()
            .map_err(|_| NdnError::DbError("db lock poisoned".to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        if self.path_exists(&tx, &path)? {
            self.ensure_not_writing(&tx, &path)?;
        }
        self.check_mount_exclusivity(&tx, &path, kind == PathKind::Dir)?;
        self.ensure_no_descendants(&tx, &path)?;

        self.update_refcounts_for_bind(&tx, &path, obj_id, &reachable)?;

        let now = buckyos_get_unix_timestamp() as i64;
        tx.execute(
            "INSERT INTO paths (path, obj_id, path_type, state, write_open, mtime) 
             VALUES (?1, ?2, ?3, ?4, 0, ?5)
             ON CONFLICT(path) DO UPDATE SET obj_id = excluded.obj_id, path_type = excluded.path_type, state = excluded.state, write_open = 0, mtime = excluded.mtime",
            params![path, obj_id.to_string(), kind.to_i32(), PathState::Bound.to_i32(), now],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        tx.execute("DELETE FROM writing WHERE path = ?1", params![path])
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        tx.commit().map_err(|e| NdnError::DbError(e.to_string()))?;
        Ok(())
    }

    fn collect_refset(&self, obj_id: &ObjId) -> NdnResult<Vec<(String, i32)>> {
        let mut reachable = self.resolver.collect_reachable(obj_id)?;
        reachable.push(obj_id.clone());

        let mut seen = HashSet::new();
        let mut items = Vec::new();
        for item in reachable {
            let id = item.to_string();
            if !seen.insert(id.clone()) {
                continue;
            }

            let kind = if item == *obj_id { 0 } else { 1 };
            items.push((id, kind));
        }

        Ok(items)
    }

    fn update_refcounts_for_bind(
        &self,
        tx: &Transaction<'_>,
        path: &str,
        obj_id: &ObjId,
        new_set: &[(String, i32)],
    ) -> NdnResult<()> {
        let old_set = self.load_path_refset(tx, path)?;
        let new_ids: HashSet<String> = new_set.iter().map(|(id, _)| id.clone()).collect();

        let to_dec: Vec<String> = old_set.difference(&new_ids).cloned().collect();
        let to_inc: Vec<String> = new_ids.difference(&old_set).cloned().collect();

        tx.execute("DELETE FROM path_refset WHERE path = ?1", params![path])
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        for (id, kind) in new_set {
            tx.execute(
                "INSERT INTO path_refset (path, obj_id, kind) VALUES (?1, ?2, ?3)",
                params![path, id, kind],
            )
            .map_err(|e| NdnError::DbError(e.to_string()))?;
        }

        for id in to_dec {
            self.adjust_refcount(tx, &id, -1)?;
        }
        for id in to_inc {
            self.adjust_refcount(tx, &id, 1)?;
        }

        Ok(())
    }

    fn update_refcounts_for_unbind(&self, tx: &Transaction<'_>, path: &str) -> NdnResult<()> {
        let old_set = self.load_path_refset(tx, path)?;
        tx.execute("DELETE FROM path_refset WHERE path = ?1", params![path])
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        for id in old_set {
            self.adjust_refcount(tx, &id, -1)?;
        }

        Ok(())
    }

    fn copy_refset_and_inc_refcount(
        &self,
        tx: &Transaction<'_>,
        src: &str,
        target: &str,
    ) -> NdnResult<()> {
        let mut stmt = tx
            .prepare("SELECT obj_id, kind FROM path_refset WHERE path = ?1")
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let rows = stmt
            .query_map(params![src], |row| {
                let obj_id: String = row.get(0)?;
                let kind: i32 = row.get(1)?;
                Ok((obj_id, kind))
            })
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        for row in rows {
            let (obj_id, kind) = row.map_err(|e| NdnError::DbError(e.to_string()))?;
            tx.execute(
                "INSERT INTO path_refset (path, obj_id, kind) VALUES (?1, ?2, ?3)",
                params![target, obj_id, kind],
            )
            .map_err(|e| NdnError::DbError(e.to_string()))?;
            self.adjust_refcount(tx, &obj_id, 1)?;
        }

        Ok(())
    }

    fn adjust_refcount(&self, tx: &Transaction<'_>, obj_id: &str, delta: i64) -> NdnResult<()> {
        if delta == 0 {
            return Ok(());
        }

        let now = buckyos_get_unix_timestamp() as i64;
        if delta > 0 {
            tx.execute(
                "INSERT INTO obj_refcount (obj_id, ref_count, last_update) VALUES (?1, ?2, ?3)
                 ON CONFLICT(obj_id) DO UPDATE SET ref_count = ref_count + ?2, last_update = ?3",
                params![obj_id, delta, now],
            )
            .map_err(|e| NdnError::DbError(e.to_string()))?;
            return Ok(());
        }

        let current: Option<i64> = tx
            .query_row(
                "SELECT ref_count FROM obj_refcount WHERE obj_id = ?1",
                params![obj_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let current = current
            .ok_or_else(|| NdnError::InvalidState(format!("ref_count missing for {}", obj_id)))?;
        let new_count = current + delta;
        if new_count < 0 {
            return Err(NdnError::InvalidState(format!(
                "ref_count underflow for {}",
                obj_id
            )));
        }

        tx.execute(
            "UPDATE obj_refcount SET ref_count = ?1, last_update = ?2 WHERE obj_id = ?3",
            params![new_count, now, obj_id],
        )
        .map_err(|e| NdnError::DbError(e.to_string()))?;

        Ok(())
    }

    fn path_exists(&self, tx: &Transaction<'_>, path: &str) -> NdnResult<bool> {
        let exists: Option<i32> = tx
            .query_row(
                "SELECT 1 FROM paths WHERE path = ?1",
                params![path],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| NdnError::DbError(e.to_string()))?;
        Ok(exists.is_some())
    }

    fn ensure_path_exists(&self, tx: &Transaction<'_>, path: &str) -> NdnResult<()> {
        if !self.path_exists(tx, path)? {
            return Err(NdnError::NotFound("PATH_NOT_FOUND".to_string()));
        }
        Ok(())
    }

    fn ensure_path_not_exists(&self, tx: &Transaction<'_>, path: &str) -> NdnResult<()> {
        if self.path_exists(tx, path)? {
            return Err(NdnError::AlreadyExists("PATH_ALREADY_EXISTS".to_string()));
        }
        Ok(())
    }

    fn ensure_not_writing(&self, tx: &Transaction<'_>, path: &str) -> NdnResult<()> {
        let state: Option<i32> = tx
            .query_row(
                "SELECT state FROM paths WHERE path = ?1",
                params![path],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        if let Some(state) = state {
            if PathState::from_i32(state)? == PathState::Writing {
                return Err(NdnError::InvalidState("PATH_BUSY".to_string()));
            }
        }
        Ok(())
    }

    fn ensure_writing_session(
        &self,
        tx: &Transaction<'_>,
        path: &str,
        session_id: &str,
        fence: u64,
    ) -> NdnResult<()> {
        let row: Option<(String, i64)> = tx
            .query_row(
                "SELECT session_id, fence FROM writing WHERE path = ?1",
                params![path],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let (db_session, db_fence) =
            row.ok_or_else(|| NdnError::InvalidState("PATH_BUSY".to_string()))?;
        if db_session != session_id || db_fence as u64 != fence {
            return Err(NdnError::InvalidState("LEASE_CONFLICT".to_string()));
        }
        Ok(())
    }

    fn ensure_write_sealed(&self, tx: &Transaction<'_>, path: &str) -> NdnResult<()> {
        let write_open: Option<i32> = tx
            .query_row(
                "SELECT write_open FROM paths WHERE path = ?1",
                params![path],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        match write_open {
            Some(0) => Ok(()),
            Some(_) => Err(NdnError::InvalidState("WRITE_NOT_SEALED".to_string())),
            None => Err(NdnError::NotFound("PATH_NOT_FOUND".to_string())),
        }
    }

    fn load_write_lease(&self, conn: &Connection, path: &str) -> NdnResult<Option<WriteLease>> {
        let row: Option<(String, i64, i64)> = conn
            .query_row(
                "SELECT session_id, fence, lease_expire_at FROM writing WHERE path = ?1",
                params![path],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        Ok(row.map(|(session_id, fence, lease_expire_at)| WriteLease {
            session_id,
            fence: fence as u64,
            lease_expire_at,
        }))
    }

    fn load_path_binding(
        &self,
        tx: &Transaction<'_>,
        path: &str,
    ) -> NdnResult<(Option<String>, PathKind, PathState)> {
        let row: Option<(Option<String>, i32, i32)> = tx
            .query_row(
                "SELECT obj_id, path_type, state FROM paths WHERE path = ?1",
                params![path],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let (obj_id, kind, state) =
            row.ok_or_else(|| NdnError::NotFound("PATH_NOT_FOUND".to_string()))?;
        Ok((
            obj_id,
            PathKind::from_i32(kind)?,
            PathState::from_i32(state)?,
        ))
    }

    fn load_path_refset(&self, tx: &Transaction<'_>, path: &str) -> NdnResult<HashSet<String>> {
        let mut stmt = tx
            .prepare("SELECT obj_id FROM path_refset WHERE path = ?1")
            .map_err(|e| NdnError::DbError(e.to_string()))?;
        let rows = stmt
            .query_map(params![path], |row| {
                let obj_id: String = row.get(0)?;
                Ok(obj_id)
            })
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        let mut set = HashSet::new();
        for row in rows {
            set.insert(row.map_err(|e| NdnError::DbError(e.to_string()))?);
        }
        Ok(set)
    }

    fn check_mount_exclusivity(
        &self,
        tx: &Transaction<'_>,
        path: &str,
        is_dir_binding: bool,
    ) -> NdnResult<()> {
        self.ensure_no_ancestor_dir(tx, path)?;
        if is_dir_binding {
            self.ensure_no_descendants(tx, path)?;
        }
        Ok(())
    }

    fn ensure_no_ancestor_dir(&self, tx: &Transaction<'_>, path: &str) -> NdnResult<()> {
        for parent in parent_paths(path) {
            let row: Option<i32> = tx
                .query_row(
                    "SELECT path_type FROM paths WHERE path = ?1",
                    params![parent],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| NdnError::DbError(e.to_string()))?;

            if let Some(kind) = row {
                if PathKind::from_i32(kind)? == PathKind::Dir {
                    return Err(NdnError::InvalidState("MOUNT_CONFLICT".to_string()));
                }
            }
        }
        Ok(())
    }

    fn ensure_no_descendants(&self, tx: &Transaction<'_>, path: &str) -> NdnResult<()> {
        let prefix = if path == "/" {
            "/".to_string()
        } else {
            format!("{}/", path)
        };
        let row: Option<i32> = tx
            .query_row(
                "SELECT 1 FROM paths WHERE path LIKE ?1 LIMIT 1",
                params![format!("{}%", prefix)],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| NdnError::DbError(e.to_string()))?;

        if row.is_some() {
            return Err(NdnError::InvalidState("MOUNT_CONFLICT".to_string()));
        }
        Ok(())
    }
}

fn normalize_path(path: &str) -> NdnResult<String> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return Err(NdnError::InvalidParam("empty path".to_string()));
    }

    let mut parts = Vec::new();
    for part in trimmed.split('/') {
        if part.is_empty() {
            continue;
        }
        if part == "." || part == ".." {
            return Err(NdnError::InvalidParam("invalid path segment".to_string()));
        }
        parts.push(part);
    }

    if parts.is_empty() {
        return Ok("/".to_string());
    }

    Ok(format!("/{}", parts.join("/")))
}

fn parent_paths(path: &str) -> Vec<String> {
    if path == "/" {
        return Vec::new();
    }

    let mut parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    let mut parents = Vec::new();
    while !parts.is_empty() {
        parts.pop();
        if parts.is_empty() {
            parents.push("/".to_string());
            break;
        }
        parents.push(format!("/{}", parts.join("/")));
    }
    parents
}

fn is_immediate_child(parent: &str, child: &str) -> bool {
    if parent == "/" {
        let parts: Vec<&str> = child.trim_start_matches('/').split('/').collect();
        return parts.len() == 1;
    }

    if !child.starts_with(parent) {
        return false;
    }
    let remainder = &child[parent.len()..];
    if !remainder.starts_with('/') {
        return false;
    }

    let tail = remainder.trim_start_matches('/');
    !tail.is_empty() && !tail.contains('/')
}

fn paginate_children(children: Vec<InnerChild>, pos: u32, page_size: u32) -> Vec<InnerChild> {
    let start = pos as usize;
    if start >= children.len() {
        return vec![];
    }

    let end = (start + page_size as usize).min(children.len());
    children[start..end].to_vec()
}

fn fetch_paths_for_resolution(
    conn: &Connection,
    path: &str,
    prefix: &str,
    ancestors: &[String],
) -> NdnResult<Vec<(String, Option<String>, i32, i32)>> {
    let mut sql = String::from(
        "SELECT path, obj_id, path_type, state FROM paths WHERE path = ? OR path LIKE ?",
    );
    if !ancestors.is_empty() {
        let placeholders = vec!["?"; ancestors.len()].join(",");
        sql.push_str(" OR path IN (");
        sql.push_str(&placeholders);
        sql.push(')');
    }

    let mut params_vec: Vec<String> = Vec::with_capacity(2 + ancestors.len());
    params_vec.push(path.to_string());
    params_vec.push(format!("{}%", prefix));
    for item in ancestors {
        params_vec.push(item.clone());
    }

    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| NdnError::DbError(e.to_string()))?;
    let rows = stmt
        .query_map(params_from_iter(params_vec.iter()), |row| {
            let path: String = row.get(0)?;
            let obj_id: Option<String> = row.get(1)?;
            let kind: i32 = row.get(2)?;
            let state: i32 = row.get(3)?;
            Ok((path, obj_id, kind, state))
        })
        .map_err(|e| NdnError::DbError(e.to_string()))?;

    let mut items = Vec::new();
    for row in rows {
        items.push(row.map_err(|e| NdnError::DbError(e.to_string()))?);
    }
    Ok(items)
}

fn build_path_state_map(
    rows: Vec<(String, Option<String>, i32, i32)>,
) -> NdnResult<HashMap<String, (Option<String>, i32, i32)>> {
    let mut map = HashMap::new();
    for (path, obj_id, kind, state) in rows {
        map.insert(path, (obj_id, state, kind));
    }
    Ok(map)
}

fn resolve_mount_from_map(
    path: &str,
    candidates: &[String],
    map: &HashMap<String, (Option<String>, i32, i32)>,
) -> NdnResult<MountResolve> {
    for candidate in candidates {
        let entry = match map.get(candidate) {
            Some(v) => v,
            None => continue,
        };
        let (obj_id, state, _) = entry;
        if PathState::from_i32(*state)? != PathState::Bound {
            continue;
        }

        let obj_id = match obj_id {
            Some(v) => v,
            None => continue,
        };

        let tail_path = if candidate == "/" {
            path.trim_start_matches('/').to_string()
        } else if candidate == path {
            String::new()
        } else {
            let mut rest = path[candidate.len()..].to_string();
            if rest.starts_with('/') {
                rest.remove(0);
            }
            rest
        };

        return Ok(MountResolve {
            mount_path: candidate.clone(),
            root_obj_id: ObjId::new(obj_id)?,
            tail_path,
        });
    }

    Err(NdnError::NotFound("PATH_NOT_FOUND".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::random;
    use rusqlite::OptionalExtension;
    use std::collections::{HashMap, HashSet};
    use std::path::PathBuf;
    use std::sync::Mutex;

    struct TestResolver {
        map: HashMap<String, Vec<ObjId>>,
        fail_on: HashSet<String>,
    }

    impl ObjectGraphResolver for TestResolver {
        fn collect_reachable(&self, root: &ObjId) -> NdnResult<Vec<ObjId>> {
            let key = root.to_string();
            if self.fail_on.contains(&key) {
                return Err(NdnError::Internal("resolver failed".to_string()));
            }
            Ok(self.map.get(&key).cloned().unwrap_or_default())
        }
    }

    struct TestDeleter {
        erased: Mutex<Vec<String>>,
    }

    struct TestFailDeleter {
        fail_on: String,
    }

    struct TestLister {
        map: HashMap<String, Vec<InnerChild>>,
    }

    impl ObjectDeleter for TestDeleter {
        fn erase_object(&self, obj_id: &ObjId) -> NdnResult<()> {
            let mut erased = self
                .erased
                .lock()
                .map_err(|_| NdnError::Internal("deleter lock poisoned".to_string()))?;
            erased.push(obj_id.to_string());
            Ok(())
        }
    }

    impl ObjectDeleter for TestFailDeleter {
        fn erase_object(&self, obj_id: &ObjId) -> NdnResult<()> {
            if obj_id.to_string() == self.fail_on {
                return Err(NdnError::Internal("delete failed".to_string()));
            }
            Ok(())
        }
    }

    impl InnerPathLister for TestLister {
        fn list_children(&self, root: &ObjId, inner_path: &str) -> NdnResult<Vec<InnerChild>> {
            let key = format!("{}|{}", root.to_string(), inner_path);
            Ok(self.map.get(&key).cloned().unwrap_or_default())
        }
    }

    fn new_obj(obj_type: &str, seed: u8) -> ObjId {
        ObjId::new_by_raw(obj_type.to_string(), vec![seed; 32])
    }

    fn new_db(resolver: Arc<dyn ObjectGraphResolver>) -> (FsMetaDb, PathBuf) {
        let file = std::env::temp_dir().join(format!("fs_meta_db_test_{}.db", random::<u64>()));
        let db = FsMetaDb::new(file.to_string_lossy().to_string(), resolver).unwrap();
        (db, file)
    }

    fn cleanup(path: PathBuf) {
        let _ = std::fs::remove_file(path);
    }

    fn get_refcount(db: &FsMetaDb, obj_id: &ObjId) -> Option<i64> {
        let conn = db.conn.lock().unwrap();
        conn.query_row(
            "SELECT ref_count FROM obj_refcount WHERE obj_id = ?1",
            params![obj_id.to_string()],
            |row| row.get(0),
        )
        .optional()
        .unwrap()
    }

    fn get_refset(db: &FsMetaDb, path: &str) -> HashMap<String, i32> {
        let conn = db.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT obj_id, kind FROM path_refset WHERE path = ?1")
            .unwrap();
        let rows = stmt
            .query_map(params![path], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i32>(1)?))
            })
            .unwrap();
        let mut map = HashMap::new();
        for row in rows {
            let (obj_id, kind) = row.unwrap();
            map.insert(obj_id, kind);
        }
        map
    }

    fn path_exists(db: &FsMetaDb, path: &str) -> bool {
        let conn = db.conn.lock().unwrap();
        conn.query_row(
            "SELECT 1 FROM paths WHERE path = ?1",
            params![path],
            |row| row.get::<_, i32>(0),
        )
        .optional()
        .unwrap()
        .is_some()
    }

    #[test]
    fn test_bind_file_normalizes_path() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 1);

        db.bind_file("/a//b/", &file).unwrap();
        let status = db.get_path_status("/a/b").unwrap();
        assert_eq!(status.path, "/a/b");
        assert_eq!(status.state, PathState::Bound);

        cleanup(path);
    }

    #[test]
    fn test_bind_file_invalid_path() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 2);

        let err = db.bind_file("", &file).unwrap_err();
        match err {
            NdnError::InvalidParam(_) => {}
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_bind_file_invalid_path_segments() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 7);

        let err = db.bind_file("/a/../b", &file).unwrap_err();
        match err {
            NdnError::InvalidParam(_) => {}
            _ => panic!("unexpected error: {:?}", err),
        }

        let err = db.bind_file("/a/./b", &file).unwrap_err();
        match err {
            NdnError::InvalidParam(_) => {}
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_bind_file_root_path() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 8);

        db.bind_file("/", &file).unwrap();
        let status = db.get_path_status("/").unwrap();
        assert_eq!(status.path, "/");
        assert_eq!(status.state, PathState::Bound);

        cleanup(path);
    }

    #[test]
    fn test_bind_file_refcount() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 3);

        db.bind_file("/file", &file).unwrap();
        assert_eq!(get_refcount(&db, &file), Some(1));

        let refset = get_refset(&db, "/file");
        assert_eq!(refset.len(), 1);
        assert_eq!(refset.get(&file.to_string()).copied(), Some(0));

        cleanup(path);
    }

    #[test]
    fn test_bind_dir_refcount() {
        let dir = new_obj("test-dir", 10);
        let f1 = new_obj("test-file", 11);
        let f2 = new_obj("test-file", 12);
        let mut map = HashMap::new();
        map.insert(dir.to_string(), vec![f1.clone(), f2.clone()]);
        let resolver = Arc::new(TestResolver {
            map,
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);

        db.bind_dir("/dir", &dir).unwrap();
        assert_eq!(get_refcount(&db, &dir), Some(1));
        assert_eq!(get_refcount(&db, &f1), Some(1));
        assert_eq!(get_refcount(&db, &f2), Some(1));

        let refset = get_refset(&db, "/dir");
        assert_eq!(refset.get(&dir.to_string()).copied(), Some(0));
        assert_eq!(refset.get(&f1.to_string()).copied(), Some(1));
        assert_eq!(refset.get(&f2.to_string()).copied(), Some(1));

        cleanup(path);
    }

    #[test]
    fn test_unbind_updates_refcount() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 4);

        db.bind_file("/file", &file).unwrap();
        db.unbind_path("/file").unwrap();
        assert_eq!(get_refcount(&db, &file), Some(0));
        assert!(!path_exists(&db, "/file"));

        cleanup(path);
    }

    #[test]
    fn test_rename_keeps_refcount() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 5);

        db.bind_file("/file", &file).unwrap();
        db.rename_path("/file", "/file2").unwrap();
        assert_eq!(get_refcount(&db, &file), Some(1));
        assert!(path_exists(&db, "/file2"));
        assert!(!path_exists(&db, "/file"));
        assert!(get_refset(&db, "/file2").contains_key(&file.to_string()));

        cleanup(path);
    }

    #[test]
    fn test_rename_target_exists() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let f1 = new_obj("test-file", 9);
        let f2 = new_obj("test-file", 10);

        db.bind_file("/a", &f1).unwrap();
        db.bind_file("/b", &f2).unwrap();
        let err = db.rename_path("/a", "/b").unwrap_err();
        match err {
            NdnError::AlreadyExists(msg) => assert_eq!(msg, "PATH_ALREADY_EXISTS"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_rename_missing_source() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);

        let err = db.rename_path("/missing", "/new").unwrap_err();
        match err {
            NdnError::NotFound(msg) => assert_eq!(msg, "PATH_NOT_FOUND"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_copy_increments_refcount() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 6);

        db.bind_file("/file", &file).unwrap();
        db.copy_path("/file", "/file2").unwrap();
        assert_eq!(get_refcount(&db, &file), Some(2));
        assert!(path_exists(&db, "/file2"));

        cleanup(path);
    }

    #[test]
    fn test_copy_source_missing() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);

        let err = db.copy_path("/missing", "/target").unwrap_err();
        match err {
            NdnError::NotFound(msg) => assert_eq!(msg, "PATH_NOT_FOUND"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_copy_source_writing() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        db.reserve_write("/file", "buf", 1, 60).unwrap();

        let err = db.copy_path("/file", "/target").unwrap_err();
        match err {
            NdnError::InvalidState(msg) => assert_eq!(msg, "PATH_BUSY"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_copy_target_exists() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 11);
        let file2 = new_obj("test-file", 12);

        db.bind_file("/src", &file).unwrap();
        db.bind_file("/dst", &file2).unwrap();
        let err = db.copy_path("/src", "/dst").unwrap_err();
        match err {
            NdnError::AlreadyExists(msg) => assert_eq!(msg, "PATH_ALREADY_EXISTS"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_list_children_paging() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let f1 = new_obj("test-file", 20);
        let f2 = new_obj("test-file", 21);
        let f3 = new_obj("test-file", 22);

        db.bind_file("/dir/a", &f1).unwrap();
        db.bind_file("/dir/b", &f2).unwrap();
        db.bind_file("/dir/c", &f3).unwrap();

        let page1 = db.list_children("/dir", 0, 2).unwrap();
        assert_eq!(page1.len(), 2);
        let page2 = db.list_children("/dir", 2, 2).unwrap();
        assert_eq!(page2.len(), 1);

        cleanup(path);
    }

    #[test]
    fn test_list_children_root_and_immediate() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let f1 = new_obj("test-file", 23);
        let f2 = new_obj("test-file", 24);
        let f3 = new_obj("test-file", 25);

        db.bind_file("/a", &f1).unwrap();
        db.bind_file("/b", &f2).unwrap();
        db.bind_file("/b/c", &f3).unwrap();

        let items = db.list_children("/", 0, 10).unwrap();
        let paths: HashSet<String> = items.into_iter().map(|v| v.path).collect();
        assert!(paths.contains("/a"));
        assert!(paths.contains("/b"));
        assert!(!paths.contains("/b/c"));

        cleanup(path);
    }

    #[test]
    fn test_mount_exclusivity_descendant_conflict() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 30);
        let dir = new_obj("test-dir", 31);

        db.bind_file("/dir/file", &file).unwrap();
        let err = db.bind_dir("/dir", &dir).unwrap_err();
        match err {
            NdnError::InvalidState(msg) => assert_eq!(msg, "MOUNT_CONFLICT"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_mount_exclusivity_ancestor_conflict() {
        let dir = new_obj("test-dir", 32);
        let file = new_obj("test-file", 33);
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);

        db.bind_dir("/dir", &dir).unwrap();
        let err = db.bind_file("/dir/file", &file).unwrap_err();
        match err {
            NdnError::InvalidState(msg) => assert_eq!(msg, "MOUNT_CONFLICT"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_mount_exclusivity_root_ancestor() {
        let dir = new_obj("test-dir", 34);
        let file = new_obj("test-file", 35);
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);

        db.bind_dir("/", &dir).unwrap();
        let err = db.bind_file("/file", &file).unwrap_err();
        match err {
            NdnError::InvalidState(msg) => assert_eq!(msg, "MOUNT_CONFLICT"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_reserve_seal_commit_flow() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 40);

        let meta = db.reserve_write("/w", "buf", 10, 60).unwrap();
        let status = db.get_path_status("/w").unwrap();
        assert_eq!(status.state, PathState::Writing);
        assert_eq!(status.write_open, Some(true));
        assert!(status.lease.is_some());

        db.seal_write("/w", &meta.lease.session_id, meta.lease.fence)
            .unwrap();
        let status = db.get_path_status("/w").unwrap();
        assert_eq!(status.write_open, Some(false));

        db.commit_binding("/w", &file, &meta.lease.session_id, meta.lease.fence)
            .unwrap();
        let status = db.get_path_status("/w").unwrap();
        assert_eq!(status.state, PathState::Bound);
        assert_eq!(get_refcount(&db, &file), Some(1));

        cleanup(path);
    }

    #[test]
    fn test_reserve_write_path_exists() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 42);

        db.bind_file("/file", &file).unwrap();
        let err = db.reserve_write("/file", "buf", 1, 60).unwrap_err();
        match err {
            NdnError::AlreadyExists(msg) => assert_eq!(msg, "PATH_ALREADY_EXISTS"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_seal_write_conflict() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let meta = db.reserve_write("/w", "buf", 10, 60).unwrap();

        let err = db
            .seal_write("/w", &meta.lease.session_id, meta.lease.fence + 1)
            .unwrap_err();
        match err {
            NdnError::InvalidState(msg) => assert_eq!(msg, "LEASE_CONFLICT"),
            _ => panic!("unexpected error: {:?}", err),
        }

        let status = db.get_path_status("/w").unwrap();
        assert_eq!(status.write_open, Some(true));

        cleanup(path);
    }

    #[test]
    fn test_seal_write_session_conflict() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let meta = db.reserve_write("/w", "buf", 10, 60).unwrap();

        let err = db.seal_write("/w", "other", meta.lease.fence).unwrap_err();
        match err {
            NdnError::InvalidState(msg) => assert_eq!(msg, "LEASE_CONFLICT"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_commit_not_sealed() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 41);
        let meta = db.reserve_write("/w", "buf", 10, 60).unwrap();

        let err = db
            .commit_binding("/w", &file, &meta.lease.session_id, meta.lease.fence)
            .unwrap_err();
        match err {
            NdnError::InvalidState(msg) => assert_eq!(msg, "WRITE_NOT_SEALED"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_commit_session_conflict() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let file = new_obj("test-file", 43);
        let meta = db.reserve_write("/w", "buf", 10, 60).unwrap();
        db.seal_write("/w", &meta.lease.session_id, meta.lease.fence)
            .unwrap();

        let err = db
            .commit_binding("/w", &file, "other", meta.lease.fence)
            .unwrap_err();
        match err {
            NdnError::InvalidState(msg) => assert_eq!(msg, "LEASE_CONFLICT"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_unbind_writing_path() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);

        db.reserve_write("/w", "buf", 10, 60).unwrap();
        db.unbind_path("/w").unwrap();
        assert!(!path_exists(&db, "/w"));

        cleanup(path);
    }

    #[test]
    fn test_resolve_mount_exact_and_ancestor() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let dir = new_obj("test-dir", 44);

        db.bind_dir("/dir", &dir).unwrap();
        let exact = db.resolve_mount("/dir").unwrap();
        assert_eq!(exact.mount_path, "/dir");
        assert_eq!(exact.tail_path, "");
        assert_eq!(exact.root_obj_id, dir);

        let nested = db.resolve_mount("/dir/sub").unwrap();
        assert_eq!(nested.mount_path, "/dir");
        assert_eq!(nested.tail_path, "sub");
        assert_eq!(nested.root_obj_id, dir);

        cleanup(path);
    }

    #[test]
    fn test_resolve_mount_not_found_or_writing() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);

        let err = db.resolve_mount("/missing/path").unwrap_err();
        match err {
            NdnError::NotFound(msg) => assert_eq!(msg, "PATH_NOT_FOUND"),
            _ => panic!("unexpected error: {:?}", err),
        }

        db.reserve_write("/dir", "buf", 1, 60).unwrap();
        let err = db.resolve_mount("/dir/sub").unwrap_err();
        match err {
            NdnError::NotFound(msg) => assert_eq!(msg, "PATH_NOT_FOUND"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_list_resolved_children_explicit() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let f1 = new_obj("test-file", 45);
        let f2 = new_obj("test-file", 46);
        let lister = TestLister {
            map: HashMap::new(),
        };

        db.bind_file("/dir/a", &f1).unwrap();
        db.bind_file("/dir/b", &f2).unwrap();

        let children = db.list_resolved_children("/dir", 0, 10, &lister).unwrap();
        match children {
            ResolvedChildren::Explicit(items) => {
                let paths: HashSet<String> = items.into_iter().map(|v| v.path).collect();
                assert!(paths.contains("/dir/a"));
                assert!(paths.contains("/dir/b"));
            }
            _ => panic!("expected explicit"),
        }

        cleanup(path);
    }

    #[test]
    fn test_list_resolved_children_inner() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let dir = new_obj("test-dir", 47);

        db.bind_dir("/dir", &dir).unwrap();
        let mut map = HashMap::new();
        map.insert(
            format!("{}|sub", dir.to_string()),
            vec![
                InnerChild {
                    name: "x".to_string(),
                    obj_id: None,
                },
                InnerChild {
                    name: "y".to_string(),
                    obj_id: None,
                },
            ],
        );
        let lister = TestLister { map };

        let children = db
            .list_resolved_children("/dir/sub", 0, 10, &lister)
            .unwrap();
        match children {
            ResolvedChildren::Inner {
                mount_path,
                root_obj_id,
                inner_path,
                children,
            } => {
                assert_eq!(mount_path, "/dir");
                assert_eq!(root_obj_id, dir);
                assert_eq!(inner_path, "sub");
                let names: HashSet<String> = children.into_iter().map(|v| v.name).collect();
                assert!(names.contains("x"));
                assert!(names.contains("y"));
            }
            _ => panic!("expected inner"),
        }

        cleanup(path);
    }

    #[test]
    fn test_list_resolved_children_path_writing() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let lister = TestLister {
            map: HashMap::new(),
        };

        db.reserve_write("/dir", "buf", 1, 60).unwrap();
        let err = db
            .list_resolved_children("/dir", 0, 10, &lister)
            .unwrap_err();
        match err {
            NdnError::InvalidState(msg) => assert_eq!(msg, "PATH_BUSY"),
            _ => panic!("unexpected error: {:?}", err),
        }

        cleanup(path);
    }

    #[test]
    fn test_gc_list_zero_refs_excludes_refset() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let f1 = new_obj("test-file", 50);
        let f2 = new_obj("test-file", 51);

        {
            let conn = db.conn.lock().unwrap();
            conn.execute(
                "INSERT INTO obj_refcount (obj_id, ref_count, last_update) VALUES (?1, 0, 0)",
                params![f1.to_string()],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO obj_refcount (obj_id, ref_count, last_update) VALUES (?1, 0, 0)",
                params![f2.to_string()],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO path_refset (path, obj_id, kind) VALUES (?1, ?2, 0)",
                params!["/p", f2.to_string()],
            )
            .unwrap();
        }

        let items = db.gc_list_zero_refs(10).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0], f1);

        cleanup(path);
    }

    #[test]
    fn test_gc_sweep_zero_refs() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let f1 = new_obj("test-file", 60);

        {
            let conn = db.conn.lock().unwrap();
            conn.execute(
                "INSERT INTO obj_refcount (obj_id, ref_count, last_update) VALUES (?1, 0, 0)",
                params![f1.to_string()],
            )
            .unwrap();
        }

        let deleter = TestDeleter {
            erased: Mutex::new(Vec::new()),
        };
        let deleted = db.gc_sweep_zero_refs(&deleter, 10).unwrap();
        assert_eq!(deleted, vec![f1.clone()]);
        let erased = deleter.erased.lock().unwrap();
        assert_eq!(erased.as_slice(), &[f1.to_string()]);
        assert_eq!(get_refcount(&db, &f1), None);

        cleanup(path);
    }

    #[test]
    fn test_gc_sweep_delete_failure() {
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);
        let f1 = new_obj("test-file", 61);

        {
            let conn = db.conn.lock().unwrap();
            conn.execute(
                "INSERT INTO obj_refcount (obj_id, ref_count, last_update) VALUES (?1, 0, 0)",
                params![f1.to_string()],
            )
            .unwrap();
        }

        let deleter = TestFailDeleter {
            fail_on: f1.to_string(),
        };
        let err = db.gc_sweep_zero_refs(&deleter, 10).unwrap_err();
        match err {
            NdnError::Internal(_) => {}
            _ => panic!("unexpected error: {:?}", err),
        }
        assert_eq!(get_refcount(&db, &f1), Some(0));

        cleanup(path);
    }

    #[test]
    fn test_resolver_failure_aborts_bind() {
        let dir = new_obj("test-dir", 70);
        let mut fail_on = HashSet::new();
        fail_on.insert(dir.to_string());
        let resolver = Arc::new(TestResolver {
            map: HashMap::new(),
            fail_on,
        });
        let (db, path) = new_db(resolver);

        let err = db.bind_dir("/dir", &dir).unwrap_err();
        match err {
            NdnError::Internal(_) => {}
            _ => panic!("unexpected error: {:?}", err),
        }
        assert!(!path_exists(&db, "/dir"));

        cleanup(path);
    }

    #[test]
    fn test_refcount_overlap_on_rebind() {
        let d1 = new_obj("test-dir", 80);
        let d2 = new_obj("test-dir", 81);
        let f1 = new_obj("test-file", 82);
        let f2 = new_obj("test-file", 83);
        let f3 = new_obj("test-file", 84);
        let mut map = HashMap::new();
        map.insert(d1.to_string(), vec![f1.clone(), f2.clone()]);
        map.insert(d2.to_string(), vec![f2.clone(), f3.clone()]);
        let resolver = Arc::new(TestResolver {
            map,
            fail_on: HashSet::new(),
        });
        let (db, path) = new_db(resolver);

        db.bind_dir("/dir", &d1).unwrap();
        assert_eq!(get_refcount(&db, &d1), Some(1));
        assert_eq!(get_refcount(&db, &f1), Some(1));
        assert_eq!(get_refcount(&db, &f2), Some(1));

        db.bind_dir("/dir", &d2).unwrap();
        assert_eq!(get_refcount(&db, &d1), Some(0));
        assert_eq!(get_refcount(&db, &f1), Some(0));
        assert_eq!(get_refcount(&db, &f2), Some(1));
        assert_eq!(get_refcount(&db, &d2), Some(1));
        assert_eq!(get_refcount(&db, &f3), Some(1));

        cleanup(path);
    }
}
