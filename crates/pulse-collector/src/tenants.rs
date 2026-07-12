//! Durable tenant registry and lazy per-tenant SQLite handles.

use std::collections::{BTreeMap, HashMap};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use pulse_ingest::{QuotaConfig, QuotaGate, TenantContext};
use pulse_storage::{SqliteStorage, Storage};
use rand::RngCore;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

#[derive(Debug, thiserror::Error)]
pub enum TenantError {
    #[error("invalid tenant id '{0}': expected [a-z0-9-] with length 1..=64")]
    InvalidId(String),
    #[error("tenant '{0}' already exists")]
    AlreadyExists(String),
    #[error("tenant '{0}' does not exist")]
    NotFound(String),
    #[error("tenant registry lock poisoned")]
    LockPoisoned,
    #[error("tenant registry I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("tenant registry JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("tenant storage failed: {0}")]
    Storage(#[from] pulse_storage::StorageError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantInfo {
    pub id: String,
    pub quotas: QuotaConfig,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct TenantRecord {
    id: String,
    token_hash: String,
    quotas: QuotaConfig,
}

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct RegistryFile {
    tenants: Vec<TenantRecord>,
}

struct RegistryState {
    records: BTreeMap<String, TenantRecord>,
    open: HashMap<String, TenantContext<SqliteStorage>>,
}

pub struct TenantRegistry {
    data_dir: PathBuf,
    registry_path: PathBuf,
    default_quotas: QuotaConfig,
    state: Mutex<RegistryState>,
}

impl std::fmt::Debug for TenantRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TenantRegistry")
            .field("data_dir", &self.data_dir)
            .field("default_quotas", &self.default_quotas)
            .finish_non_exhaustive()
    }
}

impl TenantRegistry {
    pub fn load(data_dir: PathBuf, default_quotas: QuotaConfig) -> Result<Self, TenantError> {
        std::fs::create_dir_all(data_dir.join("tenants"))?;
        let registry_path = data_dir.join("tenants.json");
        let records = if registry_path.exists() {
            let persisted: RegistryFile = serde_json::from_slice(&std::fs::read(&registry_path)?)?;
            let mut records = BTreeMap::new();
            for record in persisted.tenants {
                validate_id(&record.id)?;
                records.insert(record.id.clone(), record);
            }
            records
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            data_dir,
            registry_path,
            default_quotas,
            state: Mutex::new(RegistryState {
                records,
                open: HashMap::new(),
            }),
        })
    }

    pub fn create(&self, id: &str) -> Result<String, TenantError> {
        validate_id(id)?;
        let token = generate_token();
        let record = TenantRecord {
            id: id.to_owned(),
            token_hash: hash_token(&token),
            quotas: self.default_quotas,
        };
        let mut state = self.state.lock().map_err(|_| TenantError::LockPoisoned)?;
        if state.records.contains_key(id) {
            return Err(TenantError::AlreadyExists(id.to_owned()));
        }
        state.records.insert(id.to_owned(), record);
        if let Err(error) = self.persist(&state.records) {
            state.records.remove(id);
            return Err(error);
        }
        Ok(token)
    }

    pub fn rotate_token(&self, id: &str) -> Result<String, TenantError> {
        let token = generate_token();
        let mut state = self.state.lock().map_err(|_| TenantError::LockPoisoned)?;
        let old_hash = state
            .records
            .get(id)
            .ok_or_else(|| TenantError::NotFound(id.to_owned()))?
            .token_hash
            .clone();
        if let Some(record) = state.records.get_mut(id) {
            record.token_hash = hash_token(&token);
        }
        if let Err(error) = self.persist(&state.records) {
            if let Some(record) = state.records.get_mut(id) {
                record.token_hash = old_hash;
            }
            return Err(error);
        }
        Ok(token)
    }

    pub fn set_quotas(&self, id: &str, quotas: QuotaConfig) -> Result<TenantInfo, TenantError> {
        let mut state = self.state.lock().map_err(|_| TenantError::LockPoisoned)?;
        let old = state
            .records
            .get(id)
            .ok_or_else(|| TenantError::NotFound(id.to_owned()))?
            .quotas;
        if let Some(record) = state.records.get_mut(id) {
            record.quotas = quotas;
        }
        if let Err(error) = self.persist(&state.records) {
            if let Some(record) = state.records.get_mut(id) {
                record.quotas = old;
            }
            return Err(error);
        }
        if let Some(context) = state.open.get(id) {
            context.quota.set_config(quotas);
        }
        Ok(TenantInfo {
            id: id.to_owned(),
            quotas,
        })
    }

    pub fn list(&self) -> Result<Vec<TenantInfo>, TenantError> {
        let state = self.state.lock().map_err(|_| TenantError::LockPoisoned)?;
        Ok(state
            .records
            .values()
            .map(|record| TenantInfo {
                id: record.id.clone(),
                quotas: record.quotas,
            })
            .collect())
    }

    pub fn resolve_bearer(
        &self,
        authorization: Option<&str>,
    ) -> Result<Option<TenantContext<SqliteStorage>>, TenantError> {
        let Some(token) = authorization.and_then(|value| value.strip_prefix("Bearer ")) else {
            return Ok(None);
        };
        let candidate = hash_token(token);
        let mut state = self.state.lock().map_err(|_| TenantError::LockPoisoned)?;
        let mut matched: Option<String> = None;
        for record in state.records.values() {
            let is_match = record
                .token_hash
                .as_bytes()
                .ct_eq(candidate.as_bytes())
                .unwrap_u8();
            if is_match == 1 {
                matched = Some(record.id.clone());
            }
        }
        let Some(id) = matched else {
            return Ok(None);
        };
        if let Some(context) = state.open.get(&id) {
            return Ok(Some(context.clone()));
        }
        let quotas = state
            .records
            .get(&id)
            .ok_or_else(|| TenantError::NotFound(id.clone()))?
            .quotas;
        let storage = Arc::new(SqliteStorage::open(&self.tenant_db_path(&id))?);
        let context = TenantContext {
            id: Arc::from(id.as_str()),
            storage,
            quota: QuotaGate::new(quotas),
        };
        state.open.insert(id, context.clone());
        Ok(Some(context))
    }

    pub fn delete(&self, id: &str, purge: bool) -> Result<(), TenantError> {
        let context = {
            let mut state = self.state.lock().map_err(|_| TenantError::LockPoisoned)?;
            let record = state
                .records
                .remove(id)
                .ok_or_else(|| TenantError::NotFound(id.to_owned()))?;
            if let Err(error) = self.persist(&state.records) {
                state.records.insert(id.to_owned(), record);
                return Err(error);
            }
            state.open.remove(id)
        };
        drop(context);
        if purge {
            remove_if_exists(&self.tenant_db_path(id))?;
            remove_if_exists(&self.tenant_db_path(id).with_extension("sqlite-wal"))?;
            remove_if_exists(&self.tenant_db_path(id).with_extension("sqlite-shm"))?;
        }
        Ok(())
    }

    pub fn open_contexts(&self) -> Result<Vec<TenantContext<SqliteStorage>>, TenantError> {
        let state = self.state.lock().map_err(|_| TenantError::LockPoisoned)?;
        Ok(state.open.values().cloned().collect())
    }

    pub fn flush_all(&self) -> Result<(), TenantError> {
        for tenant in self.open_contexts()? {
            tenant.storage.flush()?;
        }
        Ok(())
    }

    pub fn tenant_db_path(&self, id: &str) -> PathBuf {
        self.data_dir.join("tenants").join(format!("{id}.sqlite"))
    }

    fn persist(&self, records: &BTreeMap<String, TenantRecord>) -> Result<(), TenantError> {
        let payload = serde_json::to_vec_pretty(&RegistryFile {
            tenants: records.values().cloned().collect(),
        })?;
        let temp_path = self.registry_path.with_extension("json.tmp");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temp_path)?;
        file.write_all(&payload)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temp_path, &self.registry_path)?;
        sync_directory(self.registry_path.parent())?;
        Ok(())
    }
}

fn validate_id(id: &str) -> Result<(), TenantError> {
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(TenantError::InvalidId(id.to_owned()));
    }
    Ok(())
}

fn generate_token() -> String {
    let mut bytes = [0_u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    hex(&bytes)
}

fn hash_token(token: &str) -> String {
    hex(&Sha256::digest(token.as_bytes()))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

fn remove_if_exists(path: &Path) -> Result<(), std::io::Error> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(unix)]
fn sync_directory(parent: Option<&Path>) -> Result<(), std::io::Error> {
    if let Some(parent) = parent {
        std::fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn sync_directory(_parent: Option<&Path>) -> Result<(), std::io::Error> {
    Ok(())
}
