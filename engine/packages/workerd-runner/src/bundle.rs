use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, bail};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Module type within an ESM release bundle.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ModuleKind {
	Js,
	Cjs,
	Text,
	Json,
}

impl Default for ModuleKind {
	fn default() -> Self {
		Self::Js
	}
}

/// A single module file inside a release bundle.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BundleModule {
	#[serde(default)]
	pub kind: ModuleKind,
	pub content: String,
}

/// Release bundle served to `workerd`'s `workerLoader`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseBundle {
	#[serde(default = "default_main_module")]
	pub main_module: String,
	#[serde(default = "default_compatibility_date")]
	pub compatibility_date: String,
	#[serde(default = "default_compatibility_flags")]
	pub compatibility_flags: Vec<String>,
	#[serde(default)]
	pub actors: Vec<String>,
	#[serde(default)]
	pub env: BTreeMap<String, String>,
	pub modules: BTreeMap<String, BundleModule>,
}

fn default_main_module() -> String {
	"index.mjs".to_owned()
}

fn default_compatibility_date() -> String {
	"2026-12-11".to_owned()
}

fn default_compatibility_flags() -> Vec<String> {
	vec!["nodejs_compat".to_owned()]
}

impl ReleaseBundle {
	/// Computes a deterministic SHA-256 content hash over the canonical JSON representation.
	pub fn compute_sha256(&self) -> Result<String> {
		let bytes = serde_json::to_vec(self).context("serialize release bundle for hashing")?;
		let digest = Sha256::digest(&bytes);
		Ok(hex::encode(digest))
	}

	/// Loads a release bundle from a directory containing `manifest.json` and module files.
	pub fn from_dir(dir: &Path) -> Result<Self> {
		let manifest_path = dir.join("manifest.json");
		let raw = std::fs::read_to_string(&manifest_path)
			.with_context(|| format!("read bundle manifest at {}", manifest_path.display()))?;

		#[derive(Deserialize)]
		struct DiskManifest {
			#[serde(default = "default_main_module")]
			main_module: String,
			#[serde(default = "default_compatibility_date")]
			compatibility_date: String,
			#[serde(default = "default_compatibility_flags")]
			compatibility_flags: Vec<String>,
			actors: Vec<String>,
			#[serde(default)]
			env: BTreeMap<String, String>,
			#[serde(default)]
			files: Vec<String>,
		}

		let manifest: DiskManifest =
			serde_json::from_str(&raw).context("parse bundle manifest.json")?;
		if manifest.actors.is_empty() {
			bail!("bundle manifest must declare at least one actor in `actors`");
		}

		let files = if manifest.files.is_empty() {
			vec![manifest.main_module.clone()]
		} else {
			manifest.files
		};

		let mut modules = BTreeMap::new();
		for rel in files {
			let full = dir.join(&rel);
			let content = std::fs::read_to_string(&full)
				.with_context(|| format!("read bundle module {}", full.display()))?;
			let kind = if rel.ends_with(".cjs") {
				ModuleKind::Cjs
			} else if rel.ends_with(".json") {
				ModuleKind::Json
			} else if rel.ends_with(".txt") {
				ModuleKind::Text
			} else {
				ModuleKind::Js
			};
			modules.insert(rel, BundleModule { kind, content });
		}

		if !modules.contains_key(&manifest.main_module) {
			bail!(
				"bundle main_module `{}` not found in loaded files",
				manifest.main_module
			);
		}

		Ok(Self {
			main_module: manifest.main_module,
			compatibility_date: manifest.compatibility_date,
			compatibility_flags: manifest.compatibility_flags,
			actors: manifest.actors,
			env: manifest.env,
			modules,
		})
	}
}

const DEFAULT_MAX_CACHED_BUNDLES: usize = 512;

struct BundleCacheInner {
	bundles: BTreeMap<String, (u64, ReleaseBundle)>,
	next_seq: u64,
	max_entries: usize,
}

impl BundleCacheInner {
	fn new(max_entries: usize) -> Self {
		Self {
			bundles: BTreeMap::new(),
			next_seq: 1,
			max_entries: max_entries.max(1),
		}
	}

	fn insert(&mut self, sha: String, bundle: ReleaseBundle) {
		let seq = self.next_seq;
		self.next_seq = self.next_seq.wrapping_add(1);
		self.bundles.insert(sha, (seq, bundle));
		while self.bundles.len() > self.max_entries {
			if let Some(oldest_key) = self
				.bundles
				.iter()
				.min_by_key(|(_, (s, _))| *s)
				.map(|(k, _)| k.clone())
			{
				self.bundles.remove(&oldest_key);
			} else {
				break;
			}
		}
	}

	fn get(&mut self, sha: &str) -> Option<ReleaseBundle> {
		let key = sha.to_ascii_lowercase();
		if let Some((seq, bundle)) = self.bundles.get_mut(&key) {
			*seq = self.next_seq;
			self.next_seq = self.next_seq.wrapping_add(1);
			Some(bundle.clone())
		} else {
			None
		}
	}
}

/// Content-addressed in-memory LRU cache of release bundles keyed by SHA-256 hex digest.
pub struct BundleStore {
	inner: RwLock<BundleCacheInner>,
}

impl Default for BundleStore {
	fn default() -> Self {
		Self::with_capacity(DEFAULT_MAX_CACHED_BUNDLES)
	}
}

impl BundleStore {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn with_capacity(max_entries: usize) -> Self {
		Self {
			inner: RwLock::new(BundleCacheInner::new(max_entries)),
		}
	}

	pub fn len(&self) -> usize {
		self.inner.read().bundles.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	/// Inserts a bundle and returns its computed SHA-256 digest.
	pub fn put(&self, bundle: ReleaseBundle) -> Result<String> {
		let sha = bundle.compute_sha256()?;
		self.inner.write().insert(sha.clone(), bundle);
		Ok(sha)
	}

	/// Inserts a bundle under an expected SHA-256 digest, verifying integrity first.
	pub fn put_verified(&self, expected_sha: &str, bundle: ReleaseBundle) -> Result<()> {
		let actual = bundle.compute_sha256()?;
		if !actual.eq_ignore_ascii_case(expected_sha) {
			bail!("bundle sha256 mismatch: expected {expected_sha}, got {actual}");
		}
		self.inner
			.write()
			.insert(expected_sha.to_ascii_lowercase(), bundle);
		Ok(())
	}

	pub fn get(&self, sha: &str) -> Option<ReleaseBundle> {
		self.inner.write().get(sha)
	}

	/// Fetches a JSON-serialized `ReleaseBundle` from an S3/HTTP URL, optionally
	/// verifying its SHA-256 digest, and caches it in the store.
	pub async fn fetch_from_url(
		&self,
		client: &reqwest::Client,
		url: &str,
		expected_sha: Option<&str>,
	) -> Result<(String, ReleaseBundle)> {
		if let Some(sha) = expected_sha {
			if let Some(cached) = self.get(sha) {
				return Ok((sha.to_ascii_lowercase(), cached));
			}
		}

		let resp = client
			.get(url)
			.send()
			.await
			.with_context(|| format!("fetch release bundle from {url}"))?;
		let status = resp.status();
		if !status.is_success() {
			let body = resp.text().await.unwrap_or_default();
			bail!("fetch release bundle from {url} failed with HTTP {status}: {body}");
		}

		let bundle: ReleaseBundle = resp
			.json()
			.await
			.with_context(|| format!("decode ReleaseBundle JSON from {url}"))?;

		if let Some(sha) = expected_sha {
			self.put_verified(sha, bundle.clone())?;
			Ok((sha.to_ascii_lowercase(), bundle))
		} else {
			let sha = self.put(bundle.clone())?;
			Ok((sha, bundle))
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn bundle_store_verifies_sha256() {
		let store = BundleStore::new();
		let mut modules = BTreeMap::new();
		modules.insert(
			"index.mjs".to_owned(),
			BundleModule {
				kind: ModuleKind::Js,
				content: "export default {};".to_owned(),
			},
		);
		let bundle = ReleaseBundle {
			main_module: "index.mjs".to_owned(),
			compatibility_date: "2026-12-11".to_owned(),
			compatibility_flags: vec!["nodejs_compat".to_owned()],
			actors: vec!["counter".to_owned()],
			env: BTreeMap::new(),
			modules,
		};

		let sha = store.put(bundle.clone()).expect("put bundle");
		assert!(store.get(&sha).is_some());
		assert!(store.put_verified("deadbeef", bundle).is_err());
	}

	#[test]
	fn bundle_store_evicts_least_recently_used() {
		let store = BundleStore::with_capacity(2);
		let make = |n: u32| {
			let mut modules = BTreeMap::new();
			modules.insert(
				"index.mjs".to_owned(),
				BundleModule {
					kind: ModuleKind::Js,
					content: format!("export const v = {n};"),
				},
			);
			ReleaseBundle {
				main_module: "index.mjs".to_owned(),
				compatibility_date: "2026-12-11".to_owned(),
				compatibility_flags: vec![],
				actors: vec!["a".to_owned()],
				env: BTreeMap::new(),
				modules,
			}
		};

		let sha1 = store.put(make(1)).unwrap();
		let sha2 = store.put(make(2)).unwrap();
		// Touch sha1 so sha2 becomes least recently used.
		assert!(store.get(&sha1).is_some());
		let sha3 = store.put(make(3)).unwrap();

		assert_eq!(store.len(), 2);
		assert!(store.get(&sha1).is_some());
		assert!(store.get(&sha2).is_none());
		assert!(store.get(&sha3).is_some());
	}
}
