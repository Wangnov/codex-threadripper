//! Compressed rollouts are cold snapshots. Codex materializes a plain sibling
//! before appending. Never patch a compressed frame in place.
use super::*;
use tempfile::NamedTempFile;
use tempfile::TempPath;

pub(super) fn is_compressed(path: &Path) -> bool {
    path.as_os_str().as_encoded_bytes().ends_with(b".jsonl.zst")
}

/// Prefer the live, materialized file even if a store still names the archive.
pub(super) fn resolve(path: PathBuf) -> Result<PathBuf> {
    let plain = if is_compressed(&path) {
        path.with_extension("")
    } else if path.extension().is_some_and(|ext| ext == "jsonl") {
        path
    } else {
        return Ok(path);
    };
    if plain.try_exists()? {
        return Ok(plain);
    }
    let archive = plain.with_extension("jsonl.zst");
    Ok(if archive.try_exists()? {
        archive
    } else {
        plain
    })
}

fn reader(path: &Path) -> Result<impl BufRead> {
    let input = File::open(path)?;
    Ok(BufReader::new(zstd::stream::read::Decoder::new(input)?))
}

pub(super) fn first_line(path: &Path) -> Result<FirstLine> {
    read_header(&mut reader(path)?, path)
}

struct Replacement {
    staged: TempPath,
    original: fs::Metadata,
    old_provider: String,
    old_len: usize,
    new_len: usize,
}

/// Close staged files between iterations so a large history cannot exhaust
/// file descriptors. TempPath removes an uncommitted file on any error.
pub(super) struct Plan<'a> {
    pub(super) target: &'a RolloutTarget,
    replacement: Option<Replacement>,
    outcome: RolloutPatchOutcome,
}

impl<'a> Plan<'a> {
    pub(super) fn prepare(
        target: &'a RolloutTarget,
        provider: &str,
        padding: usize,
    ) -> Result<Self> {
        let path = &target.path;
        let mut plan = Self {
            target,
            replacement: None,
            outcome: RolloutPatchOutcome::default(),
        };
        let original = fs::symlink_metadata(path)?;
        anyhow::ensure!(original.is_file(), "expected a regular archive");
        let mut input = reader(path)?;
        let line = read_header(&mut input, path)?;
        let mut meta = parse_matching_session_meta(&line.content, &target.thread_id)?
            .context("session metadata does not match the indexed thread")?;
        let old_provider = session_meta_provider(&meta).unwrap_or_default().to_owned();
        if !set_session_meta_provider(&mut meta, provider) {
            return Ok(plan);
        }
        let mut rendered = serde_json::to_vec(&meta)?;
        let old_len = line.content.len();
        if rendered.len() <= old_len {
            rendered.resize(old_len, b' ');
        } else if session_meta_history_is_paginated(&meta) {
            plan.outcome.skipped = true;
            plan.outcome.block_sqlite = true;
            return Ok(plan);
        } else if padding > 0 {
            rendered.resize(rendered.len() + padding, b' ');
            plan.outcome.prepared = true;
        }
        let mut staged =
            NamedTempFile::new_in(path.parent().context("missing archive directory")?)?;
        let mut encoder = zstd::stream::write::Encoder::new(staged.as_file_mut(), 3)?;
        encoder.include_checksum(true)?;
        encoder.write_all(&rendered)?;
        encoder.write_all(&line.newline)?;
        // Decode to EOF before any rollout is changed, including later frames.
        std::io::copy(&mut input, &mut encoder)?;
        let file = encoder.finish()?;
        file.set_permissions(original.permissions())?;
        let (atime, mtime) = file_times_from_metadata(&original);
        filetime::set_file_handle_times(file, Some(atime), Some(mtime))?;
        file.sync_all()?;
        plan.replacement = Some(Replacement {
            staged: staged.into_temp_path(),
            original,
            old_provider,
            old_len,
            new_len: rendered.len(),
        });
        plan.outcome.changed = true;
        Ok(plan)
    }

    pub(super) fn commit(
        self,
        provider: &str,
        journal: Option<&mut RolloutChangeJournal>,
    ) -> Result<RolloutPatchOutcome> {
        if let Some(change) = self.replacement {
            let path = &self.target.path;
            let current = fs::symlink_metadata(path)?;
            anyhow::ensure!(
                current.is_file()
                    && current.len() == change.original.len()
                    && current.modified()? == change.original.modified()?
                    && !path.with_extension("").try_exists()?,
                "archive changed or materialized during sync: {}",
                path.display()
            );
            record_rollout_change(
                journal,
                self.target,
                &change.old_provider,
                provider,
                change.old_len,
                change.new_len,
                RolloutChangeMode::Rewrite,
            )?;
            change
                .staged
                .persist(path)
                .with_context(|| format!("failed to replace {}", path.display()))?;
            if let Some(parent) = path.parent() {
                sync_dir(parent)?;
            }
        }
        Ok(self.outcome)
    }
}
