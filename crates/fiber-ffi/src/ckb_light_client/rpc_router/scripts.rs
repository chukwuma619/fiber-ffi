//! Required Light Client script registration, readiness polling, and chain expansion.

use std::{
    collections::{HashMap, HashSet},
    thread,
    time::{Duration, Instant},
};

use ckb_jsonrpc_types::{BlockNumber, Script, Transaction};
use ckb_light_client_lib::{
    service::{ScriptStatus, ScriptType, SearchKey, SetScriptsCommand},
    storage::{LightClientStorage, StorageBackend},
};
use ckb_types::{packed, prelude::*};
use jsonrpc_core::Result;
use tracing::debug;

use super::super::config::REMOTE_DATA_TIMEOUT;
use super::{
    convert::{internal_error, not_ready, same_script_type},
    liveness::resolved_script_coverage,
    IndexedScriptType, RpcRouter, REQUIRED_SCRIPTS_MARKER_KEY,
};

impl RpcRouter {
    pub(crate) fn register_scripts(
        &self,
        scripts: impl IntoIterator<Item = ScriptStatus>,
    ) -> std::result::Result<(), String> {
        let requested = scripts
            .into_iter()
            .map(|status| {
                let script_type = match status.script_type {
                    ScriptType::Lock => IndexedScriptType::Lock,
                    ScriptType::Type => IndexedScriptType::Type,
                };
                let status_block = status.block_number.value();
                let first_indexed_block = if status_block == 0 {
                    0
                } else {
                    status_block.saturating_add(1)
                };
                (status.script, script_type, first_indexed_block)
            })
            .collect::<Vec<_>>();
        let marker = required_scripts_marker(&requested);
        let marker_matches = self
            .storage
            .get(REQUIRED_SCRIPTS_MARKER_KEY)
            .map_err(|err| format!("failed to read required script marker: {err}"))?
            .is_some_and(|stored| stored == marker);
        let existing = self.chain_service.get_scripts();
        let (required, set_changed) =
            reconcile_required_scripts(existing, requested.iter(), marker_matches);
        let registered_scripts = required
            .iter()
            .map(|status| {
                let script_type = match status.script_type {
                    ScriptType::Lock => IndexedScriptType::Lock,
                    ScriptType::Type => IndexedScriptType::Type,
                };
                (status.script.clone(), script_type)
            })
            .collect::<Vec<_>>();

        // Script progress is persistent. Re-registering a required script with
        // its original wallet-birthday height would otherwise rewind it on every
        // process start. A marker records the base script set and original start
        // heights. A matching cache also retains scripts added by the controlled
        // tracked-transaction expansion, so channel monitoring survives restart.
        // A mismatched/old cache gets one safe rescan that removes scripts added
        // by the former unrestricted get_transaction path.
        if !marker_matches || set_changed {
            self.chain_service
                .set_scripts(required, Some(SetScriptsCommand::All));
            self.storage
                .put(REQUIRED_SCRIPTS_MARKER_KEY.to_vec(), marker)
                .map_err(|err| format!("failed to write required script marker: {err}"))?;
        }

        let mut starts = self
            .indexed_script_starts
            .lock()
            .map_err(|_| "indexed script coverage lock is poisoned".to_string())?;
        starts.clear();
        if marker_matches {
            for (script, script_type) in registered_scripts {
                if let Some(first_indexed_block) =
                    self.read_script_coverage(&script, script_type)?
                {
                    starts.insert((script.into(), script_type), first_indexed_block);
                }
            }
        }
        for (script, script_type, first_indexed_block) in requested {
            let key = (script.clone().into(), script_type);
            let existing = starts.get(&key).copied();
            let effective_start =
                resolved_script_coverage(existing, first_indexed_block, marker_matches);
            if !marker_matches || existing != Some(effective_start) {
                self.write_script_coverage(&script, script_type, effective_start)?;
            }
            starts.insert(key, effective_start);
        }
        Ok(())
    }

    pub(super) fn require_script_registered(&self, search_key: &SearchKey) -> Result<()> {
        let exists = self.chain_service.get_scripts().into_iter().any(|status| {
            status.script == search_key.script
                && same_script_type(&status.script_type, &search_key.script_type)
        });
        if exists {
            return Ok(());
        }
        Err(not_ready(format!(
            "script 0x{} is not in the Light Client subscription set; register it during startup instead of an indexer query",
            hex::encode(
                packed::Script::from(search_key.script.clone())
                    .calc_script_hash()
                    .as_slice()
            )
        )))
    }

    pub(super) fn wait_script_ready(
        &self,
        script: &Script,
        script_type: &ScriptType,
    ) -> Result<()> {
        self.wait_script_ready_until(
            script,
            script_type,
            self.required_script_target_tip(),
            Instant::now() + REMOTE_DATA_TIMEOUT,
        )
    }

    pub(super) fn wait_script_ready_until(
        &self,
        script: &Script,
        script_type: &ScriptType,
        target_tip: u64,
        deadline: Instant,
    ) -> Result<()> {
        loop {
            let ready = self.chain_service.get_scripts().into_iter().any(|status| {
                status.script == *script
                    && same_script_type(&status.script_type, script_type)
                    && status.block_number.value() >= target_tip
            });
            if ready {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(not_ready(format!(
                    "script 0x{} has not been scanned to operational block {target_tip}",
                    hex::encode(
                        packed::Script::from(script.clone())
                            .calc_script_hash()
                            .as_slice()
                    )
                )));
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    pub(super) fn wait_all_scripts_ready(&self) -> Result<()> {
        let deadline = Instant::now() + REMOTE_DATA_TIMEOUT;
        let target_tip = self.required_script_target_tip();
        loop {
            let scripts = self.chain_service.get_scripts();
            if scripts.is_empty() {
                return Err(not_ready(
                    "prefix queries require previously registered complete scripts",
                ));
            }
            let slowest_script = scripts
                .iter()
                .map(|script| script.block_number.value())
                .min()
                .unwrap_or_default();
            if slowest_script >= target_tip {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(not_ready(format!(
                    "a required script is only scanned to block {slowest_script}, operational block is {target_tip}"
                )));
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    pub(super) fn register_transaction_output_scripts(
        &self,
        transaction: &Transaction,
        first_required_block: u64,
    ) -> Result<()> {
        let existing = self.chain_service.get_scripts();
        let mut added = Vec::new();

        for output in &transaction.outputs {
            let scripts = std::iter::once((&output.lock, ScriptType::Lock)).chain(
                output
                    .type_
                    .as_ref()
                    .map(|script| (script, ScriptType::Type)),
            );
            for (script, script_type) in scripts {
                let indexed_script_type = match script_type {
                    ScriptType::Lock => IndexedScriptType::Lock,
                    ScriptType::Type => IndexedScriptType::Type,
                };
                let already_registered = existing.iter().any(|status| {
                    status.script == *script && same_script_type(&status.script_type, &script_type)
                }) || added.iter().any(
                    |(added_script, added_type, _): &(Script, IndexedScriptType, u64)| {
                        added_script == script && *added_type == indexed_script_type
                    },
                );
                if !already_registered {
                    added.push((script.clone(), indexed_script_type, first_required_block));
                }
            }
        }

        if !added.is_empty() {
            debug!(
                script_count = added.len(),
                first_required_block,
                "extended Light Client subscriptions along a tracked transaction chain"
            );
            self.ensure_script_coverage(added).map_err(internal_error)?;
        }
        Ok(())
    }

    pub(super) fn transaction_extends_tracked_chain(&self, transaction: &Transaction) -> bool {
        let registered = self
            .chain_service
            .get_scripts()
            .into_iter()
            .map(|status| {
                let script_type = match status.script_type {
                    ScriptType::Lock => IndexedScriptType::Lock,
                    ScriptType::Type => IndexedScriptType::Type,
                };
                (packed::Script::from(status.script), script_type)
            })
            .collect::<HashSet<_>>();
        let transaction: packed::Transaction = transaction.clone().into();

        transaction.raw().inputs().into_iter().any(|input| {
            let previous = input.previous_output();
            let output_index: u32 = previous.index().unpack();
            self.storage
                .get_transaction(&previous.tx_hash())
                .and_then(|(_, _, transaction)| {
                    transaction.raw().outputs().get(output_index as usize)
                })
                .is_some_and(|output| output_matches_registered_scripts(&output, &registered))
        })
    }
}

pub(super) fn output_matches_registered_scripts(
    output: &packed::CellOutput,
    registered: &HashSet<(packed::Script, IndexedScriptType)>,
) -> bool {
    registered.contains(&(output.lock(), IndexedScriptType::Lock))
        || output
            .type_()
            .to_opt()
            .is_some_and(|script| registered.contains(&(script, IndexedScriptType::Type)))
}

pub(super) fn reconcile_required_scripts<'a>(
    existing: Vec<ScriptStatus>,
    requested: impl IntoIterator<Item = &'a (Script, IndexedScriptType, u64)>,
    preserve_progress: bool,
) -> (Vec<ScriptStatus>, bool) {
    let mut required: HashMap<(packed::Script, IndexedScriptType), ScriptStatus> =
        if preserve_progress {
            existing
                .iter()
                .map(|status| {
                    let script_type = match status.script_type {
                        ScriptType::Lock => IndexedScriptType::Lock,
                        ScriptType::Type => IndexedScriptType::Type,
                    };
                    let copied = ScriptStatus {
                        script: status.script.clone(),
                        script_type: script_type.service_type(),
                        block_number: BlockNumber::from(status.block_number.value()),
                    };
                    ((status.script.clone().into(), script_type), copied)
                })
                .collect::<HashMap<_, _>>()
        } else {
            HashMap::new()
        };
    let mut set_changed = false;

    for (script, script_type, first_indexed_block) in requested {
        let key = (script.clone().into(), *script_type);
        required.entry(key).or_insert_with(|| {
            set_changed = true;
            ScriptStatus {
                script: script.clone(),
                script_type: script_type.service_type(),
                block_number: BlockNumber::from(first_indexed_block.saturating_sub(1)),
            }
        });
    }

    if !preserve_progress {
        set_changed = existing.len() != required.len()
            || existing.iter().any(|status| {
                let script_type = match status.script_type {
                    ScriptType::Lock => IndexedScriptType::Lock,
                    ScriptType::Type => IndexedScriptType::Type,
                };
                !required.contains_key(&(status.script.clone().into(), script_type))
            });
    }
    (required.into_values().collect(), set_changed)
}

fn required_scripts_marker(requested: &[(Script, IndexedScriptType, u64)]) -> Vec<u8> {
    let mut entries = requested
        .iter()
        .map(|(script, script_type, first_indexed_block)| {
            let packed: packed::Script = script.clone().into();
            let mut entry = Vec::with_capacity(packed.as_slice().len() + 13);
            entry.push(match script_type {
                IndexedScriptType::Lock => 0,
                IndexedScriptType::Type => 1,
            });
            entry.extend_from_slice(&first_indexed_block.to_be_bytes());
            entry.extend_from_slice(&(packed.as_slice().len() as u32).to_be_bytes());
            entry.extend_from_slice(packed.as_slice());
            entry
        })
        .collect::<Vec<_>>();
    entries.sort_unstable();
    entries.dedup();

    let mut marker = Vec::new();
    for entry in entries {
        marker.extend_from_slice(&(entry.len() as u32).to_be_bytes());
        marker.extend_from_slice(&entry);
    }
    marker
}
