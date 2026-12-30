//! Configuration parsing and Light Client script dependency extraction.

use std::{
    fs::File,
    io::BufReader,
    path::{Path, PathBuf},
};

use clap_serde_derive::ClapSerde;
use fnn::{ckb::CkbConfig, rpc::server::RpcConfig, Config, FiberConfig};
use serde::Deserialize;

#[cfg(feature = "disable-ckb-rpc")]
use crate::ckb_light_client;

use super::wallet::load_chain_genesis_block;

pub(crate) struct ParsedFfiConfig {
    pub(crate) fiber: Config,
    #[cfg(feature = "disable-ckb-rpc")]
    pub(crate) light_client: ckb_light_client::config::LocalLightClientConfig,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
enum FfiService {
    #[serde(alias = "fiber", alias = "FIBER")]
    Fiber,
    #[serde(alias = "ckb", alias = "CKB")]
    CkbChain,
    #[serde(alias = "rpc", alias = "RPC")]
    Rpc,
    #[serde(alias = "cch", alias = "CCH")]
    Cch,
}

#[derive(Deserialize)]
struct FfiSerializedConfig {
    services: Option<Vec<FfiService>>,
    fiber: Option<<FiberConfig as ClapSerde>::Opt>,
    ckb: Option<<CkbConfig as ClapSerde>::Opt>,
    rpc: Option<<RpcConfig as ClapSerde>::Opt>,
    #[cfg(feature = "disable-ckb-rpc")]
    ckb_light_client: Option<ckb_light_client::config::SerializedLightClientConfig>,
}

pub(crate) fn parse_config_from_path(
    config_path: &str,
    database_prefix: Option<String>,
) -> std::result::Result<ParsedFfiConfig, String> {
    let config_path = PathBuf::from(config_path);
    let base_dir = database_prefix
        .map(PathBuf::from)
        .or_else(|| config_path.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."));

    let file = File::open(&config_path).map_err(|err| {
        format!(
            "failed to read config file {}: {err}",
            config_path.display()
        )
    })?;
    let reader = BufReader::new(file);
    let mut value = serde_yaml::from_reader::<_, serde_yaml::Value>(reader).map_err(|err| {
        format!(
            "failed to parse config file {}: {err}",
            config_path.display()
        )
    })?;
    set_base_dir(&mut value, "fiber", &base_dir.join("fiber"));
    set_base_dir(
        &mut value,
        "ckb",
        &base_dir.join(fnn::ckb::DEFAULT_CKB_BASE_DIR_NAME),
    );
    let config_from_file = serde_yaml::from_value::<FfiSerializedConfig>(value).map_err(|err| {
        format!(
            "failed to parse config file {}: {err}",
            config_path.display()
        )
    })?;

    let services = config_from_file.services.unwrap_or_default();
    if services.is_empty() {
        return Err("must run at least one service in config services".to_string());
    }

    let fiber_config = config_from_file
        .fiber
        .map(FiberConfig::from)
        .ok_or_else(|| "fiber config must be set".to_string())?;
    fiber_config
        .validate()
        .map_err(|err| format!("invalid fiber config in {}: {err}", config_path.display()))?;
    #[cfg(feature = "disable-ckb-rpc")]
    let fiber_chain = fiber_config.chain.clone();
    let (fiber, disabled_fiber) = if services.contains(&FfiService::Fiber) {
        (Some(fiber_config), None)
    } else {
        (None, Some(fiber_config))
    };
    let ckb = if services.contains(&FfiService::CkbChain) {
        Some(CkbConfig::from(config_from_file.ckb.unwrap_or_default()))
    } else {
        None
    };
    let rpc = if services.contains(&FfiService::Rpc) {
        Some(RpcConfig::from(config_from_file.rpc.unwrap_or_default()))
    } else {
        None
    };

    let fiber = Config {
        fiber,
        disabled_fiber,
        cch: None,
        lsp: None,
        rpc,
        ckb,
        base_dir,
        check_validate: false,
        restore: None,
    };

    #[cfg(feature = "disable-ckb-rpc")]
    let light_client = ckb_light_client::config::LocalLightClientConfig::build(
        fiber.base_dir.clone(),
        &fiber_chain,
        config_from_file.ckb_light_client.unwrap_or_default(),
    )?;

    Ok(ParsedFfiConfig {
        fiber,
        #[cfg(feature = "disable-ckb-rpc")]
        light_client,
    })
}

pub(crate) fn parse_config_with_genesis(
    config_path: &str,
    database_prefix: Option<String>,
) -> std::result::Result<(ParsedFfiConfig, ckb_types::core::BlockView), String> {
    let parsed_config = parse_config_from_path(config_path, database_prefix)?;
    let fiber_config = parsed_config
        .fiber
        .fiber
        .as_ref()
        .ok_or_else(|| "fiber service must be enabled in config services".to_string())?;
    parsed_config
        .fiber
        .ckb
        .as_ref()
        .ok_or_else(|| "service fiber requires service ckb to be enabled".to_string())?;
    let genesis_block = load_chain_genesis_block(
        &fiber_config.chain,
        Path::new(&parsed_config.fiber.base_dir),
    )?;
    Ok((parsed_config, genesis_block))
}

fn set_base_dir(value: &mut serde_yaml::Value, section: &str, base_dir: &Path) {
    let Some(root) = value.as_mapping_mut() else {
        return;
    };
    let Some(section) = root.get_mut(serde_yaml::Value::String(section.to_string())) else {
        return;
    };
    let Some(section) = section.as_mapping_mut() else {
        return;
    };
    section.insert(
        serde_yaml::Value::String("base_dir".to_string()),
        serde_yaml::Value::String(base_dir.display().to_string()),
    );
}

#[cfg(feature = "disable-ckb-rpc")]
pub(crate) fn required_light_client_dependencies(
    fiber_config: &FiberConfig,
    ckb_config: &CkbConfig,
    genesis_block: &ckb_types::core::BlockView,
    history_start_block: u64,
    trust_configured_cell_deps: bool,
) -> std::result::Result<
    (
        Vec<ckb_light_client::runtime::RequiredScript>,
        std::collections::HashSet<ckb_types::packed::OutPoint>,
    ),
    String,
> {
    use ckb_light_client::runtime::RequiredScript;
    use ckb_types::{packed, prelude::*};

    use super::wallet::funding_lock_from_genesis;

    let mut scripts = Vec::new();
    let funding_lock = funding_lock_from_genesis(ckb_config, genesis_block)?;
    scripts.push(RequiredScript::lock(
        funding_lock.into(),
        history_start_block,
    ));

    for type_id in fiber_config
        .scripts
        .iter()
        .flat_map(|script| script.cell_deps.iter())
        .filter_map(|cell_dep| cell_dep.type_id.clone())
    {
        scripts.push(RequiredScript::type_(type_id, history_start_block));
    }

    for type_id in ckb_config
        .udt_whitelist
        .as_ref()
        .into_iter()
        .flat_map(|whitelist| whitelist.0.iter())
        .flat_map(|udt| udt.cell_deps.iter())
        .filter_map(|cell_dep| cell_dep.type_id.clone())
    {
        scripts.push(RequiredScript::type_(type_id, history_start_block));
    }

    // The secp256k1 dep-group is committed by the selected chain's genesis
    // block, which the Light Client consensus already trusts. Treating it and
    // its members as pinned avoids a pointless scan back to genesis whenever a
    // normal funding transaction is verified.
    let secp256k1_dep_group_tx_hash = genesis_block
        .transaction(1)
        .ok_or_else(|| "CKB genesis block has no secp256k1 dep-group transaction".to_string())?
        .hash();
    let mut pinned_cell_deps = std::collections::HashSet::from([packed::OutPoint::new_builder()
        .tx_hash(secp256k1_dep_group_tx_hash)
        .index(0u32)
        .build()]);

    if trust_configured_cell_deps {
        pinned_cell_deps.extend(
            fiber_config
                .scripts
                .iter()
                .flat_map(|script| script.cell_deps.iter())
                .filter_map(|dependency| dependency.cell_dep.clone())
                .map(|cell_dep| {
                    let cell_dep: packed::CellDep = cell_dep.into();
                    cell_dep.out_point()
                })
                .chain(
                    ckb_config
                        .udt_whitelist
                        .as_ref()
                        .into_iter()
                        .flat_map(|whitelist| whitelist.0.iter())
                        .flat_map(|udt| udt.cell_deps.iter())
                        .filter_map(|dependency| dependency.cell_dep.as_ref())
                        .map(|cell_dep| cell_dep.out_point.clone().into()),
                ),
        );
    }

    Ok((scripts, pinned_cell_deps))
}

#[cfg(test)]
mod ffi_config_tests {
    use super::*;

    #[test]
    fn requested_rpc_service_is_kept_for_runtime_startup() {
        let data_dir =
            std::env::temp_dir().join(format!("fiber-ffi-rpc-config-test-{}", std::process::id()));
        std::fs::create_dir_all(&data_dir).expect("temp test dir must be created");
        let config_path = data_dir.join("config.yml");
        std::fs::write(
            &config_path,
            r#"fiber:
  listening_addr: "/ip4/0.0.0.0/tcp/8228"
  chain: testnet
rpc:
  listening_addr: "127.0.0.1:8227"
  enabled_modules:
    - channel
    - graph
    - payment
    - info
    - invoice
    - peer
ckb:
  rpc_url: "http://127.0.0.1:1"
services:
  - fiber
  - rpc
  - ckb
"#,
        )
        .expect("temp config fixture must be written");
        let parsed = parse_config_from_path(
            config_path.to_str().expect("temp config path is UTF-8"),
            Some(data_dir.to_string_lossy().into_owned()),
        )
        .expect("inline config fixture must parse");
        let _ = std::fs::remove_dir_all(&data_dir);
        let rpc = parsed
            .fiber
            .rpc
            .expect("services contains rpc, so the RPC config must be retained");

        assert_eq!(rpc.listening_addr.as_deref(), Some("127.0.0.1:8227"));
        for module in ["channel", "graph", "payment", "info", "invoice", "peer"] {
            assert!(rpc.is_module_enabled(module), "missing RPC module {module}");
        }
    }

    #[test]
    fn parses_structured_fiber_jit_receiver_config() {
        let data_dir =
            std::env::temp_dir().join(format!("fiber-ffi-jit-config-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&data_dir);
        std::fs::create_dir_all(&data_dir).expect("temp test dir must be created");
        let config_path = data_dir.join("config.yml");
        std::fs::write(
            &config_path,
            r#"fiber:
  listening_addr: "/ip4/0.0.0.0/tcp/8228"
  chain: testnet
  jit:
    lsp_pubkey: "0323292c86026e71a3a70d2b1ca5a43dee8f1d6bc3deb990c78799eafa2f71fe1e"
    max_amount: 90000000000
    max_open_fee: 1000000000
ckb:
  rpc_url: "http://127.0.0.1:1"
services:
  - fiber
  - ckb
"#,
        )
        .expect("temp config fixture must be written");
        let parsed = parse_config_from_path(
            config_path.to_str().expect("temp config path is UTF-8"),
            Some(data_dir.to_string_lossy().into_owned()),
        )
        .expect("structured fiber.jit config must parse and validate");
        let _ = std::fs::remove_dir_all(&data_dir);

        let fiber = parsed.fiber.fiber.expect("fiber config must be enabled");
        assert!(fiber.jit_lsp_pubkey().is_some());
        assert_eq!(fiber.jit_max_amount(), Some(90_000_000_000));
        assert_eq!(fiber.jit_max_open_fee(), Some(1_000_000_000));
    }

    #[test]
    fn rejects_invalid_fiber_jit_pubkey_on_parse() {
        let data_dir =
            std::env::temp_dir().join(format!("fiber-ffi-jit-invalid-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&data_dir);
        std::fs::create_dir_all(&data_dir).expect("temp test dir must be created");
        let config_path = data_dir.join("config.yml");
        std::fs::write(
            &config_path,
            r#"fiber:
  listening_addr: "/ip4/0.0.0.0/tcp/8228"
  chain: testnet
  jit:
    lsp_pubkey: "not-a-pubkey"
ckb:
  rpc_url: "http://127.0.0.1:1"
services:
  - fiber
  - ckb
"#,
        )
        .expect("temp config fixture must be written");
        let err = match parse_config_from_path(
            config_path.to_str().expect("temp config path is UTF-8"),
            Some(data_dir.to_string_lossy().into_owned()),
        ) {
            Ok(_) => panic!("invalid jit.lsp_pubkey must fail validation"),
            Err(err) => err,
        };
        let _ = std::fs::remove_dir_all(&data_dir);
        assert!(err.contains("invalid fiber.jit.lsp_pubkey"), "{err}");
    }
}
