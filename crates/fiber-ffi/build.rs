fn main() {
    let disable_ckb_rpc = std::env::var_os("CARGO_FEATURE_DISABLE_CKB_RPC").is_some();
    let has_lc_rocksdb = std::env::var_os("CARGO_FEATURE_ROCKSDB").is_some()
        || std::env::var_os("CARGO_FEATURE_LIGHT_CLIENT_ROCKSDB").is_some();
    let has_lc_sqlite = std::env::var_os("CARGO_FEATURE_LIGHT_CLIENT_SQLITE").is_some();
    let has_lc_storage = has_lc_rocksdb || has_lc_sqlite;

    if disable_ckb_rpc && !has_lc_storage {
        panic!(
            "feature `disable-ckb-rpc` requires a CKB Light Client storage backend: \
             enable `rocksdb`, `light-client-rocksdb`, or `light-client-sqlite` \
             (for example: `--no-default-features --features sqlite,disable-ckb-rpc,light-client-sqlite`)"
        );
    }

    if disable_ckb_rpc && has_lc_rocksdb && has_lc_sqlite {
        panic!(
            "RocksDB (`rocksdb` / `light-client-rocksdb`) and SQLite (`light-client-sqlite`) \
             CKB Light Client storage backends cannot be enabled simultaneously"
        );
    }
}
