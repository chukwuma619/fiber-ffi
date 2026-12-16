# Running Fiber on the Client: Exploring Fiber + CKB Light Client Integration

> Status: Article outline, pending review before expansion.
>
> Scope: Introduces an exploratory design for running Fiber alongside a CKB Light Client on client devices. Focuses on rationale, architecture, and current limitations without presenting it as a production-ready solution.

## 1. Background: Why Do This

- What dependencies Fiber has on CKB full-node RPC;
- Why we want Fiber to run in client environments such as mobile and desktop;
- Problems with running a full node on client devices or relying long-term on public RPCs;
- Why CKB Light Client can serve as Fiber's source of on-chain data;
- Project goal: validate the technical path rather than deliver a turnkey production solution directly.

## 2. Approach Overview

- Embed CKB Light Client inside `fiber-ffi`;
- Add a local RPC compatibility layer between Fiber and Light Client;
- Keep Fiber's existing call patterns unchanged while Light Client handles syncing and verifying on-chain data;
- Adopt a "Prepare CKB -> Start Fiber" client startup lifecycle;
- Cover benefits alongside trade-offs such as initial sync time, RPC capability differences, and mobile resource usage;
- Explain why performance constraints still require an optional online RPC reference for certain edge cases;
- Clarify engineering compromises in the current implementation and that it has not yet undergone full production validation.

## 3. Implementation Details: How Fiber Connects to Light Client

- How `fiber-ffi` starts, owns, and stops the Light Client;
- How it connects to CKB peers, verifies headers, and syncs scripts required by Fiber;
- How the local RPC gateway translates Light Client data into CKB RPC responses expected by Fiber;
- How Fiber switches to the local gateway at startup and the full Prepare/Cancel/Start/Stop lifecycle;
- How wallet history start height discovery, data readiness, transaction verification, and broadcast are handled;
- How untracked peer funding inputs during dual-funded opens are addressed today.

## 4. Using `fiber-demo-cli`

- Purpose, build flags, and required config for `tools/fiber-demo-cli`;
- Embedding Fiber via `rlib` and the typed `fiber_ffi::native::FiberNode` interface;
- Deriving the Funding address and discovering the wallet history scan start height on first run;
- Preparing CKB, monitoring sync progress (or cancelling preparation if needed), and starting Fiber;
- Checking readiness, balances, and node status;
- Reusing persisted Light Client data on subsequent restarts;
- What this demo currently proves—and what it does not yet prove.

## 5. Testing

- Coverage of current unit tests and the E2E smoke test;
- Using multiple CKB peers to verify header sync and script scanning;
- Proving Fiber startup does not depend on the full-node HTTP RPC configured in `ckb.rpc_url`;
- Existing lifecycle coverage (`Prepare` / `Cancel` / `Start` / `Query` / `Stop`);
- Remaining test coverage needed: channel open/close, dual funding, chain reorgs, failure recovery, and long-running soak tests.

## 6. Challenges and Future Improvements

### 6.1 Current Challenges

- Light Client cannot directly cover every CKB RPC used by Fiber;
- "Data does not exist" vs. "data not yet synced" is hard to express cleanly under traditional RPC semantics;
- Balancing wallet history scan duration against completeness/safety;
- Tension between Fiber's RPC timeouts and Light Client's on-demand fetching;
- Edge cases around dual funding, transaction broadcast status semantics, and client lifecycle management.

### 6.2 Potential Improvements on the Fiber Side

- Abstract CKB chain data access behind a pluggable data-source trait;
- Make Fiber aware of Light Client sync progress and readiness;
- Provide startup flows and status feedback better suited for client apps;
- Improve dual-funding and transaction tracking flows.

### 6.3 Potential Improvements on the CKB Light Client Side

- Provide more stable, embeddable Rust library APIs and per-instance lifecycle management;
- Expose clearer script sync coverage ranges and readiness state;
- Improve on-demand fetching, transaction relay diagnostics, and timeout controls;
- Optimize mobile peer management, storage, bandwidth, battery consumption, and background recovery.

### 6.4 Next Steps

- Add full E2E tests for real channel lifecycles, chain reorgs, and failure recovery;
- Measure mobile startup time, disk usage, bandwidth, memory, and battery impact;
- Clarify which issues belong in the FFI adapter layer versus upstream Fiber or CKB Light Client improvements.
