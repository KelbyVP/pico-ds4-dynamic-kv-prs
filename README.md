# `pico-ds4` Dynamic KV Pool, Bugfixes, and High-Concurrency PR Stack

Independent, standalone-tested PR branches and architectural write-up for running **DeepSeek-V4.1-Flash** across 4x NVIDIA DGX Spark (128 GiB unified memory per node, RoCE ring) under heavy multi-agent concurrency (60–90+ simultaneous sessions, mixed 32K–1M contexts, 0 MiB swap).

Built on commit [`3448989`](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/commit/3448989b4fb78aaf6139077846be719c1f7491a7) of `bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark` (Wave 12 `spark-max`), forked from Patrick Moorhead's `Picom-code/pico-dgx-ds4` (`dsgb10`) and Andy Shu's `blaesus/dsgx10`.

## Architecture & Switched Fabric Write-Ups

- [`docs/dynamic-context-packing.md`](docs/dynamic-context-packing.md) — Two-layer scheduler + dynamic buddy KV pool architecture, memory budget, quality gates, and live throughput progression.
- [`ds41f-4xgx10-switchless/docs/switched-fabric.md`](ds41f-4xgx10-switchless/docs/switched-fabric.md) — Single-cable-per-Spark 4x DGX Spark switched RoCEv2 wiring (400G QSFP-DD switch + 2x200G breakout DACs), `fleet/switched-4spark.conf`, `DSGB10_RING_DIRECT=2`, switch/Netplan checklist, and pre-flight fabric check.

## Atomic PR Branches

Every branch below is based cleanly on `base-3448989` (with PR 2 building on PR 1), builds and passes its tests standalone, and contains zero deployment-specific paths or hostnames. `integrated-all-prs` combines all 10 PRs into a single tested tree. All 10 PRs are also open upstream against `bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark` ([open PRs](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pulls/KelbyVP)).

| # | Upstream PR | Branch | Scope | Problem Solved | Standalone Verification |
|---|---|---|---|---|---|
| 1 | [#14](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/14) | `pr1-engram-wide-pad-fix` | `engine/model/spec_batch.h`, `engine/model/impl.h`, `engine/model/model.cu`, `engine/model/spec.cu`, `engine/model/tests/wave12_invariants_test.cu` | Fixes multi-rank Engram row-count divergence on wide steps (`engram_pad_rows` matching `spec_body_rows(R)`) and stops pad rows in `launch_batch` / `launch_spec_batch` from reading token 0 instead of the last active token. | `spec_batch_test` (39.9M checks, 0 failed) + `wave12_invariants_test` (all `R=1..640`) |
| 2 | [#15](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/15) | `pr2-dynamic-buddy-kv-pool` | `engine/server/buddy.h`, `engine/server/serve.cpp`, `engine/server/cmd.{h,cpp}`, `engine/server/main.cpp`, `engine/model/{impl.h,model.h,model.cu,ops.h,sample.cu,spec.cu}`, `engine/server/tests/buddy_test.cpp` | Builds on PR 1; replaces rigid static slot splits with a `--kv-units` binary buddy KV unit pool (`112` slots sharing `144` x `64K` units = `9.216M` tokens), resets per-slot `g_rep_init` and all 4 `dsml_state` lanes on bind, validates bounds (`span > nunits` -> `kContext`), prevents large-span starvation, adds `trial_freed` victim tracking + `trial_buddy` rollback on `ls < 0`, and defers `buddy_.free_slot` until GPU `state()` completes. | `buddy_test` (48,000-step brute-force feasibility oracle across 12 pool sizes, unaligned-hole & oversized-span tests; CTest registered) |
| 3 | [#16](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/16) | `pr3-fix-batch-start-inplace-fork-crash` | `engine/server/serve.cpp` | Fixes a live crash in `try_batch_start` when an existing session and a fork of that session enter the same batch (`seen_base` + `!seen_sid.count(h.base_session_id)`, stopping `kStDrop` from destroying the end snapshot before `kStRestoreEnd` -> `die("state: session N has no end snapshot")`). | Concurrent identical-prefix stress test (`0` crashes) + `spec_batch_test` |
| 4 | [#17](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/17) | `pr4-warm-batch-prefill-and-min-quantum` | `engine/model/prefill.cu`, `engine/server/serve.cpp` | Extends `prefill_batch` / `attention_p_batch` from 16K to 1M context via chunked `attn::index_fused` + `L==20` `p.pool` + `reindex(L)`, lowers warm batch prefill floor to `64` tokens, and adds opt-in `DSGB10_BATCH_MIN_MS` (default `0.0`) so tiny warm arrivals do not break high-seat decode batches after 3–7 steps. | Multi-rank live warm-prefill + decode throughput benchmark, `0` DSML leaks |
| 5 | [#18](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/18) | `pr5-early-prefix-snapshots` | `engine/server/serve.cpp` | Adds `1024` and `2048` token prefix snapshots (`kSnapPos`) so short shared system prompts (tool schemas, repo headers) reuse KV state immediately. | Live prefix-reuse telemetry (`reused 1024 (snapshot)` / `2048`) |
| 6 | [#19](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/19) | `pr6-dsfront-prometheus-metrics` | `frontend/src/server.rs`, `frontend/src/gate.rs`, `frontend/src/main.rs` | Adds Prometheus `/metrics` with `Cache-Control: no-store`, uses `axum::http::Extensions` (never 500s without `ConnectInfo`), counts `WaitingGuard` only after auth and validation, uses non-undercounting atomic active-guard transitions, counts phase-2 wrap tokens, and cancels in-flight engine streams promptly on client disconnect (`tokio::select!` on `tx.closed()`). | `cargo test --release` (56/56 pass) |
| 7 | [#20](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/20) | `pr7-dsfront-loopback-noauth-and-yield-zero` | `frontend/src/main.rs`, `engine/server/service.sh` | Enforces loopback-only listen addresses in `dsfront` and `service.sh` when `--api-key-file` is omitted (requiring explicit `--allow-no-auth` for non-loopback, rejecting `--listen` overrides in `DSGB10_FRONT_ARGS` when `KEY` is empty), fixes base-10 parsing of `DSGB10_YIELD_IDLE_S=0`, and preserves bash 4.3 compatibility. | `cargo test --release` (53/53 pass) + `bash -n service.sh` |
| 8 | [#21](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/21) | `pr8-loopguard-agent-tuning` | `frontend/src/guard.rs` | Tunes `dsfront` `LoopGuard` thresholds (`identical = 512`, skip all-identical n-gram false positives) for long structured tool calls and agent code diffs without false-positive mid-stream cuts. | `cargo test --release` (53/53 pass) + live coding/tool-call regression suite |
| 9 | [#22](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/22) | `pr9-switched-4spark-fabric-wiring` | `fleet/switched-4spark.conf`, `docs/switched-fabric.md`, `engine/comm/check_fabric.sh` | Adds 4-Spark switched RoCEv2 wiring support alongside switchless `homelab.conf`: single 200G QSFP56 cable per Spark into a 400G QSFP-DD switch via 2x200G breakout DACs exposing both ConnectX-7 PCIe Gen5 x4 domains (`rocep1s0f1` + `roceP2p1s0f1`), `NEXT_DEV==PREV_DEV` / `NEXT_IP==PREV_IP` fleet template, `DSGB10_RING_DIRECT=2` guidance, CRS804-4DDQ-hRM + Netplan setup, and an automated 4-rank pre-flight RoCE fabric health + `ring_test` gate. | `bash -n check_fabric.sh`, live 4-Spark switched fabric pass + `--ring-log` gate tests |
| 10 | [#25](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/25) | `pr10-wide-compressor-emit-and-paused-coalesce` | `engine/attn/compressor.cu`, `engine/attn/tests/slot_tests.cu`, `engine/model/model.cu`, `engine/server/serve.cpp` | Replaces the per-16-row `compressor_emit` loop in wide decode steps with a single full-`R` launch using a race-free `carry_slots_kernel` (only the last 16 rows of each contiguous session run write `pos & 15`, safe even for 64-row single-session copy steps), and allows a bounded 4 ms warm-arrival coalesce probe when decode flights are paused. | `slot_tests` (3,145 checks, 0 differ — including 64-row single-session and 20-row multi-session wide `compressor_emit`) + `spec_batch_test` + `wave12_invariants_test` |

## Verified Live Throughput & Quality Summary (Heavy Long-Context Multi-Agent Workload)

> **Note on workload shape:** Upstream Wave 12 reaches `1,500+ tok/s` on synthetic short-context decode benchmarks. The table below measures **end-to-end wall-clock throughput on live 64-seat multi-agent coding, review, and research sessions** averaging 40K–144K+ token contexts with continuous multi-turn prefills and tool loops. Compare before vs. after on this same long-context workload (**+52–60% wall-clock decode lift**, **794.5 avg / 885.1 peak tok/s** in-batch decode, **+41–46% cold prefill / +55% probe-mix effective prefill**, **+79.5% completed requests/min (`72.7 req/min`)**, **-18% tool-call latency**, and **+0.6 GiB VRAM freed**).

| Configuration | Active Seats | Decode (tok/s) | Cold Prefill (tok/s) | Effective Prefill (tok/s) | Quality Gate | Swap |
|---|---:|---:|---:|---:|---|---:|
| Baseline (`lossless`, `slots=64`, `kv_units=112`, `top_p=0.95`) | ~40–44 | ~430 steady | 10.87K | ~31K steady | `24/24` tools, `12/12` math, `0` DSML | 0 MiB |
| Exp 1A (Wave 12 `max-speed`, `slots=112`, `kv_units=144`) | ~40–57 (peak 66) | 561–608 steady (886 peak) | 15.44K (+42%) | 134K steady | `24/24` tools, `12/12` math, `0` CJK, `0` DSML | 0 MiB |
| Exp 1C (`kv_units=200` admission, 64 live seats) | 62–64 | 620.6 wall-clock (671 avg / 822 peak in-batch) | 15.44K | 40.1K live | `24/24` tools, `12/12` math, `0` DSML | 0–31 MiB |
| Exp 2 (Integrated PR1–PR8 + `DSGB10_BATCH_MIN_MS=2500` + 1M warm `batch_prefill_packed` + `FUSE_STRIPS=2` + calibrated `WIDE_COST`) | 61–64 | 680.6–689.6 wall-clock (+58% to +60%; 786.4 avg / 886.0 peak in-batch, 60.4 req/min) | 15.17K avg / 15.88K peak (+40% to +46%) | 32.3K–32.8K (`69` packed warm prefills, 4–11 reqs/call up to 3.5K tok/s) | `13/13` accuracy, `24/24` tools (`10.9s` avg), `12/12` math, `0` DSML, `0` CJK | 0–42 MiB |
| **Exp 3B (PR1–PR10: full-`R` `compressor_emit` + 4ms paused coalesce + `PF_DENSE_FP4=15`)** | **63–64** | **654.4–667.2 wall-clock (+52–55%; 794.5 avg / 885.1 peak in-batch across 87 batches, 72.7 req/min)** | **15.36K avg / 15.90K peak (+41% to +46%)** | **48.0K probe-mix (+55%) / 32.7K live (`71` packed warm prefills)** | **`24/24` tools, `12/12` math, `12/13` (`1` length-capped), `0` DSML, +0.6 GiB VRAM freed** | **0–50 MiB** |

All runs keep `DSGB10_WIDE_FP4=0` and disable every lossy shortcut (`RELAX_P`, `MOE_PRUNE`).

### Key Production Tuning Flags (4x DGX Spark, Switched RoCEv2)

```text
--max-ctx 1048576 --slots 112 --kv-units 144 --keep-gib 12
DSGB10_RING_DIRECT=2 DSGB10_WIDE=640 DSGB10_WIDE_FP4=0
DSGB10_WIDE_COST=24,2.2,135,0.32 DSGB10_WIDE_THRESH=0.08 DSGB10_DRAFT_WIDE_ND=64:4,80:3
DSGB10_BATCH_PREFILL=4096,2 DSGB10_BATCH_PREFILL_MAXLEN=4096 DSGB10_BATCH_PREFILL_MINTOK=64
DSGB10_BATCH_MIN_MS=2500 DSGB10_PF_FUSE_STRIPS=2 DSGB10_PF_DENSE_FP4=15
dsfront: --top-p 1.0 --thinking --thinking-reserve 8192 --thinking-reserve-min 2048
```

## Build & Test Commands

```bash
# C++ / CUDA engine + unit tests (on DGX Spark / SM121)
cd ds41f-4xgx10-switchless/engine
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target dsgb10_rank spec_batch_test wave12_invariants_test buddy_test slot_tests -j8
./build/server/buddy_test
./build/model/spec_batch_test
./build/model/wave12_invariants_test
./build/attn/slot_tests

# Rust frontend (dsfront)
cd ds41f-4xgx10-switchless/frontend
cargo test --release
```
