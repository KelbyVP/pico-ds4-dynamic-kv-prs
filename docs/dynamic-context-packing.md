# Dynamic Context Packing and High-Concurrency Throughput for `pico-ds4` on 4x DGX Spark

## 1. Problem Statement

On a four-node NVIDIA DGX Spark cluster (128 GiB unified memory per node, RoCE ring, ~89 GiB per rank for DeepSeek-V4.1-Flash weights and runtime buffers), roughly 28–32 GiB per node remains for KV cache and session snapshots.

With static fixed-size KV slots (`--slots` + `--big-slots`):
- Sizing every slot for 512K–1M context limits concurrency to 8–16 active seats, leaving most of the wide-step compute budget (`DSGB10_WIDE=640`) idle during agent workloads where most requests live in 32K–128K tokens.
- Sizing every slot for 64K–128K context increases concurrency but rejects legitimate 256K–1M long-context tasks.

## 2. Two-Layer Architecture

We solve this across two clean boundaries:

```text
  Ticket / Agent Request
          |
          v
  +----------------------------------------------------------+
  | Scheduler (Door / Admission Layer)                       |
  | - Estimates working-set ContextTokens (32K .. 1M)        |
  | - Converts ContextTokens to power-of-2 64K KV units      |
  |   (1, 2, 4, 8, or 16 units)                              |
  | - Packs concurrent seats within card cap and kv_units    |
  +----------------------------------------------------------+
          |  OpenAI-compatible /v1/chat/completions
          v
  +----------------------------------------------------------+
  | pico-ds4 Engine (--slots 112 --kv-units 144)             |
  | - Single contiguous KV pool of N 64K-token units         |
  | - Binary buddy allocator (engine/server/buddy.h)         |
  |   assigns aligned power-of-2 spans [base, base + span)   |
  | - Dynamic bind_slot / release / eviction / coalescing    |
  | - Large-span head-of-wait guard prevents starvation      |
  | - 1M-context batched warm prefill + min batch quantum    |
  +----------------------------------------------------------+
```

### Memory Budget on 4x DGX Spark (`--slots 112 --kv-units 144 --keep-gib 12`)

- **Aggregate live KV capacity:** 144 units x 64K tokens = **9.216M tokens** across up to **112 concurrent slots**.
- **Measured headroom under heavy load:** `4.3–6.2 GiB` `MemAvailable` on every Spark at 63–64 active 40K–144K sessions (with `DSGB10_PF_DENSE_FP4=15` freeing `+0.6 GiB` VRAM and `0–50 MiB` swap; `~7 GiB` `MemAvailable` and `0 MiB` swap under lighter load).
- **Typical mixed agent packing:** 60–90 concurrent 64K–128K coding/research turns alongside multiple 256K–512K long-context sessions, with zero manual slot partitioning.

## 3. Atomic Upstream PR Stack

All changes are split into independent, reviewable PR branches based on `3448989` (Wave 12 `spark-max`; PR 2 builds on PR 1) and opened upstream against `bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark`:

| PR | Upstream | Branch | Summary | Verification |
|---|---|---|---|---|
| **PR 1** | [#14](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/14) | `pr1-engram-wide-pad-fix` | Fix multi-rank Engram row-count divergence on wide steps (`engram_pad_rows` matching `spec_body_rows(R)` unless golden/dump flags are set) and replicate the last active token into pad rows in `launch_batch` / `launch_spec_batch` instead of token 0. | `wave12_invariants_test` (all `R=1..640`, exact vs padded), `spec_batch_test` (39.9M checks, 0 failed) |
| **PR 2** | [#15](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/15) | `pr2-dynamic-buddy-kv-pool` | Builds on PR 1; add `--kv-units` binary buddy allocator (`engine/server/buddy.h`), per-slot span binding (`bind_slot` + `ops::reset_unit_state` clearing `g_rep_init` and all 4 `dsml_state` lanes), strict CLI/bounds validation, `span > nunits` rejection with `kContext`, large-span head-of-`wait_` anti-starvation guard, `trial_freed` victim tracking + `trial_buddy` rollback on `ls < 0`, and deferred `buddy_.free_slot` after GPU `state()` returns. | `buddy_test` (48,000-step brute-force feasibility oracle across 12 pool sizes, unaligned-hole and oversized-span tests; CTest registered) |
| **PR 3** | [#16](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/16) | `pr3-fix-batch-start-inplace-fork-crash` | Fix live `serve.cpp:try_batch_start` crash when an existing live session and one or more forks of it enter the same batch (`seen_base` + `!seen_sid.count(h.base_session_id)`, stopping `kStDrop` from destroying the end snapshot before `kStRestoreEnd` -> `die("state: session N has no end snapshot")`). | Verified under concurrent identical-prefix stress (`bench_speed_quality.py`, 0 crashes) |
| **PR 4** | [#17](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/17) | `pr4-warm-batch-prefill-and-min-quantum` | Extend `prefill_batch` / `attention_p_batch` from 16K to 1M context via chunked `attn::index_fused` + `L==20` `p.pool` + `reindex(L)` scan, lower warm batch prefill floor to 64 tokens, and add opt-in `DSGB10_BATCH_MIN_MS` (default `0.0`) to prevent short warm arrivals from breaking decode batches after 3–7 steps. | Multi-rank live warm-prefill + decode throughput benchmark, 0 DSML leaks |
| **PR 5** | [#18](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/18) | `pr5-early-prefix-snapshots` | Add early 1K and 2K prefix snapshots (`kSnapPos`) so short shared system prompts (agent tool schemas, repo headers) reuse KV prefixes without recomputing from token 0. | Live prefix-reuse telemetry (`reused 1024 (snapshot)` / `2048`) |
| **PR 6** | [#19](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/19) | `pr6-dsfront-prometheus-metrics` | Add Prometheus `/metrics` (`Cache-Control: no-store`) to `dsfront` using `axum::http::Extensions` (never 500s without `ConnectInfo`), count `WaitingGuard` only after auth and validation, use non-undercounting atomic active-guard transitions, count phase-2 wrap tokens, and cancel in-flight engine streams promptly on client disconnect (`tokio::select!` on `tx.closed()`). | `cargo test --release` (56/56 pass, including plain `axum::serve` auth + rejected-request accounting tests) |
| **PR 7** | [#20](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/20) | `pr7-dsfront-loopback-noauth-and-yield-zero` | Enforce loopback-only listen addresses in `dsfront` and `service.sh` when `--api-key-file` is omitted (requiring explicit `--allow-no-auth` for non-loopback and rejecting `--listen` overrides in `DSGB10_FRONT_ARGS` when `KEY` is empty), fix base-10 `DSGB10_YIELD_IDLE_S=0` parsing, and preserve bash 4.3 array safety. | `cargo test --release` (53/53 pass) + `bash -n service.sh` + CLI exit-2 check |
| **PR 8** | [#21](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/21) | `pr8-loopguard-agent-tuning` | Tune `dsfront` `LoopGuard` (`frontend/src/guard.rs`) thresholds (`identical = 512`, skip all-identical n-gram false positives) for long structured tool-call outputs and agent diffs without false-positive stream cuts. | `cargo test --release` (53/53 pass) + live coding/tool-call regression suite |
| **PR 9** | [#22](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/22) | `pr9-switched-4spark-fabric-wiring` | Add 4-Spark switched RoCEv2 fabric support (`fleet/switched-4spark.conf`, `docs/switched-fabric.md`, `engine/comm/check_fabric.sh`): single 200G QSFP56 cable per Spark via 400G->2x200G breakout DACs exposing both ConnectX-7 PCIe Gen5 x4 domains (`rocep1s0f1` + `roceP2p1s0f1`), `DSGB10_RING_DIRECT=2` configuration, RouterOS/Netplan checklist, and automated 4-rank pre-flight RoCE + `ring_test` gate. | `bash -n check_fabric.sh`, live 4-Spark switched fabric pass + `--ring-log` gate tests |
| **PR 10** | [#25](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/pull/25) | `pr10-wide-compressor-emit-and-paused-coalesce` | Replace per-16-row `compressor_emit` loop in wide decode steps with a single full-`R` launch using a race-free `carry_slots_kernel` (only the last 16 rows of each contiguous session run write `pos & 15`, safe for 64-row copy steps), and add a bounded 4 ms warm-arrival coalesce probe when decode flights are paused. | `slot_tests` (3,145 checks, 0 differ — including 64-row single-session & 20-row multi-session wide tests) |

## 4. Benchmark Methodology and Results (Speed + Quality)

> **Workload context (not comparable to synthetic short-prompt decode benchmarks):** Upstream Wave 12 reaches `1,500+ tok/s` on synthetic short-context decode benchmarks. Every row below measures **end-to-end wall-clock throughput on live 64-seat production multi-agent coding, review, and research sessions** (averaging 40K–144K+ tokens of context per active session, continuous multi-turn warm/cold prefills, tool-calling loops, and live quality probes: `12` greedy math prompts, `12` multi-tool JSON schema prompts = `24` tool calls, and `13` coding/reasoning checks). Compare rows **within this table** to measure the before/after lift of these PRs on heavy long-context agent traffic.

### Speed & Concurrency Progression (4x DGX Spark, DeepSeek-V4.1-Flash)

| Configuration | Active Seats | Wall-Clock Decode (tok/s) | In-Batch Decode (avg / peak) | Cold Prefill (tok/s) | Effective Prefill (tok/s) | Swap |
|---|---:|---:|---:|---:|---:|---:|
| Baseline (`lossless`, `slots=64`, `kv_units=112`, `top_p=0.95`) | ~40–44 | ~430 steady (278.6 post-restart) | — | 10.87K | ~31K steady (14.4K post-restart) | 0 MiB |
| Exp 1A (`max-speed`, `--slots 112 --kv-units 144`) | ~40–57 (peak 66) | 561–608 steady (456.9 post-restart) | — / 885.8 peak | 15.44K (+42%) | 134K steady (26.9K post-restart) | 0 MiB |
| Exp 1B (Door `cap=96, kv_units=128, top_p=1.0`) | 48 | 531.3 (probe mix, 40.5 req/min) | 575–661 | 15.44K (+42%) | 33.2K live / 19.8K probe mix | 0 MiB |
| Exp 1C (Door `kv_units=200` dynamic multiplexing, 64 seats) | 62–64 | 620.6 (+44.3%, 46.5 req/min) | 671 / 822 | 15.44K (+42%) | 40.1K live / 26.0K probe mix | 0–31 MiB |
| Exp 2 (PR1–PR8 + `DSGB10_BATCH_MIN_MS=2500` + 1M warm `batch_prefill_packed` + `FUSE_STRIPS=2` + calibrated `WIDE_COST`) | 61–64 | 680.6 probe mix / 689.6 pure live (+58.3% to +60.4%, 60.4 req/min) | 786.4 / 886.0 (`avg_steps=14.47`) | 15.17K avg / 15.88K peak (`n=58`, +40% to +46%) | 32.3K–32.8K (`69` packed warm prefills, 4–11 reqs/call up to `3,532 tok/s`) | 0–42 MiB (`4.1–6.2 GiB` avail) |
| **Exp 3B (PR1–PR10: full-`R` `compressor_emit` + 4ms paused coalesce + `PF_DENSE_FP4=15`)** | **63–64** | **667.2 probe mix / 654.4 pure live (+52–55%, 72.7 req/min +79.5%)** | **794.5 / 885.1** (`avg_steps=14.69`, `n=87`) | **15.36K avg / 15.90K peak** (`n=20`, +41% to +46%) | **48.0K probe mix (+54.9%) / 32.7K live (`71` packed warm prefills)** | **0–50 MiB** (`4.3–6.2 GiB` avail, +0.6 GiB VRAM freed) |

### Quality Gates (Verified on Final Exp 2 & Exp 3B Builds)

- **Tool calling:** **24/24** valid JSON tool calls on both Exp 2 (`10.9s` avg, down 18% from `13.26s` in Exp 1C) and Exp 3B, **0 truncated**, **0 DSML token leaks**.
- **Accuracy & reasoning:** **13/13** accuracy suite pass (100%) on Exp 2 and **12/13** (`1` length-capped) on Exp 3B, **12/12** math checks pass, **0 CJK bleed** (`gumbel_t1_p1_zero_cjk_5x`), non-empty thinking reserve, strict JSON schema compliance.
- **No lossy shortcuts:** `DSGB10_WIDE_FP4=0`, no `RELAX_P`, no `MOE_PRUNE`.

### Production Flags & Scheduler Tuning

Paired with the 10 engine/frontend PRs above, our production 4x DGX Spark launch uses:
- Engine flags: `--max-ctx 1048576 --slots 112 --kv-units 144 --keep-gib 12`, `DSGB10_RING_DIRECT=2`, `DSGB10_WIDE=640`, `DSGB10_WIDE_FP4=0`, `DSGB10_WIDE_COST=24,2.2,135,0.32`, `DSGB10_WIDE_THRESH=0.08`, `DSGB10_DRAFT_WIDE_ND=64:4,80:3`, `DSGB10_BATCH_PREFILL=4096,2`, `DSGB10_BATCH_PREFILL_MAXLEN=4096`, `DSGB10_BATCH_PREFILL_MINTOK=64`, `DSGB10_BATCH_MIN_MS=2500`, `DSGB10_PF_FUSE_STRIPS=2`, `DSGB10_PF_DENSE_FP4=15` (`+0.6 GiB` VRAM freed).
- Frontend flags: `--top-p 1.0 --thinking --thinking-reserve 8192 --thinking-reserve-min 2048`.
- Fleet scheduler side: dynamic `kv_units=200` multiplexing admission (packing 61–64 live seats) and routing research jobs onto a lighter client harness (`pi`) to keep request completion rates high (`72.7 req/min`, +79.5% vs baseline).
