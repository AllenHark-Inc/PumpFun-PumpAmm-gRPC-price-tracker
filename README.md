# AllenHark Pump Live — Real-time pump.fun + PumpSwap Price Tracker

> Live Solana memecoin pricing via Yellowstone gRPC + JSON-RPC, with a colored TUI for the firehose and two focused CLIs for tracking a single token or pool.
>
> Maintained alongside [allenhark.com](https://allenhark.com).

[English](#english) · [中文](#中文)

---

## English

### What you get

Three binaries built from one Rust crate:

| Binary | Purpose |
|---|---|
| `solana_pumpfun_token_prices` | Full TUI: live table of the most-recently-traded pump.fun + PumpSwap tokens with prices, source (BC/AMM/MIG), buy/sell arrows, and a top status bar showing gRPC + RPC connection health and data-flow. |
| `track_pumpfun` | Tracks **one** pump.fun bonding-curve token. Pass the token mint; it derives the bonding curve PDA, prints the initial price from RPC, then streams every trade for that mint. |
| `track_pumpswap` | Tracks **one** PumpSwap pool. Pass the pool address; it reads the pool to learn base/quote mints + decimals, then streams every Buy/Sell for that pool. |

All three share the same `config.toml`.

### Prerequisites

- **Rust toolchain ≥ 1.85** (the crate uses edition 2024). Install via [rustup](https://rustup.rs/) if needed:
  ```sh
  rustup install stable
  rustup default stable
  ```
- **A Yellowstone gRPC endpoint + x-token.** Providers: Triton One, Helius LaserStream, Shyft, ChainStack, or your own Geyser plugin. Any provider speaking the standard Yellowstone proto works.
- **A Solana JSON-RPC endpoint.** The public `https://api.mainnet-beta.solana.com` works for light testing but will rate-limit you quickly — for real use, use Helius/QuickNode/Triton.

### Build

```sh
git clone <this repo>
cd solana_pumpfun_token_prices
cargo build --release
```

Binaries land in `target/release/`. First build pulls a large dependency tree (~2 minutes); subsequent builds are seconds.

### Configure

Copy and edit:

```sh
cp config.toml.example config.toml
$EDITOR config.toml
```

Minimal `config.toml`:

```toml
[grpc]
endpoint   = "https://your-yellowstone-endpoint:10000"
x_token    = "YOUR_X_TOKEN"
commitment = "processed"            # processed | confirmed | finalized

[rpc]
endpoint   = "https://api.mainnet-beta.solana.com"
timeout_ms = 8000

[tracker]
lru_capacity = 200                  # only used by the full TUI

[display]
max_rows   = 40                     # only used by the full TUI
refresh_ms = 250
flash_ms   = 300

[logging]
file  = "tracker.log"
level = "info"
```

`config.toml` is in `.gitignore` so your credentials never get committed.

### Run

#### 1. Full TUI (`solana_pumpfun_token_prices`)

```sh
./target/release/solana_pumpfun_token_prices
# or with a non-default config path:
./target/release/solana_pumpfun_token_prices --config /path/to/other.toml
```

Top status bar shows:

```
gRPC ● connected (12s)   RPC ok 14 · err 0 · inflight 0   data 837 total · last 0s ago
```

Keys: `q` / `Esc` / `Ctrl-C` quit · `↑ ↓` move · `PgUp PgDn` page · `g G` top/bottom · `s` cycle sort (recency → price↓ → age↑).

Logs go to `tracker.log` (never stdout while the TUI is running).

#### 2. Single pump.fun token (`track_pumpfun`)

```sh
./target/release/track_pumpfun <MINT>
```

**Example — tracking an actively trading pump.fun mint:**

```sh
./target/release/track_pumpfun 2Tq997ZehVWa3qNJ6KQLRo5FKp4SAqvs1jKaAyrcpump
```

Output:

```
tracking pump.fun mint        : 2Tq997ZehVWa3qNJ6KQLRo5FKp4SAqvs1jKaAyrcpump
              bonding curve : 6HQAyN6xjsempoUGUndURw8BKhNp6EzW3PuTGuhDBLuB
[16:54:12] INITIAL  complete=false  vqr=30123456789  vtr=999876543210000  price=3.012e-8  quote=SOL (implicit)  layout=73B
[16:54:12] subscribing to Yellowstone for trades…
[16:54:14] subscription established
[16:54:15] TRADE   BUY  ▲  price=3.015e-8  vqr=30150000000  vtr=999000000000000  qty=876543210  by=DemoSigner1111…
[16:54:18] TRADE   SELL ▼  price=3.013e-8  vqr=30133000000  vtr=999450000000000  qty=450000000  by=AnotherUser22…
```

How to find a pump.fun mint to test with:

- Open [pump.fun](https://pump.fun), click any active token, the URL ends with the mint pubkey (`pump.fun/<MINT>`).
- Or check Solscan / DexScreener trending lists.
- pump.fun mints almost always have the `pump` suffix (the program vanity-generates them).

#### 3. Single PumpSwap pool (`track_pumpswap`)

```sh
./target/release/track_pumpswap <POOL>
```

**Example:**

```sh
./target/release/track_pumpswap 5HhwAfPe…<full pool pubkey>
```

Output:

```
tracking PumpSwap pool        : 5HhwAfPe…
              base mint     : 9xQeWvG…pump (PNUT, 6 decimals)
              quote mint    : So11111111111111111111111111111111111111112 (SOL, 9 decimals)
[16:55:00] subscribing to Yellowstone for swaps…
[16:55:02] subscription established
[16:55:04] SWAP    BUY  ▲  price=0.000412 SOL/PNUT  qty 1024.000000 PNUT for 0.422 SOL  by=…
[16:55:11] SWAP    SELL ▼  price=0.000409 SOL/PNUT  qty 250.000000 PNUT for 0.102 SOL  by=…
```

> **`track_pumpswap` needs the POOL address, not the mint.** Pool ≠ mint. To find a pool:
> 1. Find the token on [DexScreener](https://dexscreener.com/solana) — the PumpSwap pool link shows the pool pubkey in the URL.
> 2. Or look up the mint on Solscan, open the token, and find the PumpSwap pool address in the "Markets" tab.
> 3. If you pass a mint by mistake the binary will tell you with a clear error:
>
> ```
> Error: <addr> is not a PumpSwap Pool account (data 0 bytes, first 8 bytes [<<8B]).
>        Expected discriminator [241,154,109,4,17,177,109,188].
>        Make sure you passed the POOL address, not a mint address.
> ```

### Test cases (smoke checks)

Run these in order to verify your setup. Each is independent.

1. **Build & unit tests:**
   ```sh
   cargo test --lib
   ```
   Expect: `8 passed`. No network needed.

2. **Config load (no network):**
   ```sh
   ./target/release/solana_pumpfun_token_prices --config /tmp/does-not-exist.toml
   ```
   Expect a clean error chain `read config /tmp/does-not-exist.toml`.

3. **CLI shape (no network):**
   ```sh
   ./target/release/track_pumpfun
   ./target/release/track_pumpfun --help
   ./target/release/track_pumpswap
   ```
   Expect usage lines on `--help` and a missing-argument error otherwise.

4. **pump.fun live track (network):**
   ```sh
   ./target/release/track_pumpfun 2Tq997ZehVWa3qNJ6KQLRo5FKp4SAqvs1jKaAyrcpump
   ```
   Expect within ~5s an `INITIAL` line with non-zero `vqr` and `vtr`, then `TRADE` lines as the token trades.

5. **PumpSwap live track (network):**
   ```sh
   ./target/release/track_pumpswap <YOUR_POOL_PUBKEY>
   ```
   Expect a header showing both mints + decimals, then `SWAP` lines.

6. **Full TUI (network):**
   ```sh
   ./target/release/solana_pumpfun_token_prices
   ```
   Expect the status bar to flip from `⟳ connecting` (yellow) → `● connected` (green) and `data` to start ticking within a few seconds.

### Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `INITIAL no bonding curve account yet` | The mint isn't a pump.fun bonding-curve token, or hasn't been initialized | Verify the mint ends with `pump` and is live on pump.fun |
| `INITIAL bonding curve account present but failed to decode` | Layout mismatch (very rare after the tolerant decoder) | Open an issue with the mint pubkey |
| `Error: … is not a PumpSwap Pool account` | You passed a mint or wrong account type | Pass the POOL address; see "How to find a pool" above |
| TUI shows `✕ backoff in 1s — invalid x-token` | Bad `[grpc] x_token` | Check your provider's dashboard |
| TUI shows `gRPC ✕ backoff` repeatedly | DNS/TLS/cert issue with endpoint URL | Make sure `endpoint` has full URL including `https://` and port |
| TUI shows `data waiting · 0 total` for >30s | gRPC connected but no traffic | Likely an upstream filter issue; try `commitment = "confirmed"` to relax |
| `cargo build` complains about edition 2024 | Toolchain too old | `rustup update stable` |

### Architecture in one paragraph

`grpc.rs` subscribes to Yellowstone (transactions filter on both program IDs) and decodes Anchor self-CPI events from inner instructions. Events flow over an `mpsc<DecodedEvent>` into `tracker.rs`, which owns the canonical state (LRU rows, pool→mints cache, decimals cache) and publishes `Vec<TokenRow>` snapshots via `tokio::sync::watch`. `rpc.rs` is a worker that resolves unknown mints (decimals + Metaplex symbol) and PumpSwap pools on demand. `tui.rs` reads the watch and renders ratatui. All three workers also write to a shared `Arc<Mutex<Status>>` that the TUI top bar reads. The two `track_*` binaries skip the tracker + TUI and just print to stdout. See `CLAUDE.md` for more.

### License

MIT — see `LICENSE`.

---

## 中文

### 它能做什么

一个 Rust crate 编译出三个二进制：

| 二进制 | 用途 |
|---|---|
| `solana_pumpfun_token_prices` | 完整 TUI：实时表格显示最近交易过的 pump.fun + PumpSwap 代币价格，区分 BC / AMM / MIG 来源，配有买卖箭头，顶部状态栏显示 gRPC + RPC 连接状态和数据流动情况。 |
| `track_pumpfun` | 追踪**单个** pump.fun 联合曲线代币。传入 mint，程序自动推导 bonding curve PDA，先 RPC 读初始价，然后实时打印该 mint 的每一笔成交。 |
| `track_pumpswap` | 追踪**单个** PumpSwap pool。传入 pool 地址，程序读取 pool 拿到 base/quote mint 与精度，然后实时打印该 pool 的每一笔买卖。 |

三个二进制共用同一个 `config.toml`。

### 准备工作

- **Rust 工具链 ≥ 1.85**（项目使用 edition 2024）。通过 [rustup](https://rustup.rs/) 安装：
  ```sh
  rustup install stable
  rustup default stable
  ```
- **Yellowstone gRPC 端点 + x-token**。可用的服务商：Triton One、Helius LaserStream、Shyft、ChainStack，或自建 Geyser 插件。任何遵循 Yellowstone 协议的服务商都可以。
- **Solana JSON-RPC 端点**。公网 `https://api.mainnet-beta.solana.com` 适合简单测试,但会很快触发限流——生产环境请使用 Helius / QuickNode / Triton 等。

### 编译

```sh
git clone <本仓库>
cd solana_pumpfun_token_prices
cargo build --release
```

二进制位于 `target/release/`。首次编译会拉很多依赖（约 2 分钟），后续编译只要几秒。

### 配置

```sh
cp config.toml.example config.toml
$EDITOR config.toml
```

最小化的 `config.toml`：

```toml
[grpc]
endpoint   = "https://your-yellowstone-endpoint:10000"
x_token    = "YOUR_X_TOKEN"
commitment = "processed"            # processed | confirmed | finalized

[rpc]
endpoint   = "https://api.mainnet-beta.solana.com"
timeout_ms = 8000

[tracker]
lru_capacity = 200                  # 只有完整 TUI 使用

[display]
max_rows   = 40                     # 只有完整 TUI 使用
refresh_ms = 250
flash_ms   = 300

[logging]
file  = "tracker.log"
level = "info"
```

`config.toml` 已加入 `.gitignore`，不会把凭证提交到 git。

### 运行

#### 1. 完整 TUI

```sh
./target/release/solana_pumpfun_token_prices
# 或指定配置路径：
./target/release/solana_pumpfun_token_prices --config /path/to/other.toml
```

顶部状态栏示例：

```
gRPC ● connected (12s)   RPC ok 14 · err 0 · inflight 0   data 837 total · last 0s ago
```

快捷键：`q` / `Esc` / `Ctrl-C` 退出 · `↑ ↓` 上下移动 · `PgUp PgDn` 翻页 · `g G` 跳到顶/底 · `s` 切换排序（最新 → 价格降序 → 时间升序）。

日志写入 `tracker.log`（TUI 运行期间不会污染标准输出）。

#### 2. 单个 pump.fun 代币

```sh
./target/release/track_pumpfun <MINT>
```

**示例——追踪一个活跃的 pump.fun mint：**

```sh
./target/release/track_pumpfun 2Tq997ZehVWa3qNJ6KQLRo5FKp4SAqvs1jKaAyrcpump
```

输出：

```
tracking pump.fun mint        : 2Tq997ZehVWa3qNJ6KQLRo5FKp4SAqvs1jKaAyrcpump
              bonding curve : 6HQAyN6xjsempoUGUndURw8BKhNp6EzW3PuTGuhDBLuB
[16:54:12] INITIAL  complete=false  vqr=30123456789  vtr=999876543210000  price=3.012e-8  quote=SOL (implicit)  layout=73B
[16:54:12] subscribing to Yellowstone for trades…
[16:54:14] subscription established
[16:54:15] TRADE   BUY  ▲  price=3.015e-8  vqr=30150000000  vtr=999000000000000  qty=876543210  by=DemoSigner1111…
```

如何找一个 pump.fun mint 来测试：

- 打开 [pump.fun](https://pump.fun)，点开任意活跃代币，浏览器地址栏末尾就是 mint pubkey（`pump.fun/<MINT>`）。
- 或者在 Solscan / DexScreener 热门榜里找。
- pump.fun 的 mint 几乎都以 `pump` 结尾（合约通过 vanity 生成）。

#### 3. 单个 PumpSwap pool

```sh
./target/release/track_pumpswap <POOL>
```

**示例：**

```sh
./target/release/track_pumpswap 5HhwAfPe…<完整 pool pubkey>
```

输出：

```
tracking PumpSwap pool        : 5HhwAfPe…
              base mint     : 9xQeWvG…pump (PNUT, 6 decimals)
              quote mint    : So11111111111111111111111111111111111111112 (SOL, 9 decimals)
[16:55:00] subscribing to Yellowstone for swaps…
[16:55:02] subscription established
[16:55:04] SWAP    BUY  ▲  price=0.000412 SOL/PNUT  qty 1024.000000 PNUT for 0.422 SOL  by=…
```

> **`track_pumpswap` 需要的是 POOL 地址，不是 mint。** Pool ≠ mint。如何找 pool：
> 1. 在 [DexScreener](https://dexscreener.com/solana) 找到该代币，PumpSwap 池的链接里就是 pool pubkey。
> 2. 或在 Solscan 打开 mint 详情，在 "Markets" 选项卡里找 PumpSwap pool 地址。
> 3. 如果误传了 mint，程序会清楚地报错：
>
> ```
> Error: <addr> is not a PumpSwap Pool account (data 0 bytes, first 8 bytes [<<8B]).
>        Expected discriminator [241,154,109,4,17,177,109,188].
>        Make sure you passed the POOL address, not a mint address.
> ```

### 测试用例（按顺序冒烟测试）

逐一执行可以验证安装。

1. **编译 + 单元测试**：
   ```sh
   cargo test --lib
   ```
   预期：`8 passed`。无需网络。

2. **配置加载错误路径**（无网络）：
   ```sh
   ./target/release/solana_pumpfun_token_prices --config /tmp/does-not-exist.toml
   ```
   预期看到 `read config /tmp/does-not-exist.toml` 的错误链。

3. **CLI 参数校验**（无网络）：
   ```sh
   ./target/release/track_pumpfun
   ./target/release/track_pumpfun --help
   ./target/release/track_pumpswap
   ```
   预期：`--help` 显示用法行，否则报缺参错误。

4. **pump.fun 实时追踪**（需联网）：
   ```sh
   ./target/release/track_pumpfun 2Tq997ZehVWa3qNJ6KQLRo5FKp4SAqvs1jKaAyrcpump
   ```
   预期 5 秒内出现 `INITIAL` 行（含非零 vqr/vtr），随后出现 `TRADE` 行。

5. **PumpSwap 实时追踪**（需联网）：
   ```sh
   ./target/release/track_pumpswap <你的 POOL PUBKEY>
   ```
   预期：先显示 pool 信息和 base/quote mint，然后出现 `SWAP` 行。

6. **完整 TUI**（需联网）：
   ```sh
   ./target/release/solana_pumpfun_token_prices
   ```
   预期：状态栏从 `⟳ connecting`（黄）→ `● connected`（绿），`data` 计数几秒内开始上涨。

### 常见问题

| 现象 | 原因 | 解决 |
|---|---|---|
| `INITIAL no bonding curve account yet` | 这个 mint 不是 pump.fun 联合曲线代币，或还未初始化 | 确认 mint 以 `pump` 结尾且在 pump.fun 上活跃 |
| `INITIAL bonding curve account present but failed to decode` | 账户布局不匹配（开启容错解码器后极少出现） | 提 issue 附上 mint pubkey |
| `Error: … is not a PumpSwap Pool account` | 传入的是 mint 或其他类型账户 | 传入 POOL 地址；参考上文 "如何找 pool" |
| TUI 出现 `✕ backoff in 1s — invalid x-token` | `[grpc] x_token` 错误 | 去服务商后台核对 |
| TUI 一直 `gRPC ✕ backoff` | endpoint 的 DNS / TLS / 证书问题 | 确认 `endpoint` 包含 `https://` 协议头和端口 |
| TUI 显示 `data waiting · 0 total` 超过 30 秒 | gRPC 连接成功但没有流量 | 试试 `commitment = "confirmed"` 放宽过滤 |
| `cargo build` 报 edition 2024 错误 | 工具链太旧 | `rustup update stable` |

### 架构（一段话讲完）

`grpc.rs` 订阅 Yellowstone（按两个 program ID 做交易过滤），从 inner instruction 解码 Anchor self-CPI 事件。事件经 `mpsc<DecodedEvent>` 进入 `tracker.rs`，由后者持有所有状态（LRU 行、pool→mints 缓存、精度缓存），并通过 `tokio::sync::watch` 发布 `Vec<TokenRow>` 快照。`rpc.rs` 是个独立 worker，按需解析未知 mint（精度 + Metaplex 符号）和 PumpSwap pool。`tui.rs` 订阅 watch 并用 ratatui 渲染。三个 worker 同时写入共享的 `Arc<Mutex<Status>>`，TUI 顶部状态栏读它。两个 `track_*` 二进制跳过 tracker + TUI，直接 printf 到 stdout。更多细节见 `CLAUDE.md`。

### 许可证

MIT，详见 `LICENSE`。
