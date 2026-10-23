<div align="center">

# codex-capacity-retry

Process-first automatic recovery for local ChatGPT and Codex Desktop sessions.

[![Platform](https://img.shields.io/badge/platform-macOS-111827?style=flat-square)](https://www.apple.com/macos/)
[![Python](https://img.shields.io/badge/python-3.9%2B-3776AB?style=flat-square)](https://www.python.org/)
[![Dependencies](https://img.shields.io/badge/dependencies-stdlib%20only-2F855A?style=flat-square)](https://docs.python.org/3/library/)
[![License](https://img.shields.io/github/license/chenjh16/codex-capacity-retry?style=flat-square)](LICENSE)
[![Last commit](https://img.shields.io/github/last-commit/chenjh16/codex-capacity-retry?style=flat-square)](https://github.com/chenjh16/codex-capacity-retry/commits/main)

[中文说明](#中文说明) · [English](#english)

</div>

---

## 中文说明

### 快速开始

`codex_capacity_retry.py` 是一个单文件、零第三方依赖的 macOS 工具，用于监控
本机 ChatGPT/Codex Desktop session，并自动恢复模型容量错误。

直接运行：

```bash
./codex_capacity_retry.py
```

启动时立即扫描，之后默认每 5 秒扫描一次。每次检测到符合条件的错误，会先在
15–45 秒内抽取一次等待时间，到期后再核对当前 turn 是否仍需重试。

```bash
./codex_capacity_retry.py --interval 5 --retry-delay 30 --retry-delay-stddev 5 --retry-delay-min 20 --retry-delay-max 40
./codex_capacity_retry.py --retry-delay 10 --retry-delay-stddev 0
./codex_capacity_retry.py --help
```

可以用 dry-run 观察扫描结果。

```bash
./codex_capacity_retry.py --duration 60 --dry-run --process-report
```

需要机器读取日志时使用 JSON Lines：

```bash
./codex_capacity_retry.py --json
```

运行条件包括 macOS、Python 3.9+ 和同一 macOS 用户下运行的 ChatGPT/Codex Desktop。
新版 App 需要可用的本机 DevTools 端口。已有启动器可以直接使用其 loopback 端口。
若 App 使用默认启动方式且日志提示 `No local Desktop DevTools listener`，可以在
退出 App 后从终端用 loopback 端口启动，再运行工具。

```bash
open -a ChatGPT --args --remote-debugging-address=127.0.0.1 --remote-debugging-port=0
```

一次运行一个 monitor。本地 lock 和 SQLite ledger 用于防止重复提交。

### 技术说明

#### 发现与扫描

- `--interval` 控制两轮扫描开始时间之差，默认 5 秒。若一轮扫描耗时更长，
  下一轮在本轮结束后开始。
- 通过 `lsof` 从运行中的 app-server 识别各自的 `CODEX_HOME`，再沿父进程找到
  Desktop 实例。每轮重新发现进程和端口，支持自动接入新实例和重启后的实例。
- 旧版使用仍在监听的 follower IPC。新版如果只留下旧 socket 文件，则通过所属 App
  的 loopback DevTools 端口访问其会话管理器，并核对管理器报告的 `CODEX_HOME`。
  工具从 App 已接管的持久化 thread 和打开的 side-chat 读取最新 turn 的状态及错误字段。
  该路径使用 Desktop 内部接口，兼容性取决于 App 版本。
- 旧版 IPC 首次同步后使用带 revision 校验的增量补丁。新版直接读取最新 turn，
  避免把整个 transcript 传给 Python。
- 多代理 v2 的 `subagent` thread 由父 thread 控制，App-server 不允许外部直接
  注入输入；工具会跳过这类 route，避免把协议拒绝误报成重复 retry 失败。

#### 自动 Retry 类型

| 情况 | 处理方式 |
| --- | --- |
| 普通 turn 显示 `Selected model is at capacity. Please try a different model.` | 发送 Desktop 原生 `capacity_retry_automatic` 空 turn，继承线程设置。 |
| Compact 显示 `Error running remote compact task: ...` | 新版调用会话管理器的 compact 操作，旧版调用 `thread-follower-compact-thread`。 |
| 新版协议：`policyCapacityUnavailable` | 按 capacity 错误处理。 |
| “服务器繁忙，正在重新连接”且 `willRetry=true`，附带 capacity 错误 | 核对新版 `activeRetryId` 后执行 stop + continue。 |
| `stream disconnected before completion: Our servers are currently overloaded...` | 到期仍在容量重连时执行 stop + continue，已因容量失败时执行普通 turn retry。 |
| App-server 入口队列暂时过载、请求尚未被接受 | 对控制面请求做退避重试，不把它误判为新的 session turn。 |
| `direct app-server input is not allowed for multi-agent v2 sub-agents` | 不直接处理；sub-agent 必须由父 thread 控制，工具跳过该 route。 |

#### 重试等待

普通 turn、compact 和 stop + continue 都先等待。默认从中心 30 秒、标准差 5 秒
的正态分布中抽样，截断前方差为 25 秒²。抽样范围为 ±3 个标准差与配置上下限的
交集。用 `--retry-delay`、`--retry-delay-stddev`、`--retry-delay-min`
和 `--retry-delay-max` 调整。标准差为 0 时使用固定等待。

同一 turn 的同一次外部重试只抽样一次。等待期间继续扫描，App 自行恢复、
用户开始新 turn 或错误变成其他类型时会取消。若同一 turn 重连失败并进入容量失败
终态，则沿用已抽取的时间，到期后按当前状态处理。重试会在到期后的扫描轮次执行，
因此实际等待还包括扫描调度和已有退避的时间。工具重启时会重新抽取尚未提交的等待时间。

对于到期后仍在容量重连的 turn，工具按以下流程操作。

1. 核对当前 turn 和错误后，通过 Desktop 会话管理器或旧版 follower IPC，以 system 模式中断。
2. 确认同一 turn 已进入 `interrupted`。新版还检查 thread 已空闲。
3. 核对最新 turn 后，使用空输入和 `turnTrigger="reconnect"` 继续。Compact 走专用入口。
4. 通过 ledger 避免重复提交，并记录结果未知的请求。

等待给 App 留出自行恢复的时间。继续操作可能重复当前 turn 已执行的命令或文件修改，
因此工具会核对预期 turn ID，并使用 ledger 防止重复提交。

#### 不会盲目重试的情况

额度耗尽、上下文超限、模型不存在、认证失败、普通参数错误、内容或安全策略、
权限、sandbox，以及 `direct app-server input is not allowed for multi-agent v2 sub-agents`
不会被当作 capacity retry。网络流错误由 Codex/App-server
自己的 retry budget 处理；只有明确落入 capacity 恢复路径时才会执行外部 stop +
continue。

#### 日志与状态

- `READY ... transport=desktop` 表示已通过新版会话管理器连接。
- `WAIT ... retry-scheduled ... wait=32s` 表示已为该 turn 安排一次延迟重试。
- `DRY-RUN ... retry-scheduled` 显示抽样时间，到期仍满足条件时报告模拟重试。
- `RETRY ... operation=turn mode=stop_continue status=accepted` 表示继续请求已被 App 接受。
- `RETRY ... operation=compact` 表示已发起 compact 恢复。
- `unknown_delivery` 表示结果未知，工具会停止对该 turn 的重复提交。

### 开发说明

仓库刻意只保留可执行 Python 文件、README 和 MIT LICENSE，没有第三方运行时依赖、
打包步骤、测试目录或 workflow。

提交前运行：

```bash
python3 -m py_compile codex_capacity_retry.py
git diff --check
./codex_capacity_retry.py --duration 1 --dry-run --process-report
```

## English

### Usage

`codex_capacity_retry.py` is a standalone, dependency-free macOS monitor for local
ChatGPT and Codex Desktop sessions. It discovers live App processes and IPC homes,
then recovers model-capacity failures.

Run it directly:

```bash
./codex_capacity_retry.py
```

The first scan runs immediately. Subsequent scans run every five seconds by
default. When the monitor detects an eligible error, it draws a delay in the
15–45 second range and then rechecks the latest turn before retrying.

```bash
./codex_capacity_retry.py --interval 5 --retry-delay 30 --retry-delay-stddev 5 --retry-delay-min 20 --retry-delay-max 40
./codex_capacity_retry.py --retry-delay 10 --retry-delay-stddev 0
./codex_capacity_retry.py --help
```

Use a bounded dry-run to observe scans.

```bash
./codex_capacity_retry.py --duration 60 --dry-run --process-report
```

Use JSON Lines for another local process:

```bash
./codex_capacity_retry.py --json
```

The monitor requires macOS, Python 3.9+, and ChatGPT/Codex Desktop running under
the same macOS user. Recent Desktop versions require a local DevTools listener.
Use the existing loopback port if your launcher already provides one. If the log
reports `No local Desktop DevTools listener`, quit the App, launch it with the
following command, and run the monitor again.

```bash
open -a ChatGPT --args --remote-debugging-address=127.0.0.1 --remote-debugging-port=0
```

Run one monitor at a time.

### Technical notes

`--interval` sets the time between scan starts. If a scan runs longer than
the interval, the next scan starts after it finishes.

The monitor uses `lsof` and process ancestry to match each running app-server
and its `CODEX_HOME` to the owning Desktop process. It refreshes process and
listener discovery every cycle. It uses the follower IPC on older releases
when the socket is live, and the owning Desktop's thread manager through a
loopback DevTools listener on newer releases. The manager must report the
matching `CODEX_HOME`. This internal interface is version-dependent and covers
attached persisted threads and attached ephemeral side chats.

It supports ordinary capacity failures, remote compact capacity failures, the newer
`policyCapacityUnavailable` variant, and the stream form
`stream disconnected before completion: Our servers are currently overloaded...`.

All of these recovery actions use a delay sampled once per turn and retry attempt.
The default distribution is normal with a 30-second center and a 5-second
standard deviation before truncation, corresponding to a variance of 25 seconds
squared. The sample stays within ±3 standard deviations and any tighter bounds
set with `--retry-delay-min` and `--retry-delay-max`. Set
`--retry-delay-stddev 0` for a fixed delay.

The monitor keeps scanning during the wait. It cancels when the App recovers, a
new turn starts, or the error is no longer eligible. If the same turn moves from
capacity reconnect to terminal capacity failure, the scheduled time still applies.
The retry runs on a scan after its deadline and respects any existing backoff.
Unsent delays are sampled anew on monitor restart. A dry run logs the scheduled
delay and reports a simulated retry if the turn still qualifies when due.

For an active reconnect, the monitor matches the capacity error to the current
`activeRetryId` when the App provides one. It interrupts the expected turn in
system mode, confirms the same turn was interrupted, then starts an empty
`turnTrigger="reconnect"` continuation. Terminal ordinary failures use
`capacity_retry_automatic`. Compact recovery calls the manager's compact
operation or the older `thread-follower-compact-thread` method.

The newer path reads the latest turn's status and error fields without transferring
a full transcript to Python. The older IPC path uses revision-checked patches
after initial sync. The SQLite ledger deduplicates submissions by
`(home, thread, turn)` and stops on unknown delivery. A continuation may repeat
commands or edits executed before interruption.

Multi-agent v2 sub-agent threads are controlled by their parent thread and reject direct
app-server input. The monitor excludes those routes from retry mutations. This error is
therefore an unsupported direct-retry case; the parent thread remains the only controller.

The monitor deliberately does not retry quota exhaustion, context overflow, missing
models, authentication, policy, permission, sandbox, ordinary invalid-request errors, or
direct input to multi-agent v2 sub-agents.

### Development

The repository contains only the executable Python file, this README, and the MIT
license. It has no third-party runtime dependency or package build step.

```bash
python3 -m py_compile codex_capacity_retry.py
git diff --check
./codex_capacity_retry.py --duration 1 --dry-run --process-report
```

See [LICENSE](LICENSE) for the MIT license.
