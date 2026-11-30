# 参考 RDP / VNC，把 SPICE 接入 OxideTerm

本指南由 GPT 撰写，仅供参考。具体做法可按项目需要调整，不必完全照着本指南实施。

第一版只做一件事：**在 OxideTerm 打开一个 SPICE 连接，看到虚拟机桌面，能用键盘和鼠标操作。** 标签页、画布和输入事件都由 OxideTerm 提供。插件作者要写的是一个小的协议适配程序，不用再做一套桌面查看器。

**写适配器前，先看 OxideTerm 主仓库的旧 SPICE 实现。** 它在 `feat/spice-integration-v2` 分支。RDP / VNC 可以照着搭插件入口；至于两边的消息怎么转，直接看旧适配器的 [`map_request`：宿主输入 → SPICE 请求](https://github.com/AnalyseDeCircuit/oxideterm/blob/03905db66ae476e8017e588d20902deba9b9e590/crates/oxideterm-spice/src/remote_desktop.rs#L60) 和 [`map_event`：SPICE 事件 → 宿主动作](https://github.com/AnalyseDeCircuit/oxideterm/blob/03905db66ae476e8017e588d20902deba9b9e590/crates/oxideterm-spice/src/remote_desktop.rs#L206)。[宿主调用示例](https://github.com/AnalyseDeCircuit/oxideterm/blob/03905db66ae476e8017e588d20902deba9b9e590/crates/oxideterm-gpui-app/src/workspace/remote_desktop/worker.rs#L421) 展示了怎么处理转换结果。可以复用这层映射，窗口和标签页仍由宿主管。

## 推荐架构：进程内直连（避免双 Helper 管道套娃）

`oxideterm-spice-helper` 本身就是 Rust 进程，**直接把 `oxide-spice-helper` 作为库依赖引入**并调用 `oxide_spice_helper::run_in_process(requests_rx, events_tx)` 即可。这样整个链路只有**一跳进程边界**：

```text
OxideTerm 宿主 <--(stdio 宿主协议)--> oxideterm-spice-helper（进程内直接驱动 oxide_spice_helper::run_in_process）--> SPICE 服务端
```

无需再把 `oxide-spice-helper --stdio` 作为孙子进程拉起，可省掉每一帧画面与每一包 PCM 音频的二次管道拷贝和二次 JSON 编解码。`oxide-spice-helper --stdio` 仍保留给非 Rust 宿主或需要独立沙盒隔离的场景。

### 如果改用独立子进程模式

| 程序 | 谁启动它 | 它负责什么 |
|---|---|---|
| `oxideterm-spice-helper`（插件入口） | OxideTerm | 像 VNC 插件一样，从 stdin 读宿主请求，把状态和画面写回 stdout |
| `oxide-spice-helper`（可选子进程） | 仅非 Rust 或强隔离场景 | 连接 SPICE 服务端，处理协议和图像解码 |

两边虽然都用标准输入输出，协议却不同。不能直接把下载的 `oxide-spice-helper` 填进插件清单：宿主首先发的是 `StartConnect`，而 OxideSpice 首先等的是 `Hello`。

**宿主侧有一个前提，由 OxideTerm 这边负责：** 当前主线的 [RemoteDesktopProtocol](https://github.com/AnalyseDeCircuit/oxideterm/blob/main/crates/oxideterm-remote-desktop/src/model.rs) 只认 RDP 和 VNC。联调前需要提供一个能识别 `spice`、能从连接表单启动对应插件的宿主版本，以及对应的 Rust 协议依赖提交。插件作者不用先改宿主，也不要借用 `vnc` 的协议名。

## 第一步：照 VNC 搭插件入口

在 `oxideterm-plugins` 仓库新建 `plugins/spice/`。打开 [VNC 的 plugin.json](https://github.com/AnalyseDeCircuit/oxideterm-plugins/blob/main/plugins/vnc/plugin.json) 复制清单，再改这几处：

| 字段 | SPICE 的值 |
|---|---|
| `id` / `name` | `com.oxideterm.remote-desktop.spice` / `SPICE` |
| `runtime.kind` / `runtime.entry` | 保留 `remote-desktop`；入口改为 `bin/oxideterm-spice-helper`，Windows 包带 `.exe` |
| `permissions.capabilities` | 保留 `runtime.process.trusted` |
| `contributes.remoteDesktop` | `protocol` 改为 `spice`，`protocolVersion` 保留 `1`；首版只声明已接通的能力，二进制画面用 `binaryFrames: true` |
| `engines.oxideterm` | 填维护者提供的最低宿主版本，不照抄 VNC 的旧下限 |

把 Cargo 二进制命名为 `oxideterm-spice-helper`。`main.rs` 参考 [VNC 的 run()](https://github.com/AnalyseDeCircuit/oxideterm-plugins/blob/main/plugins/vnc/src/main.rs)：保留 `--stdio` 入口和 `--fake` 分支，将模拟后端的协议换成 `RemoteDesktopProtocol::Spice`。VNC 的 RFB 握手、认证和解码代码不用搬。

**先跑通一个不依赖虚拟机的例子。** 使用含 `Spice` 的宿主协议依赖后，在 `plugins/spice/` 下运行：

```sh
cargo run -- --stdio --fake > smoke-output.bin <<'EOF'
{"type":"startConnect","protocol":"spice","endpoint":{"host":"127.0.0.1","port":5900},"size":{"width":200,"height":120},"readOnly":false}
{"type":"close"}
EOF
```

输出保存在 `smoke-output.bin`。对照[现有插件验证脚本](https://github.com/AnalyseDeCircuit/oxideterm-plugins/blob/main/scripts/verify-remote-desktop.mjs)，应能读出连接事件和测试画面，且进程正常退出。这一步验证的是**宿主和插件之间的接口**。

## 第二步：保留入口，把模拟画面换成 SPICE 画面

真实模式参考 [RDP 的 run_real_rdp_stdio()](https://github.com/AnalyseDeCircuit/oxideterm-plugins/blob/main/plugins/rdp/src/main.rs)：主循环持续接收宿主请求，连接任务单独处理后端，避免等待画面时收不到输入或关闭请求。SPICE 这一侧已有实现可复用：

| 收到什么 | 插件怎么做 | 参考代码 |
|---|---|---|
| 宿主发 `StartConnect` | 启动包内的 `oxide-spice-helper --stdio`。先发不含凭据的 `Hello`，校验 `HelloAck`；按宿主身份确认和认证流程取得 Ticket，再发 `Connect`。收到内层连接成功事件后，才向宿主报告已连接。 | [worker.rs：握手和进程生命周期](https://github.com/AnalyseDeCircuit/oxideterm/blob/03905db66/crates/oxideterm-spice/src/worker.rs) |
| SPICE 返回桌面更新 | 复用已有帧处理，把 `FrameReady` 对应的画面交给宿主协议的事件写入器。不要把内层 stdout 整段转发；两种协议的帧头不同。 | [SPICE 帧处理](https://github.com/AnalyseDeCircuit/oxideterm/blob/03905db66/crates/oxideterm-spice/src/frame.rs) · [RDP 的宿主事件写入器](https://github.com/AnalyseDeCircuit/oxideterm-plugins/blob/main/plugins/rdp/src/event_writer.rs) |
| 宿主发键鼠事件 | 复用 `SpiceRemoteDesktopAdapter::map_request`，保留按下和松开两种事件；传入真实画面布局以换算鼠标坐标，并遵守宿主的只读设置。 | [remote_desktop.rs：输入和事件转换](https://github.com/AnalyseDeCircuit/oxideterm/blob/03905db66/crates/oxideterm-spice/src/remote_desktop.rs) |
| 宿主发 `Close` 或后端退出 | 正常关闭时回收子进程；后端异常退出时把失败报告给宿主，让标签页离开“已连接”状态。诊断写 stderr，stdout 只写协议。 | [helper_process.rs：子进程回收](https://github.com/AnalyseDeCircuit/oxideterm/blob/03905db66/crates/oxideterm-spice/src/helper_process.rs) |

## 第三步：交一个能安装的单平台包

先做你手上能测试的系统。插件 ZIP 内放好 `plugin.json`、插件入口、许可证，以及**完整解压**的对应平台 [OxideSpice v0.1.3 包](https://github.com/AnalyseDeCircuit/OxideSpice/releases/tag/v0.1.3)。入口按自己的安装目录找内层 helper；不要依赖 PATH，也不要只拷贝二进制而漏掉动态库。

现有[打包脚本](https://github.com/AnalyseDeCircuit/oxideterm-plugins/blob/main/scripts/build-remote-desktop.mjs)和验证脚本都列举了支持的插件名。接入时把 `spice` 加进去，并让打包脚本收录内层 helper 目录。脚本支持后，从插件仓库根目录执行：

```sh
npm ci
node scripts/build-remote-desktop.mjs spice
node scripts/verify-remote-desktop.mjs spice
```

把生成的 ZIP 安装到支持 SPICE 的测试宿主：连接一台虚拟机，看画面是否持续更新；输入几个字、拖动并松开鼠标；关闭标签后再连一次。**这就是第一版的交付。** 跨平台发布和市场收录可以随后由维护者接手。

开发版已提供 [`ConnectionDevices`](../crates/oxide-spice-plugin-devices/README.md)：一个连接创建一个实例，按用户选择传入四项订阅；把 helper 事件交给它处理，将返回的请求发回同一 helper。设备选择界面可以直接使用它的 USB 和读卡器列表。断开连接或关闭标签页时释放该实例。

使用已发布的 **v0.1.3** 时，播放、录音、USB 重定向和智能卡都不要标成可用。后续换成支持按连接订阅的 helper，再逐项接入。
