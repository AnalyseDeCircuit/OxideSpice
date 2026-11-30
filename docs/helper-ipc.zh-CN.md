# OxideSpice helper IPC

[English](helper-ipc.md) · [简体中文](helper-ipc.zh-CN.md)

`oxide-spice-helper --stdio` 持有一个 SPICE 会话。父进程向标准输入写入请求，从标准
输出读取事件；诊断信息只写入标准错误。该契约只包含 SPICE 领域类型，不依赖 UI 框架
或宿主应用的专用类型。

第一个请求必须是不含凭据的 `Hello`。helper 会先写出并刷新 `HelloAck`，输入读取器才会
继续读取 `Connect`。IPC 版本不兼容、需求重复或缺少编译能力时，进程会在读取 Ticket 或
SASL 凭据前退出。第一条请求直接发送 `Connect` 属于协议错误。输入结束或收到 `Close`
后，helper 开始有序关闭：停止原生集成、关闭全部 SPICE 通道任务、发送 `closing` 和
`disconnected` 状态、排空事件写入器，然后退出。

## 帧格式与限制

普通消息是一个 UTF-8 JSON 对象，以 `\n` 结尾。字段名和变体名使用 camelCase。单行
JSON 上限为 1 MiB。较大的帧、光标、剪贴板和 PCM 数据使用 JSON 头，后面紧接
`payloadLen` 指定数量的原始字节；负载之后没有额外分隔符。二进制负载上限为
256 MiB。读取下一行 JSON 前，读取方必须消费当前声明的全部字节。

`FrameBinary` 和 `CursorBinary` 携带紧密排列的 RGBA8 像素，负载长度必须等于
`width * height * 4`。Playback 与 Record 样本采用交错排列的有符号 16 位小端 PCM。
解码器会拒绝算术溢出、超限值、截断负载以及元数据与负载长度不一致的消息。

密码和 Ticket 不会出现在 Rust 调试输出中，所持有的内存在释放时会清零。TLS 接收由
调用方提供的 DER 信任锚，并按服务器名或完整的证书主体校验。SASL 支持 GSSAPI 或密码凭据。GSSAPI 在
Linux 使用 MIT/Heimdal，在 macOS 使用系统 GSS framework，在 Windows 使用原生 SSPI
Kerberos。

## 从 Proxmox 打开连接

将刚下载的 `.vv` 内容交给 `HelperConnectOptions::from_proxmox_vv`。文件里有代理路由票据和虚拟机密码，用完应释放，不要写日志。完成 Hello 后，把返回值作为 Connect 的 options 发给 helper。每个 SPICE 通道都经过代理，并在指定的 TLS 端口校验 CA 和完整的 `host-subject`；代理拒绝或校验失败就停止。迁移到新目标需重新取得路由票据。

### 服务端同时提供明文和 TLS 端口

例如设置 `endpoint: {"type":"channelPorts","host":"vm.example","port":5900,"tlsPort":5901,"secureChannels":["main","inputs"]}`，并提供原有的 `tls` 或 `tlsSubject` 证书校验配置。此时主通道和输入通道只连 5901，其余通道连 5900。TLS 失败直接报错，不会重试明文。全 TLS 连接仍沿用原来的 TCP/TLS 或 Proxmox 配置。

### 代理热迁移如何续票

初始代理连接设置 `options.requestMigrationTickets = true`。收到 `migrationTicketRequired` 后，调用方通过自己信任的管理服务为**同一台虚拟机**申请新连接参数；事件中的目标节点只是提示。30 秒内发送 `migrationTicket`，带原 `requestId` 和 `target`（新代理地址与路由票据、TLS 配置、虚拟机密码）。拿到新的 `.vv` 时可以直接用 `HelperMigrationTarget::from_proxmox_vv` 构造回复。传 `"target":null` 即拒绝；过期或重复的回复不能用于下一次迁移。

目标的每个通道都使用新路由和新凭据，不会复用源票据或改成直连。预连接失败会通知源端；若源端已要求立即切换，失败则结束会话。直接使用 Rust 库时，实现 `ProxyMigrationTickets::request` 即可：异步取票后通过给定的单次发送端返回结果，丢弃发送端即拒绝。不需要把管理平台的账号交给 helper。

默认写入格式与 v0.1.4 相同。要启用紧凑格式，宿主设置 `hello.compact_wire = true`，再把 `ack.wire_encoding(&hello)?` 的结果传给 `write_request_with_encoding`。旧端不返回该字段，继续发送整数数组和 JSON scanout；双方确认后才使用十六进制扫描码、Base64 证书和二进制 scanout。

## 连接顺序

要求完整 helper 的宿主先发送：

```json
{"type":"hello","hello":{"protocolVersion":1,"requiredCapabilities":["core-session","tls","sasl-password","sasl-gssapi","display-canvas","composite-pixman","audio-raw","audio-opus","video-mjpeg","video-vp8","video-vp9","video-h264","video-h265","clipboard","file-transfer","web-dav","usb-redir","smartcard","multi-display","playback","record","port"]}}
```

第一条事件是 `helloAck`。宿主必须确认 `compatible` 为 true，并检查协议版本和能力清单，
然后才能发送下面的 `Connect`。`helperVersion` 与 `target` 用于识别当前二进制；拒绝响应
会包含类型化原因。

普通 TCP 的 `Connect` 请求如下：

```json
{"type":"connect","options":{"endpoint":{"type":"tcp","host":"127.0.0.1","port":5900},"ticket":"","transportSecurity":{"type":"plain"},"sasl":null}}
```

在 `options` 内加上 `subscriptions`，即可为这一次连接选择通道。例如 `"subscriptions":{"playback":true,"record":false,"usbredir":true,"smartcard":false}` 只订阅播放和 USB 重定向。省略的开关默认为关闭；不传整个对象时，四项都关闭，与 v0.1.3 一致。订阅在连接时生效，可用通道以 `connected` 事件返回的 ID 为准。订阅不会自动采集麦克风、挂载 USB 设备或连接读卡器。若 helper 未编译所请求的 USB 或智能卡后端，会返回配置错误。

helper 先发送 `connecting`。连接失败时发送带分类的 `error` 和 `failed`；连接成功时按
以下顺序发送事件：

1. `connected`：包含会话 ID，以及发现的 Inputs、Cursor、Agent、Playback、Record、
   Port、USBredir、Smartcard 和 WebDAV 通道能力。Inputs 还会报告是否协商了原始扫描码。
2. `serverIdentity`：包含可选的服务器名称和 UUID。
3. 值为 `connected` 的 `status`。

随后可以立即出现显示拓扑和帧缓冲事件。鼠标模式与键盘锁定键事件用于确定宿主应发送
绝对还是相对指针输入，并同步锁定键状态。帧携带连接代次和图形代次，宿主可以据此在
重置或迁移后丢弃过期工作。通常只传输脏区域，不复制完整表面；输出积压时会合并同一表面的脏区，合并区域较大或需要全量刷新时才发送完整快照。

只有光标代次或形状 ID 变化时才发送光标形状字节。剪贴板传输显式携带选择区和格式，
不会假定数据一定是 UTF-8 文本。guest 发起的剪贴板请求带有请求 ID，宿主必须通过
`ClipboardProvideBinary` 返回该 ID。Agent 就绪状态、协商能力、guest 音量变化和图形
设备映射均使用结构化事件；反向音量更新使用 `SyncAgentAudioVolume`。Playback 包包含
流代次、序号、时间戳、格式和不连续状态。Playback 与 Record 的状态、音量、静音以及
Playback 延迟通过独立的最新状态事件发送。Record 输入在 `RecordBegin` 后通过
`RecordDataBinary` 发送，并配合相应的 `recordState` 事件。

出站 Agent 文件传输由宿主流式提供数据，不授予 helper 文件系统权限。宿主使用自己的
唯一 `transferId` 启动传输，每个 `FileTransferDataBinary` 最多发送 64 KiB，并可完成
或取消传输。`fileTransferState` 报告已接收字节数、终止状态和结构化 guest 错误。
helper 持有 guest 传输 ID 和一个四命令有界队列，同时最多运行八个传输。非空文件在
声明的最后一个分块后可以完成；零长度文件必须通过 `FileTransferFinish` 发送。

## 原生权限

原生集成只能在 `connected` 之后显式启用，因为服务端分配的通道 ID 在通道发现之前
并不存在。

普通 SPICE Port 通道不会授予本地设备或文件系统权限，因此 helper 会自动为每个普通
Port 建立有界字节桥。`portState`、`PortDataBinary` 和 `portBreak` 承载服务端到宿主的
状态与数据；`PortWriteBinary` 和 `PortBreak` 承载反向数据。读取声明的二进制负载前会
先检查 SPICE Port 的 256 KiB 消息上限。

- `ListNativeDevices` 返回 `nativeDevices`，其中包含 libusb 设备标识和 PC/SC 显示名称。
  独立的 `usbStatus` 与 `smartcardStatus` 会报告 `available` 或带原因的 `unavailable`，
  PC/SC 服务缺失不会再隐藏 USB 枚举结果。
- `StartWebDav` 授权一个已发布的 WebDAV 通道访问一个本地目录，并显式选择只读或读写
  方法。
- `StartUsbRedirection` 将一个已发布的 USBredir 通道与枚举所得的总线号、设备地址、
  vendor ID 和 product ID 配对。
- `StartSmartcardRedirection` 将一个已发布的 Smartcard 通道与枚举所得的 PC/SC 读卡器
  名称配对。

未知、重复或已经启用的通道 ID 会产生错误，不会选择默认设备。未配置的通道仍保留
传输所有权，但不会获得文件系统或物理设备权限。原生工作最多同时运行 64 个 helper
任务，并随会话一起取消。

通用 SPICE `.vv` 文件交给 `ViewerFile::parse`。连接参数与标题、全屏、快捷键及设备偏好分别返回；文件中的设置不会自动授权设备。没有内嵌 CA 时使用系统根证书。`disable-channels` 中的通道不会连接，即使订阅也不例外。Main 和 Display 是桌面所必需的，禁用这两类或指定不支持的密码套件会报错。

用 `watchNativeDevices` 获取初始设备列表，之后设备变化时会收到更新。USB 优先使用热插拔通知；智能卡和不支持热插拔通知的 USB 后端每秒检查一次。用户同意后才传 `autoRedirectFilter`：规则为 `class,vendor,product,version,allow`，多条用 `|` 分隔，按顺序取第一条匹配，未匹配则拒绝。只自动转发新插入的设备；复合设备的各接口都要通过筛选。`stopUsbRedirection` 释放设备，不断开桌面。Windows 安装 UsbDk 后可用 `OXIDE_SPICE_USB_BACKEND=usbdk` 选择该驱动。Linux 可将 `OXIDE_SPICE_USB_ACL_HELPER` 设为发行版 spice-gtk 授权程序的绝对路径；只有手动选择设备且访问被拒时才请求授权。

软件 CAC 智能卡需要 libcacard 开发包。用 CMake 构建 `native/softcard`，将 `oxide-spice-softcard` 放在 helper 旁边。发送 `startSoftwareSmartcard`，指定服务端提供的智能卡通道、NSS SQL 数据库的绝对路径和三个证书昵称。每次连接有独立进程，私钥留在本机；物理读卡器仍走 PC/SC。

## 本机 GPU 与音视频

1. Linux 查看器先调用 `scanout::Receiver::bind()`，连接时传入 `{"type":"unixScanout","path":"/path/to/spice.sock","receiver":"/path/from/receiver"}`。
2. 用 `recv()` 接收绘制区域和各平面的文件描述符。在渲染线程上用 `native/scanout` 提供的 `oxide_scanout_import` 导入 EGL 图像，再绑定到纹理，按返回的方向和脏矩形绘制。
3. 等 GPU 完成读取，再通过 stdio 发送 `{"type":"glDrawDone","frameId":N}`。不再使用时释放图像和描述符。每次只等待一帧，错误的确认会被拒绝，超时会停止图像转发。

编译 helper 时启用 `video-gstreamer` 可优先尝试硬件解码器，需要 GStreamer app/video 开发库和目标机器对应的插件及驱动。解码后仍以 RGBA 传给查看器。播放音频时，用 `ConnectionDevices::presentation_deadline(&event)` 决定视频帧的显示时间，不要阻塞 IPC 读取。
