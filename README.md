<div align="center">

# T3 Mesh

**一条会话，多台机器。换个设备，接着写。**

基于 [T3 Code](https://github.com/pingdotgg/t3code) 的独立开源衍生项目 · 自托管 · 技术预览

**简体中文** · [English](./README.en.md)

[快速开始](#快速开始) · [设计取舍](#设计取舍) · [会话交接](#会话交接) · [致谢](#致谢)

</div>

你在笔记本上发起一次重构，代码在工作站上，出门后只带了平板。你想知道测试跑到了哪一步，想看智能体改了什么，必要时再给它一句指令。你也希望，工作站要关机维护时，这段工作能交给另一台机器继续。

T3 Mesh 把这两个动作分开处理。**换屏幕时，任务留在原处运行。换执行机器时，才需要交接。**

## 用起来有什么不同

| 你想做的事                | T3 Mesh 怎么处理                                                                           |
| ------------------------- | ------------------------------------------------------------------------------------------ |
| 从平板打开昨天的会话      | 根据会话标识和旧链接找到当前负责写入的节点。遇到多个同名候选时，停止跳转。                 |
| 在两台机器上操作同名仓库  | 用节点和项目共同定位工作区。文件、命令和 Git 操作交给持有该工作区的机器。                  |
| 原机器离线后查一段回答    | 如果 Home 节点已收到问答归档，可以只读查看。归档里没有的工具状态和原生上下文不会被补造。   |
| 给运行 Codex 的机器做维护 | 等当前回合结束，再发起计划交接。目标端校验历史和工作区，源端让出写入权后，目标端才能激活。 |

桌面端和 Web 延续了 T3 Code 的聊天、代码差异和 Git 工作流。仓库还包含 React Native 移动端和 Android WebView 壳。**计划交接目前面向托管的 Codex 会话**，其他智能体仍可使用各自适配器支持的常规功能。

## 设计取舍

### 一个链接可以用得比一台机器久

会话有稳定的逻辑标识，执行节点可以变化。交接时保留最初来源和历次引用，旧书签才能继续定位原会话。两个节点即使使用完全相同的目录名，也各自拥有自己的文件和进程。

### 一次只让一个节点写入

网络超时可能只是回执丢了。源端一旦持久化让出写入权，就不能因为没收到确认而自行恢复写入。重试使用同一个交接 ID，双方核对会话、目标和交接代次。代价是网络中断时可能要等待恢复，避免两台机器同时执行同一条指令。

### 看得见历史，和能继续执行，是两种能力

Home 保存可供回看的问答归档。需要接手续跑的计算节点还要保存同一回合边界上的 T3 事件历史和 Codex 原生会话记录。前者用来重建界面里的工作过程，后者供 Codex 恢复上下文。工作区文件需要另行准备。

更多细节见[连接与会话身份](./docs/internals/connection-runtime.md#mesh-thread-identity-and-recovery)和[编排架构](./docs/internals/overview.md)。

## 快速开始

### 从源码启动

安装 [Vite+](https://viteplus.dev/guide/)，然后运行以下命令。项目使用仓库指定的 Node.js 版本。

```sh
git clone https://github.com/ershiyidian/T3-Mesh.git
cd T3-Mesh
vp i
vp run dev
```

用浏览器打开终端输出的配对链接，添加工作区，选择一款已安装并登录的编程智能体。请妥善保管配对链接。具体步骤见[开发环境](./docs/operations/development.md#first-checkout)和[智能体配置](./docs/user/install.md#providers)。

### 使用独立节点包

如果已有对应平台的 T3 Mesh 节点压缩包，请完整解压，在解压目录运行 `./t3 serve`，Windows PowerShell 下运行 `.\t3.exe serve`。

节点包把 Web 客户端、资源监控和 EasyTier 放在一起。要加入已有网络，请先将该节点的配置放在服务基础目录下的 `easytier/easytier.toml`。没有配置时，EasyTier 保持关闭。智能体仍需单独配置和登录。

> 当前已在 Windows x64 验证独立包解压启动。Android 壳尚未内置 EasyTier。上游 T3 Code 官网、应用商店和 npm 上的官方发行版由上游维护，体验 Mesh 功能请使用本仓库的构建。

## 会话交接

在同一集群内准备两台已建立完全访问链接、证书有效且启用托管 Codex 的计算节点。先在目标端准备好项目和文件，等待源会话空闲，处理完待审批和排队任务。然后在**源节点**运行以下命令，将尖括号中的内容换成实际值。

```sh
t3 checkpoint handoff <thread-id> <target-environment-id> <target-project-id> <handoff-id>
```

为每次交接选择唯一 ID。连接中断时，使用原参数重试。源端尚未让出写入权时，可以中止本次交接。

```sh
t3 checkpoint abort-handoff <thread-id> <handoff-id>
```

**预览版边界**　交接协议已通过隔离测试，真实多机断网切换和 Codex 原生续跑仍在验证中。请先用可恢复的测试项目试用，保留独立备份。计划交接需要源端在线，离线归档不能替代它。

## 致谢

感谢 **[T3 Code](https://github.com/pingdotgg/t3code)**、T3 Tools Inc. 和所有上游贡献者。聊天界面、智能体适配器、事件驱动的编排系统、Git 工作流和跨设备客户端，都是 T3 Mesh 得以继续开发的基础。感谢你们选择开放源码，也感谢你们把架构决策和测试方法一同分享出来。

感谢 [EasyTier](https://github.com/EasyTier/EasyTier) 提供跨节点组网能力，[NATS](https://github.com/nats-io/nats-server) 提供消息与协调基础设施，以及 [Effect](https://github.com/Effect-TS/effect) 为异步任务和服务组合提供支持。

T3 Mesh 独立维护。与本分支相关的问题和建议，请提交到[本仓库的 Issues](https://github.com/ershiyidian/T3-Mesh/issues)。反馈时请附上客户端、节点系统和复现步骤，并移除凭据、配对链接和私人会话内容。

## 许可

本项目沿用 [MIT 许可证](./LICENSE)，保留 T3 Tools Inc. 的版权声明。随包分发的第三方组件遵循各自的许可证。
