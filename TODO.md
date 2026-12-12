# TODO

来源：2026-12-12 项目盘点，条目经过独立审核。这里只记本 fork 自己加的部分（外部 CDP 浏览器作为 WAA 后端，以及会话失效时从外部浏览器拉 Cookie）。做完的勾掉并注明 commit；标「需你定」的，等拍板后再动手。

## P0

- [ ] **需你定**：cdp 对话路径修还是砍，同时决定本 fork 还要不要继续维护。
  - 修：先在最新版上复测。给读 body 阶段加空闲超时，给 CDP WebSocket 加心跳和读超时，再用真实浏览器跑一次注入脚本的测试。修的话，二期留下的扩展点先别删，`DispatchMouseEvent` 可能用得上（SpiderMonkey 宿主就是用可信鼠标事件点 Run 的）。
  - 砍：删掉 `internal/cdpnative/` 里的 generate.go、protected.go、function.go，`internal/aistudio/runtime_cdp.go`，以及对应的测试。这部分约 1.4k 行，连测试约 2.5k 行。二期扩展点 `TabHandle`、`ActiveTab`、`DispatchKeyEvent`、`DispatchMouseEvent`、`Options.Log` 一起删。设置页去掉 cdp 后端选项，只保留 Cookie 同步。
  - 为什么：`WAA_BACKEND=cdp` 时，对话请求会停在 "Stream established" 不再推进，只能等 `REQUEST_TIMEOUT` 兜底（默认 30 分钟）。挂起时跑的是哪个版本没有记录，所以 cdp.8 的泵兜底修复有没有用也没验证过。测试用的是假 CDP 服务，注入页面的 JS 从没真正执行过。二期扩展点现在没有生产调用。
  - 出处：internal/cdpnative/generate.go、protected.go、cdp_test.go:394-453、types.go:42/81、worker.go:759/773/785；internal/config/config.go:24。

## P1

- [ ] 同步上游 v0.4.0。**待办 1 定了再做**：选修还是选砍，工作量差很多。
  - 做法：先用 `git merge -s ours --allow-unrelated-histories b3b9d90` 把历史接上（上游 b3b9d90 和本 fork 基线 c1fe9cb 的树完全相同）。再把 CDP 层按薄层移植过去：
    - client、endpoint、cookies、sync、types 这几个文件（约 1.35k 行）；
    - `CDP_ENDPOINT` 和 `CDP_HEADERS` 两个配置键；
    - 账户字段；
    - auth_retry 里的回退分支。
  - 保留对话路径的话，还要适配上游的页内换模型。
  - 为什么：上游重写过历史，两边没有共同祖先。本 fork 基线之后，上游又有 27 个提交，改了 687 个文件。模拟三方合并有 24 个文件冲突，其中 Go 文件 11 个：config.go 改成了 configField 注册表，worker_manager.go 删了 bootstrapModel。上游新加的 session_renewal.go 会定期轮换 Cookie，可能让本 fork 的 Cookie 回退很少触发。
  - 出处：上游 9de92b1（v0.4.0）；git merge-tree 模拟合并。
- [ ] 外部 CDP 拉到的 Cookie 改用 `aistudio.ParseCookieText` 处理：在 `fetchCDPCookies` 里直接复用它，不另写过滤。
  - 为什么：`Storage.getCookies` 返回的是整个浏览器的 Cookie，现在原样写进了账户状态。`ParseCookieText` 已经做了 google.com 域过滤、未分区判断和去重，也会校验必需的 Cookie。它在本 fork 基线里就有。
  - 出处：internal/cdpnative/cookies.go:72、sync.go:138；internal/app/auth_retry.go:185、:504；internal/aistudio/cookie_import.go:16、:56。
- [ ] Cookie 同步改成成功后才计 10 分钟冷却，失败时用短退避。
  - 为什么：`claimCDPSync` 在尝试之前就记下时间，一次瞬时失败后 10 分钟内都不会再试。
  - 出处：internal/app/auth_retry.go:235-249、:493。
- [ ] 写清 Cookie 回退的实际用法，并让设置页在非 cdp 后端下也能第一次填写这两项。
  - 文档：README.md、README_en.md、.env.example 写明 `CDP_ENDPOINT` 和 `CDP_HEADERS` 在任何 WAA 后端下都用于会话失效时从外部浏览器拉 Cookie（冷却 10 分钟）。docs/development.md 的变量表补上这两个变量。
  - 为什么：文档写的是「`WAA_BACKEND=cdp` 时使用」，实际上任何后端都会用。设置页的显示条件是 `waa_backend==='cdp' || 已有值`，已经配过的值在任何后端下都看得到，但非 cdp 后端下没法第一次填。
  - 出处：README.md:700-701、.env.example、internal/app/auth_retry.go:489、web/src/components/SettingsPanel.vue:808/825。
- [ ] 补跑 CI，并查清 push 到 main 为什么没有触发 Checks。
  - 做法：手动触发 Build And Release（workflow_dispatch 只构建、会连带跑 Checks，不发版）。
  - 为什么：cf2dd41 和 PR #1 的合并提交 73603e6 都没有 Actions 运行记录。v0.3.13-cdp.9 的 Release 资产是手动上传的，不是 CI 构建的。改了 internal/app 之后，全量 `go test ./internal/...` 没有跑过的记录。
  - 出处：GitHub Actions 运行记录；.github/workflows/checks.yml、build.yml。

## P2

- [ ] 按待办 1 的结果改后端说明。**待办 1 定了再做。**
  - 选修：README 第 20 行「双 WAA 后端」改成三种，标注 cdp 对话的已知问题，docs/development.md:359/398 补上 cdp。
  - 选砍：去掉 cdp 后端的说明。
  - 为什么：现在的文档把 cdp 和另外两个后端并列，没提对话会挂起；development.md 还说只有两种后端。
  - 出处：README.md:20/76/699/721、README_en.md、docs/development.md:359/398。
- [ ] 杂项：
  - 对 internal/api/account_tasks.go、admin.go 跑 gofmt；
  - 删掉三处重复的旧注释：internal/app/waa_backend.go:48、internal/config/config.go:339、.env.example:108；
  - 账户级 CDP endpoint 的回退统一走 `Account.EffectiveCDPEndpoint`。
  - 为什么：gofmt 问题是本 fork 引入的，CI 不查 Go 格式。`EffectiveCDPEndpoint` 现在只有测试在用，生产代码在 worker_manager.go 和 auth_retry.go 里各写了一份同样的回退。
  - 出处：internal/aistudio/accounts.go:894、internal/app/worker_manager.go、internal/app/auth_retry.go:213。
- [ ] **需你定**：要不要清理已合并的分支。
  - 可以删的：本地和远端的 `feat/external-cdp`；远端的 `fix/cooldown-scheduling`、`fix/issue-176`、`fix/issue-187`、`fix/hosted-tool-choice`、`fix/remove-http3`、`fix/stop-reason`、`fix/relogin-paste-imported`。
  - `legacy-poetry`、`legacy-uv` 是上游的镜像，留着。
  - 为什么：这些分支的内容都已经在 main 里。前三个 fix 是 main 的祖先，后四个的 patch 用 `git cherry` 看全是 `-`。上游也已经没有这些同名分支。
  - 出处：git merge-base --is-ancestor、git cherry。
