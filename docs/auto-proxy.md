# V6：自动选择本地代理（7890 / 7897）

适用于经常在两个本地 HTTP 或 mixed 代理端口之间切换的用户。使用前确认代理允许 HTTPS CONNECT，并正常验证 TLS 证书。

## Windows

新安装或升级（退出 Codex，先从旧安装目录运行卸载脚本；不要先删除旧目录）：

    powershell -NoProfile -ExecutionPolicy Bypass -File scripts\install.ps1 -Proxy auto

固定代理参数仍然可用，例如 -Proxy http://127.0.0.1:7897。自动模式不改变 Codex 的账号、模型、推理等级或请求正文。

## 自动选择规则

- 有新请求时，同时探测本地 7890、7897 到配置的 HTTPS 上游的 CONNECT 与经过证书验证的 TLS 握手。探测不发送模型请求，也不携带账号凭证。
- 健康结果缓存 45 秒；只有新请求到来时才刷新。全部不可用时至少间隔 5 秒重新检测，单次检测最长等待约 15 秒。
- 两条线路都正常时优先选择握手耗时较低者；很小的延迟差异不触发切换。
- 请求尚未发送且发生明确的网络连接故障时，可以选择另一个健康端口，故障端口冷却 15 秒。
- 同一逻辑推理请求只要已经提交过 POST，所有重试均固定原线路；发送后的传输中断、已提交的 SSE、429、401、403、用量或访问限制不触发代理切换。已建立的连接不会被主动迁移。
- 两条线路都不可用时返回本地 503，不会偷偷改为直连。V5 的保守重试限制不增加，仍遵守 Retry-After，不重试普通限流、额度或权限错误。
- TLS 握手速度反映网络质量，不保证模型响应速度，也不能增加服务端容量或规避任何服务端限制。

查看日志：

    Get-Content "$HOME\.codex-overload-fix\relay.log" -Tail 30 -Wait

示例（数值为说明性示例）：

    diagnostic: response-compat v6 (auto proxy health and V5 retry guard)
    relay listening on 127.0.0.1:8787 -> https://chatgpt.com/backend-api/codex via auto
    diagnostic: auto proxy health (verified TLS) 7890=unavailable 7897=0.520s
    diagnostic: auto proxy selected port=7897 previous=none
    [12345] diagnostic: request proxy_port=7897

运行离线模拟回归测试：

    python -m unittest discover -s tests -p test_auto_proxy.py -v

上述测试不会连接真实模型服务。Windows 真实代理环境仍需验证。
