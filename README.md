# AIOS Kernel

AIOS 的纯 Rust 组件运行时。它支持运行中登记组件、解析依赖、装配、替换和撤回服务，并向订阅者报告已经生效的装配变更。各版 AIOS 使用同一套接口选择各自需要的组件。

[架构方案与验收条件](docs/architecture.md)

[微内核可靠性方案与失效分析](docs/reliability.md)

## GitHub Actions 验证

[查看 Rust CI](https://github.com/zyw02/aios-kernel/actions/workflows/ci.yml)

CI 在 Linux x64 和 arm64 上执行格式检查、Clippy、Rust 测试和两个原生配置的运行验证。两份示例使用同一份 Rust 内核和服务接口，启动时传入类型化配置。完整示例额外编入一个服务实现并在线切换。TLA+ 状态模型由独立的 CI 任务检查。

[跨包装配验收](verification/native-composition/tests/product_profiles.rs) 让标准版、增强版和精简版的参考配置在同一个内核中运行。组件以独立 Rust 包提供，宿主运行时登记并装配。测试验证正常切换期间旧调用能完成，以及增强版故障撤回、等待异步替代组件、提交和卸载期间，另两版持续提供原有服务。
