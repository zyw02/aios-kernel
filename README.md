# AIOS Kernel

AIOS 的纯 Rust 组件运行时。它支持运行中登记组件、解析依赖、装配、替换和撤回服务，并向订阅者报告已经生效的装配变更。各版 AIOS 使用同一套接口选择各自需要的组件。

[架构方案与验收条件](docs/architecture.md)

[微内核可靠性方案与失效分析](docs/reliability.md)

## GitHub Actions 验证

[查看 Rust CI](https://github.com/zyw02/aios-kernel/actions/workflows/ci.yml)

CI 在 Linux x64 和 arm64 上执行格式检查、Clippy、Rust 测试和两个原生配置的运行验证。两份示例使用同一份 Rust 内核和服务接口，启动时传入类型化配置。完整示例额外编入一个服务实现并在线切换。TLA+ 状态模型由独立的 CI 任务检查。

[跨包装配验收](verification/native-composition/tests/product_profiles.rs) 将接口、调用方和替代服务拆成独立 Rust 包。宿主构建时链接这些包，运行时登记组件并选择装配。测试在同一个内核运行两套产品配置，验证一个作用域在线更换服务时，旧调用能完成，另一个作用域继续服务。
