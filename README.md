# AIOS Kernel

AIOS 的纯 Rust 组件运行时。它解析组件依赖，在运行中装配、替换和撤回服务，并向订阅者报告已经生效的变更。各版 AIOS 使用同一套接口选择各自需要的组件。

[架构方案与验收条件](docs/architecture.md)

[微内核可靠性方案与失效分析](docs/reliability.md)

## 本地验证

```sh
cargo test --locked
cargo run --locked --example native_profiles
cargo run --locked --example native_profiles --features example-expanded
sh verification/check.sh
```

两个示例构建使用同一份 Rust 内核和服务接口。完整示例额外编入一个服务实现并在线切换。状态模型需要 Java，构建 Rust 内核只需要 Rust 工具链。
