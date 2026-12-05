# AIOS Kernel

AIOS 的纯 Rust 组件运行时。它支持运行中登记组件、解析依赖、装配、替换和撤回服务，并向订阅者报告已经生效的装配变更。各版 AIOS 使用同一套接口选择各自需要的组件。

[架构方案与验收条件](docs/architecture.md)

[微内核可靠性方案与失效分析](docs/reliability.md)

## GitHub Actions 验证

[查看 Rust CI](https://github.com/zyw02/aios-kernel/actions/workflows/ci.yml)

CI 在 Linux x64 和 arm64 上执行格式检查、Clippy、Rust 测试和两个原生配置的运行验证。两份示例使用同一份 Rust 内核和服务接口，启动时传入类型化配置。完整示例额外编入一个服务实现并在线切换。TLA+ 状态模型由独立的 CI 任务检查。

[跨包装配验收](verification/native-composition/tests/product_profiles.rs) 让标准版、增强版和精简版的参考配置在同一个内核中运行。组件以独立 Rust 包提供，宿主运行时登记并装配。测试验证正常切换期间旧调用能完成，以及增强版故障撤回、等待异步替代组件、提交和卸载期间，另两版持续提供原有服务。

## 在 Linux 设备复测

成功的 CI 运行提供 `aios-reference-x86_64` 和 `aios-reference-aarch64` 下载，保留 14 天。每个压缩包包含三份静态链接的参考程序、源码提交号、文件校验值和 Linux 复测脚本。解压到独立目录后运行相应程序。

```sh
sha256sum --check SHA256SUMS
./compact
./standard
./enhanced
python3 profile_sample.py --reference-profiles .
```

CI 对解压后的同一批文件运行上述资源测试。精简参考程序的文件大小和启动到就绪期间的峰值 RSS 必须各低于 10 MB，每项的上限为 10,000,000 字节。目标设备复测需要 Python 3 及可读取进程内存的 Linux `/proc`。实际产品仍需用自己的组件和设备验收。

## 运行时装配

参考宿主读取 UTF-8 配置。文件中的 `source` 选择报告组件的数据来源，`text` 是该来源的启动配置。精简版支持 `primary`，标准版增加 `expanded`，增强版再增加异步启动的 `recovered`。以下命令在同一进程中切换标准版的数据来源。

```sh
printf 'source=primary\ntext=local report\n' > initial.conf
printf 'source=expanded\ntext=expanded report\n' > updated.conf
printf 'apply updated.conf\nread\nquit\n' | ./standard --config initial.conf --interactive
```

`apply` 先校验配置和装配计划，再准备并发布候选。配置无误且内容发生变化才推进修订。失败时可以用 `read` 继续读取当前服务。省略 `--interactive` 时，程序装配并读取一次后退出。
