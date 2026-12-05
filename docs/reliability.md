# 内核可靠性方案

## 微内核设计原则

- 内核只持有必须统一判断的服务绑定、作用域、修订、调用准入和资源归属。组件的执行、数据管理与业务策略由上层实现。组件启动、调用、清理和订阅者逻辑在内核状态锁之外执行。
- 用私有构造的接口约束权限。组件通过当前调用借用服务，准备结果消耗后才能提交一次。运行时通过当前服务绑定和实例准入状态检查长期句柄。
- 原生同进程组件属于可信代码。内核窗口只覆盖经服务容器登记的服务、清理回调和任务。资源的操作系统权限由部署环境管理。
- 每项内核要求关联失效后果、预期处理和验证证据。参考 seL4 对可信代码范围和验证假设的明确定义。参考 ISO 26262-6 软件开发阶段的需求、架构、单元及集成验证要求。ISO 26262 的适用范围是道路车辆功能安全。以下证据用于 AIOS 底座的工程验收。[seL4 验证范围](https://sel4.systems/Verification/proofs) · [ISO 26262-6](https://www.iso.org/standard/68388.html)

## 失效模式与影响分析

FMEA 条目按功能记录失效、影响、处理与证据。严重程度取决于具体产品的使用场景，产品接入时评估其系统级后果。[IEC 60812](https://webstore.iec.ch/en/publication/26359)

| 编号 | 失效模式与影响 | 内核要求 | 当前验证证据 |
| --- | --- | --- | --- |
| K01 | 选中的服务版本或类型错误，消费者启动后调用错误实现 | 注册时固定服务标识的 Rust 契约。运行任何组件前校验版本、唯一提供者与依赖图 | `tests/assembly.rs` 的缺失、版本冲突、契约碰撞和环检测 |
| K02 | 候选组件启动失败，部分新服务对外可见或旧组合中断 | 候选服务保持私有，失败后逆序清理登记资源，旧配置保持有效 | `failed_candidate_disposes_owned_effects_and_preserves_active_assembly` |
| K03 | 过期候选覆盖已提交配置 | 提交消耗准备结果，校验内核身份和基准修订 | TLA+ `CurrentBaseOnly`，Rust 并发边界用例和提交二次使用的编译失败检查 |
| K04 | 组件撤下后，旧句柄继续启动调用，或者正常切换导致在途调用失去原有依赖 | 停止接纳新工作，已经接纳的调用持有原修订对应的依赖。宿主报告故障后的调用准入另见 K09 | TLA+ `AdmissionUsesCurrent`，Rust 跨切换调用测试及服务借用逃逸的编译失败检查 |
| K05 | 下线时仍有任务使用资源，或任务卡住而底座误报清理完成 | 发出协作取消信号，排空完成前保留资源，超时后列出未结束的任务和调用 | TLA+ `NoReapWhileBusy`，Rust 协作取消及任务上限测试 |
| K06 | 订阅者积压或漏收状态变化，继续按过期状态行动 | 提交和事件写入同一状态临界区。历史溢出后返回最新状态 | TLA+ `NoticesFollowCommit`，`tests/events.rs` 的排序、隔离和快照恢复用例 |
| K07 | 清理回调失败，中断同一组件的其他清理 | 逐项记录清理失败，继续执行剩余回调 | `cleanup_failure_does_not_skip_remaining_callbacks` |
| K08 | 应用错过回收，或连续切换使多个退役修订积压，耗尽资源 | 每个作用域有单独的退役预算。超额时保留现行配置，回收后允许重试 | TLA+ `RetirementIsBounded`，`retirement_backlog_blocks_only_changes_in_the_affected_scope`。目标设备资源测量待验收 |
| K09 | 宿主已报告故障，替代组件启动失败或旧候选提交，使失效能力继续接收请求 | 独立撤回故障分支并通知任务取消。每次提交校验最新可用性。恢复后重新装配 | `observed_dependency_loss_revokes_callers_before_a_failing_replacement`、`latest_availability_blocks_prepared_components_even_without_an_active_assembly` 及在途依赖和恢复用例 |
| K10 | 成功变更仍重建无关组件，导致内部状态丢失、后台任务中断或资源占用增加 | 留用健康且依赖实例未变的组件。留用实例的句柄和后台任务连续有效 | `unrelated_switch_preserves_instance_handle_and_accounted_background_work`。在途调用测试覆盖传递依赖更换 |
| K11 | 候选或旧视图仍需访问依赖时，退出清理提前销毁共享实例 | 资源持有包含依赖闭包。待清理报告列出仍被其他视图持有的退役实例，持有结束后逆序回收 | `stale_candidate_releases_shared_dependency_after_its_own_cleanup` |
| K12 | 未提交或失效实例继续收发通知，或者跨主题读取不兼容的消息 | 校验主题契约、声明权限、作用域和当前实例。撤回时唤醒事件订阅者 | `tests/events.rs` 的契约冲突、跨作用域、实例更换和受管任务等待用例 |
| K13 | 生产者持续发送导致消息历史无界增长，或者慢订阅者看不到缺口 | 每个作用域和主题各自限制保留条数。返回缺口标记与保留的消息，按序继续读取 | `native_topics_preserve_scope_and_instance_authority_across_commits`。消息体积由产品约束 |
| K14 | 被挤出的消息在内核锁内运行析构，重入事件总线时死锁 | 先完成队列更新并释放内核锁，再释放消息 | `evicted_message_payloads_are_dropped_outside_the_kernel_lock` |
| K15 | 并行准备耗尽资源，或启动失败后的清理尚未完成便接受更多候选 | 启动前按内核及作用域取得候选名额。提交或私有清理完成后归还 | `capacity_counts_startup_until_candidate_cleanup_finishes` |
| K16 | 作用域关闭后仍接收新工作，或同名重建时旧权限与历史被沿用 | 先撤销准入，等待候选与退役工作结束。完成消息释放后归还作用域名额 | `closing_a_scope_stops_preparation_at_the_next_start_boundary`、`close_revokes_active_services_even_with_a_full_retirement_backlog`、`reopening_a_scope_starts_new_history_and_rejects_previous_authority` 及跨作用域回收用例 |
| K17 | 宿主根据旧服务版本选择能力，查询时却获得新版本或同名作用域的服务 | 原子读取当前绑定，并在按快照获取服务时同时校验作用域身份、修订和准入状态 | `registry_lookup_uses_the_inspected_revision_and_scope_incarnation` 及依赖失效、恢复用例 |
| K18 | 延迟到达的装配或关停指令影响已经变更、或同名重建的作用域 | 按快照执行的准备和关停在状态锁内同时校验作用域身份和修订。装配提交再次校验修订 | `registry_lookup_uses_the_inspected_revision_and_scope_incarnation` |
| K19 | 作用域得到错误的启动配置，或更新配置后留用不再匹配的实例 | 启动前校验配置类型和存在性。沿用实例要求配置对象和所有依赖实例一致。配置校验失败时仍执行已报告故障的撤回 | `configuration_is_validated_before_any_component_start`、`configured_updates_rebuild_only_the_changed_branch_in_one_scope`、`invalid_configured_selection_still_applies_a_reported_dependency_loss` |
| K20 | 并发装配或快速切换让两个实例争用一个独占资源 | 在启动回调前原子检查并预留本次全部独占资源。实例通过正常回收结束占用 | TLA+ `ReservationCoversEveryInstance`、`ReleaseFollowsCleanup`，以及冲突、在途调用和清理中的 Rust 测试 |
| K21 | 回收失败仍允许新实例争用资源，或过期恢复指令解除新故障 | 任何登记的清理失败都会保留该实例的独占资源。只有宿主基于当前失败凭据才能解除占用 | TLA+ `FailedResourcesRemainUnassigned`、`RecoveryUsesTheCurrentFailure`，以及 `failed_exclusive_cleanup_can_only_be_released_by_the_matching_observation` |
| K22 | 延迟的健康报告覆盖更新的故障判断，或向同名新作用域写入旧运行实例的状态 | 报告凭据绑定原作用域及派发顺序。内核原子校验并应用报告，过期结果不更改可用集合 | `asynchronous_availability_rejects_delayed_results_without_stopping_healthy_services`、`availability_tickets_cannot_override_combined_reports_or_cross_scope_incarnations` |
| K23 | 目标组件在候选准备期间失效后恢复，导致故障前的实例发布，或恢复后的组件被旧降级计划遗漏 | 记录目标组件的可用性变化，在启动边界和提交时重新校验。按最新记录重新计算可运行子集 | TLA+ `PublishingUsesCurrentAvailability`、`latest_availability_blocks_prepared_components_even_without_an_active_assembly`、`recorded_reconciliation_rejects_a_plan_when_a_suspended_component_recovers` |
| K24 | 同接口的命名服务被错误绑定，或组件借接口相同调用未声明的名称 | 用接口与名称一起校验发布、版本、准入和实例。保留同一接口的公共 Rust 契约 | `named_service_requirements_resolve_each_provider_and_version_separately`、`named_services_share_an_interface_and_switch_independent_bindings`、`a_factory_must_publish_the_exact_named_address_it_declared` |
| K25 | 异步挂起和取消过程中提前清理依赖，或调用恢复后进入已撤回的依赖 | 从首次成功准入到回调 Future 完成析构持续持有调用视图。每次进入依赖重新检查可用性 | `async_calls_keep_their_original_named_dependency_during_reconfiguration`、`dropping_an_async_call_unpins_the_retiring_instance_after_dropping_its_future`、`async_calls_cannot_enter_a_dependency_after_its_fault_is_reported`，以及异步借用逃逸的编译失败测试 |
| K26 | 大量挂起调用持续占用资源，或被拒绝的调用遗留额度 | 作用域与内核可限制在途顶层调用数。额度覆盖现行和退役修订，通过调用生命周期释放 | `scope_call_limit_counts_async_calls_through_retirement`、`kernel_call_limit_rolls_back_rejected_and_unwound_admissions` |
| K27 | 批次校验失败留下部分声明，或准备中的组件读到不一致的清单和工厂 | 先在私有快照校验整个批次，再发布完整注册表。候选准备始终使用同一份注册快照 | `a_live_catalog_update_preserves_preparing_assemblies_and_registers_new_dependencies`、`failure_in_a_runtime_batch_keeps_every_declaration_out_of_the_catalog` |
| K28 | 仍在使用的组件被撤销，或同名重新登记后沿用旧工厂和旧就绪状态 | 撤销前原子检查所有作用域持有关系。准备前复核工厂身份。撤销时废止待提交的旧可用性报告 | TLA+ `OutstandingWorkRetainsItsRegistration`，以及持有检查、旧报告和旧规划的 Rust 回归测试 |
| K29 | 可选服务失效造成可降级组件停摆，或降级后仍绑定失效提供者 | 只沿必须依赖传播撤回。已进入的服务调用在访问可选依赖时继续检查可用性。重组按最新的实际依赖重建 | `optional_imports_allow_absence_and_check_selected_provider_versions`、`losing_an_optional_provider_preserves_admission_and_rebuilds_changed_bindings` |
| K30 | 提供者集合未变但依赖绑定已互换，导致错误复用消费者，或可选目标失效后接入未经选择的服务 | 规划时校验声明的依赖和实际地址，按消费者比较绑定。调用与清理读取接纳时所在修订的绑定。可选目标失效后保留已配置的地址 | `swapping_dependency_routes_rebuilds_consumers_and_preserves_admitted_views`、`optional_dependency_routes_keep_their_targets_after_provider_loss` |
| K31 | 未发布候选的任务提早执行，准备失败后占满额度，或同修订候选的任务阻塞现行实例回收 | 准备期间占用同一作用域额度，线程等待提交结果。撤销候选时先结束等待线程。每次准备分配独立的任务归属身份 | TLA+ `TaskActivation`，以及 `an_activation_subscriber_receives_messages_and_wakes_when_withdrawn`、`startup_failure_returns_already_reserved_tasks_to_the_scope`、`parallel_candidates_share_task_budget_without_sharing_ownership` |
| K32 | 事件在读空和登记等待之间发生而导致漏唤醒，或取消等待后额度未归还 | 检查并登记在同一状态锁内完成。按等待身份撤销登记，按主题和实例权限选择唤醒对象。宿主唤醒回调在状态锁之外执行 | `async_topic_wait_preserves_lag_and_releases_its_registration_on_cancellation`、`async_event_waits_wake_for_commits_withdrawal_and_scope_close` |
| K33 | 服务组重排后仍按旧顺序接纳新请求，或某成员故障后被直接跳过 | 规划时校验全部成员，将有序地址纳入实例留用判断。每个成员都参加依赖检查和故障撤回，成员借用受本次调用视图约束 | `a_group_reorders_independently_of_its_providers_and_pins_admitted_order`、`group_plans_validate_members_and_allow_an_explicitly_empty_collection`，以及 `dependency_group` 的编译失败用例 |
| K34 | 关键任务失效后服务继续对外提供能力，或晚到的故障撤回了健康的替代实例 | 按任务所属实例检查现行和排空中的视图，沿必须依赖撤回。受影响的现行装配发布新的修订和故障通知。候选启动检查依赖的撤回状态 | `critical_activation_failure_revokes_reused_services_and_private_dependency_access`、`retired_critical_task_failure_leaves_a_replacement_with_the_same_id_active` |
| K35 | 宿主批准的装配影响与实际启动不一致，或目标状态变化后仍使用旧预览 | 预览与准备共用同一套留用规则。准备时复核作用域身份和修订、目标组件登记和可用性变化记录 | `previews_match_instance_changes_without_starting_or_reserving_components`、`previews_detect_selected_availability_and_factory_changes_without_a_new_revision` |
| K36 | 外部装配配置中的同名服务接到错误接口，或配置文本释放后依赖地址失效 | 通过已登记依赖的接口、主版本和角色解析地址。规划再次校验实际选择的提供者和最低次版本。计划只保存清单声明的地址 | `borrowed_route_names_are_checked_against_registered_contracts`、`runtime_configured_names_produce_the_same_bindings_as_typed_selections` |
| K37 | 多主题消息历史累计占用作用域内存，或者跨主题淘汰使订阅者漏报丢失 | 限定作用域内历史总条数和可选载荷额度，超限时淘汰最旧消息。单条超限在更改历史之前拒绝。保留主题最后淘汰的序号，使订阅者被唤醒后仍能读到丢失标记。载荷析构在状态锁外执行 | TLA+ `MessageRetention`，以及跨主题淘汰、超限拒绝和锁外析构的 Rust 测试 |
| K38 | 多个作用域各自符合任务上限却累计超出设备容量，或仅发出取消信号就过早释放额度 | 各作用域共享可配置的内核任务额度。任务票据持有额度，直到候选放弃或任务及其资源持有结束 | TLA+ `TaskActivation`，以及 `kernel_task_budget_spans_scopes_preparation_and_retirement`、`startup_failure_returns_already_reserved_tasks_to_the_scope` |
| K39 | 一套产品的清理回调长时间未返回，拖延另一套产品释放旧组件或关停 | 按作用域回收时，只处理指定作用域实例的在途工作、组件与事件历史。同步清理回调在状态锁外执行 | `scope_retirement_excludes_other_ready_or_running_cleanups`、`closing_scope_retains_its_slot_without_blocking_another_scope_cleanup` |
| K40 | 后台任务绕过依赖权限、调用限额，或借用同名替代实例的权限 | 从原任务实例申请当前组合上的调用准入。共用顶层调用额度，仅在本次借用操作中暴露声明依赖。退出后拒绝新操作 | `managed_task_service_operations_follow_owner_identity_and_call_admission` 和 `TaskContext::with_services` 的编译失败用例 |
| K41 | 低资源产品误用其他产品的容量配置，或首次装配放弃时失去专用额度 | 作用域实例保存自己的固定额度，并与全局准入同时检查。显式作用域只有完成关停和回收才释放名额。同名重开采用新配置和新事件身份 | TLA+ `ScopePolicyFollowsIncarnation`，以及独立额度、首次候选放弃和空作用域事件身份的 Rust 测试 |
| K42 | 已失去发布资格的候选继续启动组件，或回滚失败在中止时丢失 | 每次启动及准备结束时检查候选的基准修订。失效后停止新增启动，先释放受管任务，再回收组件，报告清理失败并保留失败的独占资源 | TLA+ `StartupUsesCurrent`，以及 `newer_commit_stops_following_startups_and_reports_interrupted_cleanup` |
| K43 | 后台任务取消异步操作时提前归还调用额度或释放回调仍借用的依赖 | 首次轮询校验任务实例与额度。回调 Future 结束或析构完成后归还调用额度。跨修订持有原视图，过期任务的新操作拒绝进入 | `dropping_a_task_service_future_retains_its_view_and_quota_through_destruction` 和 `TaskContext::with_services_async` 的编译失败用例 |
| K44 | 宿主漏算旧组合仍占用的额度，或把清除历史中的作用域视为已关闭 | 用量查询读取现行及退役组合，并报告作用域阶段。消息从总线移交清理后，用量显示清理阶段，作用域继续占用名额直至清理完成 | 异步调用退役、独立作用域配置、消息字节预算及作用域并行清理的 Rust 测试 |
| K45 | 空作用域尚无提交修订时无法校验运维指令，或旧回收指令作用于同名的新产品作用域 | 显式空作用域返回带作用域身份的修订零快照。按快照回收绑定作用域身份，并允许回收同一作用域后续修订产生的退役工作 | `explicit_empty_scopes_allow_guarded_control_before_the_first_commit` |
| K46 | 共享执行器提前运行私有任务，或退役后任务仍挂起并占用旧依赖 | 只在发布后交付任务。取消标记与执行器唤醒登记使用同一任务锁，唤醒在状态锁外执行。内核在 Future 析构完成前保留任务与依赖 | `asynchronous_tasks_dispatch_after_commit_and_drain_on_the_host_executor` |
| K47 | 执行器丢弃关键任务，或任务轮询失败后服务仍保持可用 | 活跃任务的意外析构、回调错误及轮询 panic 通过任务失败路径回报。按原实例身份撤回需要该任务的服务 | `executor_loss_and_poll_panics_withdraw_only_the_critical_async_task_owner` |
| K48 | 热切换或并行候选同时占用过多实例，或旧实例仍有引用或正在清理时便归还容量 | 候选启动前批量预留作用域和内核名额。按实例持有名额，留用时保持原预留，失败或排空后归还 | TLA+ `InstanceCapacity` 及 Rust 的私有候选、调用排空、清理和启动失败用例 |
| K49 | 宿主已撤销候选，候选仍启动后续组件、发布服务或隐藏清理错误 | 独立控制对象接纳一次取消请求，唤醒协作启动。发布前与取消竞争同一个决策点，失败后清理候选并返回清理错误 | TLA+ `CancelledCandidateCannotAdvance` 和 Rust 的启动等待、就绪取消与并发提交用例 |
| K50 | 异步启动挂起后依赖被提前释放，或中断时遗漏已登记的清理及独占资源故障 | 每次轮询先验证启动资格。私有准备保持依赖和名额，Future 析构先于任务与组件清理，捕获的析构错误纳入已有的独占资源保护 | `async_native_startup_uses_private_dependencies_and_typed_configuration` 和 `suspended_async_startup_disposes_its_future_before_private_cleanup` |
| K51 | 失效的异步候选一直挂起，耗尽装配名额或独占资源 | 使用同一个状态锁核验候选资格、保存当前执行器唤醒句柄，以及撤下失效候选的等待。作用域关闭、修订推进和目标可用性变化在锁外唤醒 | TLA+ `InvalidStartupReleases`，以及 `availability_changes_during_async_startup_poll_still_schedule_cleanup` 等 Rust 回归用例 |
| K52 | 等待异步替代服务就绪或取消时，故障服务仍可接纳调用或重新可见 | 先应用可用性并撤回故障分支，再等待私有启动。撤回生效后不随候选撤销。重试校验快照并按最新可用性重新解析依赖 | `async_reconcile_withdraws_faults_before_waiting_for_a_private_replacement` |
| K53 | 宿主低估新旧实例共存需要的名额，或把预览的容量当成已获得的名额 | 预览显示额外实例需求及观测到的额度。实际准备和提交各自检查当时用量。回收归还额度后，仍在有效修订上的预览可以使用 | `previews_match_instance_changes_without_starting_or_reserving_components` 和 `preview_reports_capacity_without_reserving_it_or_requiring_a_new_revision` |
| K54 | 宿主把计划移除的实例视为已释放资源，或把未发现冲突的预览视为已预留资源 | 预览和实际预留读取同一张占用表，包含私有启动、退役和清理失败尚未解除的占用。实际预留重新检查全部声明 | `preview_reports_exclusive_conflicts_from_start_through_retirement` 和 `failed_exclusive_cleanup_can_only_be_released_by_the_matching_observation` |
| K55 | 两个产品的服务地址与修订号相同，或关停后同名重建，导致旧引用操作了另一个实例 | 快照操作校验作用域身份和修订。调用只接纳句柄绑定的当前服务实例，已接纳的调用排空之前保留原作用域 | TLA+ `ScopedBindings` 和 `reopening_one_product_scope_preserves_the_others_bindings_and_rejects_old_authority` |
| K56 | 宿主分别读取注册表和创建游标，其间发生装配提交，造成漏收生命周期变更 | 在一次状态读取中获取注册表与同一修订的游标。历史溢出后可用相同接口重新建立完整基准 | `registry_subscriptions_pair_full_metadata_with_the_next_lifecycle_change` 和独立 Rust 包装配测试 |
| K57 | 宿主异步等待漏掉生命周期变更、绕过作用域额度或在同名重建后继续等待 | 等待前在同一状态锁内校验游标、检查历史和登记唤醒。宿主与组件共用额度。关停和取消均清除等待登记 | `host_lifecycle_waits_share_the_scope_quota_with_component_subscriptions` 和 `host_async_events_report_history_gaps_and_stop_at_scope_reopening` |
| K58 | 宿主刷新资源读数时把已过期的装配计划视为重新有效 | 刷新和实际准备共用作用域、修订、工厂身份和目标可用性检查。失败保留原预览，成功只更新资源读数 | Rust 的容量归还、独占资源故障恢复和工厂变更测试，以及独立 Rust 包装配测试 |
| K59 | 刷新后有其他候选抢先取得资源，宿主重建计划时改变已检查的配置 | 允许宿主保留原预览，用共享计划与配置的克隆尝试准备。每次尝试独立校验并预留，提交后旧预览不再生效 | Rust 的实例额度、独占资源测试及独立 Rust 包在准备竞争后的重试用例 |
| K60 | 异步宿主漏掉退役工作的完成通知，或等待期间占住执行器 | 在内核状态锁内检查已选退役组合并登记唤醒。调用和任务退出后释放各自的锁，再通知原作用域。取消归还等待额度 | `awaiting_retired_work_tracks_calls_and_tasks_of_the_inspected_retirements` |

## 形式化检查及范围

`verification/Assembly.tla` 描述一个作用域的常规装配协议。`Assembly.cfg` 设置两个并发候选、每个候选两个启动阶段、两个调用方和三个提交修订，通知与待回收修订的容量均为一。TLC 检查启动和发布使用当前基准，以及旧句柄、回收与事件顺序。模型允许在准备及就绪阶段取消候选，检查取消后的候选无法继续启动或发布。回调的协作唤醒和清理由 Rust 集成测试验证。

`verification/Availability.tla` 检查故障撤回和按记录重新装配。模型含一个提供者、一个依赖者、一个独立组件和两个并发候选，最多四个可见修订和两次可用性变化。故障报告、恢复、候选准备或失败、提交及在途调用可以交错。TLC 检查独立服务保持可见、新依赖调用只使用可用组件，以及目标提供者发生可用性变化后旧候选无法发布。

`verification/InstanceReuse.tla` 检查常规切换中实例的留用和回收。模型含一个服务位置、两个候选、三个修订以及各一个调用和任务。TLC 检查持有中的实例不会提前回收、任务的取消跟随实例退出、句柄只接纳对当前实例的调用。Rust 集成测试另外覆盖多个组件和传递依赖的组合。

`verification/Notifications.tla` 检查单个作用域内的消息准入与恢复。模型含一个主题、三个可见修订和最多四条消息，队列容量为一。TLC 比较订阅者读到的消息与完整历史，检查保留消息的顺序、缺口标记和失效实例的准入。跨主题、跨作用域及阻塞等待由 Rust 集成测试验证。

`verification/MessageRetention.tla` 检查同一作用域内两个主题共享历史额度。模型最多接纳五条消息，作用域保留上限为两条消息和三个计量单位。TLC 检查三种额度同时成立，逐主题对照完整历史，验证序号、淘汰缺口和恢复位置，覆盖主题历史被全部淘汰后的读取。单条过大拒绝、仅设置条数额度和异步唤醒由 Rust 测试验证。

`verification/ScopeLifetime.tla` 检查作用域创建、关闭、排空与同名再建。模型有三个候选位置、三个作用域名、每个名称最多两个实例和两个全局作用域名额。显式作用域可选择一个或两个并行候选名额。TLC 检查作用域额度在实例存续期间保持固定，并与全局准入一起生效。显式作用域须经关停和清理才释放名额。清理回调与事件游标由 Rust 集成测试覆盖。

`verification/ExclusiveResources.tla` 检查三个实例竞争两个独占资源的过程。其中一个实例必须同时取得两项资源。模型允许启动、退役、在途工作、清理和恢复指令交错，最多产生两次清理故障。TLC 检查实例全程持有所声明的资源、清理失败时资源仍无法分配，以及恢复指令只清除它观察到的故障。

`verification/ComponentRegistry.tla` 检查两个组件、两个装配位置和最多三次批量登记。登记、规划、准备、发布、退役及撤销可以交错。TLC 检查已准备、已发布和退役中的装配始终持有正确的登记身份。待提交的可用性报告和批次契约校验由 Rust 测试覆盖。

`verification/TaskActivation.tla` 含两个作用域的五个候选，每个作用域至多变更两次修订。每个作用域有两个任务名额，内核合计有三个。模型将发布、发出启动信号和任务准入分开，检查各作用域共享内核额度、提交和撤回只影响本作用域、任务只随所属实例生效、任务退出前组件不能回收。模型还检查一个实例的回收独立于其他候选持有的任务名额。

`verification/InstanceCapacity.tla` 有两个作用域、四个实例身份和三个装配视图位置。每个作用域拥有两个名额，内核合计三个。模型允许私有预留、启动、留用、发布、调用、退役和释放交错。TLC 检查各级容量、视图只能访问仍占名额的实例，以及最后一个视图释放后才允许回收名额。失败回调和资源析构由 Rust 用例验证。

`verification/StartupWake.tla` 有两个候选和两个作用域。两个候选可同处一个作用域，也可各处一个作用域。模型区分登记唤醒、初始化 Future 轮询、挂起、投递唤醒与回收，允许至多三次关停、修订推进或目标可用性变化。TLC 检查失效等待必有可投递的唤醒，同时检查无关变化不会唤醒仍有效的候选。在已进入的轮询能返回、唤醒会投递、宿主会调度且清理能完成的假设下，检查启动中失效的候选最终释放占用。Rust 并发测试另外验证唤醒发生在原轮询返回前的资源持有与回收。

`verification/ScopedBindings.tla` 有两个产品作用域，共用同一个服务地址。每个名称最多打开两次，每次最多提交两个修订。模型允许提交时留用或替换服务、从快照取得句柄、接纳调用、关停及同名重建相互交错。TLC 检查快照必须匹配当前作用域身份和修订，句柄只能进入原有绑定，排空前不可回收作用域，以及一个作用域的变更保持另一作用域的绑定。Rust 回归用同一组件 ID 和服务地址，在不同作用域运行各自的实例，并覆盖关停期间的真实异步调用、同名重建后的旧权限及邻居的服务与事件连续性。

GitHub Actions 使用 `verification/check.sh` 执行十二套模型。[TLC 项目说明](https://github.com/tlaplus/tlaplus)

模型抽象了 Rust 任务与锁的细节，协议检查由 Rust 集成测试和编译失败测试补充。活性、内存上限、崩溃恢复和目标设备性能分别依赖对应的实现与验证证据。组件或硬件故障的处理边界随产品安全要求继续细化。

双架构 CI 的运行时测试连续提交 256 次配置更新，每次切换都保留一个在途调用。测试逐次检查旧句柄的准入、在途调用的原实例视图、独立服务的连续可用性和逆序清理，并在结束时验证作用域释放。候选和退役额度均设为一，以验证清理后可以继续接受变更。[运行时测试](../tests/runtime.rs)

双架构 CI 另以独立 Rust 包验证空间和时间两个维度的装配。正常切换时，原调用沿接纳时的绑定完成。增强版故障恢复时，先通知撤回，替代来源就绪后再公布新绑定，随后验证关停、回收和注销。标准版与精简版从过渡前到回收后持续服务，其修订与事件游标保持原位。以上验证均通过宿主的公开接口运行。[跨包装配测试](../verification/native-composition/tests/product_profiles.rs)

## 资源基线

Linux x64 与 arm64 的 GitHub Actions 从交付压缩包中解出标准版、增强版和精简版参考程序。CI 验证包内校验值、无动态链接依赖与正常退役，然后对每个程序预热一次并采样 30 次。运行摘要记录包体、就绪耗时、RSS 与 PSS 中位数，以及启动到就绪的最大 RSS。最后一项取各轮 Linux `VmHWM` 和就绪时 RSS 的较大值。精简参考程序的文件及该 RSS 最大值分别要求低于 10,000,000 字节。实际产品的冷启动、工作负载峰值和设备开销继续在目标设备验收。

同一批二进制还通过正常的文件配置入口执行 17 次在线替换。CI 验证格式错误、缺少提供者和启动失败都保留当前服务与修订，相同配置再次提交也保持原修订。精简参考程序在本轮替换前后的最大 RSS 同样要求低于 10,000,000 字节。

受管任务样例用同一个可执行文件比较每任务独立线程与宿主主线程共享执行器。两种模式都让 32 个任务读取相同的已声明服务，等待关停。CI 在全部任务就绪时采集线程数、RSS 和 PSS，每种模式各测 15 次。每一轮都校验任务排空、无回收失败及作用域释放。结果衡量该空闲负载的调度成本，目标产品还需按真实任务、执行器配置和设备验收。[调度样例](../examples/task_scheduling.rs)
