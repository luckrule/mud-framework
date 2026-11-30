# Issue 分诊

维护者约定，不构成对外 SLA。

## 标签

| 维度     | 标签                                                                                                                   | 规则                                     |
| -------- | ---------------------------------------------------------------------------------------------------------------------- | ---------------------------------------- |
| 入口     | `bug`、`enhancement`                                                                                                   | 来源或横切关注，不是类型/优先级。        |
| 类型     | `capacity`、`contract`、`events`、`release`、`decision`、`testing`、`maintenance`、`tooling`、`documentation`、`other` | 恰好一个。                               |
| 优先级   | `P0`、`P1`、`P2`                                                                                                       | 恰好一个。                               |
| 阻塞     | `blocked`                                                                                                              | 被依赖或决策卡住时加，解除或关闭后移除。 |
| 关闭原因 | `duplicate`、`invalid`、`wontfix`                                                                                      | 关闭时使用其一。                         |

统一模板不预置标签，类型与优先级由维护者补齐并维护。按 issue 的主要目标选唯一类型：`testing` 用于测试覆盖、测试支持和验证证据；`maintenance` 用于内部清理、简化和例行维护；`tooling` 用于开发工具、CI、hooks 和仓库工具；`documentation` 用于文档、注释和流程说明。类型不决定优先级。开放问题走 Discussions。

## 原生状态

| 状态   | 信号                               |
| ------ | ---------------------------------- |
| 待分诊 | 缺类型或优先级                     |
| 可开始 | 类型与优先级齐备，且没有 `blocked` |
| 进行中 | 有 assignee                        |
| 评审中 | 有 open PR                         |
| 完成   | issue closed                       |

待分诊取以下两组的并集，分别查询：

- 缺类型：`is:issue is:open -label:capacity -label:contract -label:events -label:release -label:decision -label:other -label:testing -label:maintenance -label:tooling -label:documentation`。
- 缺优先级：`is:issue is:open -label:P0 -label:P1 -label:P2`。

## 优先级

- **P0**：契约失效、数据丢失、安全、热升级或连接保活失败，且没有可行绕过。当天处理。
- **P1**：可靠性或可用性显著受损；有绕过但成本高。进入当前阶段。
- **P2**：改进项或有界风险。进入 backlog。

以上是内部排期规则，不是协议承诺。
