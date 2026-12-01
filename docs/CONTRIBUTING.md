# CONTRIBUTING

代码风格、依赖与写作约定见仓库根目录 `AGENTS.md`；产品承诺见 [INVARIANTS](INVARIANTS.md)，协议见 [PROTOCOL](PROTOCOL.md)。

## 开发环境

Bun 版本以 `.bun-version` 为准，最低要求见 `package.json` 的 `engines`。执行 `bun install` 安装依赖并由 `prepare` 启用 `.githooks`；使用 `--ignore-scripts` 时手动执行 `git config core.hooksPath .githooks`。

PostgreSQL 后端测试需要 `MUD_TEST_POSTGRES_URL`、PostgreSQL 14+、`READ COMMITTED` 会话默认值，以及创建 / 删除测试表、终止自身连接的权限。

## 本地门禁

`sh scripts/ci.sh --skip-install` 是完整门禁，pre-commit 与 CI 共用该脚本；单项命令见 `package.json`。只有结论行为 `CI gates passed` 才表示完整范围已验证；进程环境中 `MUD_TEST_POSTGRES_URL` 未设置或为空时门禁仍可通过，以免阻塞无数据库的本地提交，但结论行改为 `CI gates conditionally passed` 并标注 PostgreSQL 测试范围未验证，该范围以 CI 结果为准。ci.sh 只检查进程环境、不读取 `.env`，变量只写在 `.env` 时即使测试已连接数据库，结论行也标注未验证。框架核心测试不依赖真实数据库或网络，真实实现测试放在后端包、传输包或仓库级测试中。

## 提交与 PR

Conventional Commits 格式为 `<type>(<scope>): <中文主题>`，允许值与长度以 `.githooks/commit-msg` 为准；公共 API、线格式、接口签名或能力字段的破坏性变更在 type 或 scope 后加 `!`，不得夹在 `docs` 提交中。

PR 描述使用 `.github/PULL_REQUEST_TEMPLATE.md` 并链接 issue（`Closes #123` 或 `Refs #123`），CI 未通过不合并；类型与优先级只维护在 issue，状态规则见 [TRIAGE](TRIAGE.md)。
