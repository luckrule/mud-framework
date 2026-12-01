#!/bin/sh
# 本地与 CI 共用的门禁脚本：依赖安装、格式、lint、typecheck 与测试。
# 用法：scripts/ci.sh [--skip-install]
set -e
cd "$(dirname "$0")/.."

if [ "$1" != "--skip-install" ]; then
  echo "==> install"
  bun install --frozen-lockfile
fi

echo "==> fmt:check"
bun run fmt:check

echo "==> lint"
bun run lint

echo "==> typecheck"
bun run typecheck

echo "==> test"
bun run test

# 测试退出码不反映 PostgreSQL 测试是否执行；这里只看进程环境，bun test 自行加载的 .env 不在判断范围内。
if [ -n "${MUD_TEST_POSTGRES_URL:-}" ]; then
  echo "CI gates passed"
else
  echo "CI gates conditionally passed: PostgreSQL 测试范围未验证（进程环境中 MUD_TEST_POSTGRES_URL 未设置或为空；ci.sh 不读取 .env）"
fi
