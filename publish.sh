#!/usr/bin/env bash
# =============================================================================
# frp-rs crates.io 发布脚本
# 先检查（check + test + clippy），通过后按依赖顺序发布
# 用法: ./publish.sh [--dry-run] [--skip-check] [--skip-binaries]
# =============================================================================

set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

DRY_RUN=false
SKIP_CHECK=false
SKIP_BINARIES=false
REGISTRY="--registry crates-io"

for arg in "$@"; do
	case "$arg" in
	--dry-run) DRY_RUN=true ;;
	--skip-check) SKIP_CHECK=true ;;
	--skip-binaries) SKIP_BINARIES=true ;;
	--help | -h)
		echo "用法: $0 [--dry-run] [--skip-check] [--skip-binaries]"
		echo ""
		echo "选项:"
		echo "  --dry-run        仅模拟发布，不实际上传"
		echo "  --skip-check     跳过发布前检查"
		echo "  --skip-binaries  跳过 frps/frpc 二进制 crate（仅发布库 crate）"
		exit 0
		;;
	*)
		echo -e "${RED}未知参数: $arg${NC}"
		exit 1
		;;
	esac
done

# ---------------------------------------------------------------------------
# 工具函数
# ---------------------------------------------------------------------------
header() {
	echo ""
	echo -e "${CYAN}========================================${NC}"
	echo -e "${CYAN}  $1${NC}"
	echo -e "${CYAN}========================================${NC}"
}

ok() { echo -e "  ${GREEN}✓${NC} $1"; }
err() { echo -e "  ${RED}✗${NC} $1"; }
info() { echo -e "  ${CYAN}→${NC} $1"; }

die() {
	echo -e "\n${RED}${BOLD}✗ 发布中止: $1${NC}"
	exit 1
}

# ---------------------------------------------------------------------------
# 工具链检测（frp-rs 需要 Rust 1.85+ / edition 2024）
# ---------------------------------------------------------------------------
ORIGINAL_TOOLCHAIN=$(rustup default 2>/dev/null | sed 's/ .*//' || echo "stable")

PUBLISH_TOOLCHAIN=""
for tc in 1.92 1.92.0 1.91.1 1.88 1.87 1.86 1.85 stable nightly; do
	if rustup toolchain list 2>/dev/null | grep -q "$tc-x86_64-unknown-linux-gnu"; then
		PUBLISH_TOOLCHAIN="$tc"
		break
	fi
done
[ -z "$PUBLISH_TOOLCHAIN" ] && PUBLISH_TOOLCHAIN="$ORIGINAL_TOOLCHAIN"

restore_toolchain() {
	[ -n "${ORIGINAL_TOOLCHAIN:-}" ] && rustup default "$ORIGINAL_TOOLCHAIN" 2>/dev/null || true
}
trap restore_toolchain EXIT

# ---------------------------------------------------------------------------
# 发布准备
# ---------------------------------------------------------------------------
header "发布准备"
CRATE_VERSION=$(grep '^version = ' crates/frp-common/Cargo.toml | head -1 | sed 's/.*"\(.*\)"/\1/')
VERSION="${CRATE_VERSION}"

rustup default "$PUBLISH_TOOLCHAIN" 2>/dev/null || true

echo -e "  版本:         ${BOLD}$VERSION${NC}"
echo -e "  原始工具链:   $ORIGINAL_TOOLCHAIN"
echo -e "  发布工具链:   $PUBLISH_TOOLCHAIN ($(rustc --version))"
echo -e "  模拟模式:     $DRY_RUN"
echo -e "  跳过二进制:   $SKIP_BINARIES"
echo ""

if $DRY_RUN; then
	info "dry-run 模式：不会实际上传到 crates.io"
fi

# ---------------------------------------------------------------------------
# 发布前检查
# ---------------------------------------------------------------------------
if ! $SKIP_CHECK; then
	header "1. cargo check"
	cargo check --workspace --all-targets || die "cargo check 失败"
	ok "cargo check 通过"

	header "2. cargo test"
	cargo test --workspace || die "cargo test 失败"
	ok "cargo test 通过"

	header "3. cargo clippy"
	cargo clippy --workspace --all-targets -- \
		-D clippy::all -A clippy::pedantic || die "clippy 失败"
	ok "clippy 通过"

	header "4. cargo doc"
	cargo doc -p frp-common -p frp-server -p frp-client --no-deps || die "doc 生成失败"
	ok "doc 生成通过"
else
	info "跳过发布前检查 (--skip-check)"
fi

# ---------------------------------------------------------------------------
# 发布（按依赖顺序）
# ---------------------------------------------------------------------------
PUBLISH_ARGS="--allow-dirty $REGISTRY"
if $DRY_RUN; then
	PUBLISH_ARGS="--dry-run $PUBLISH_ARGS"
fi

publish_crate() {
	local name="$1"
	local extra_args="${2:-}"

	header "发布 $name v$VERSION"
	info "工具链: $(rustc --version)"

	if cargo publish -p "$name" $PUBLISH_ARGS $extra_args 2>&1; then
		ok "$name 发布成功"
	else
		err "$name 发布失败"
		if $DRY_RUN; then
			err "dry-run 模式，继续检查下一个..."
		else
			die "$name 发布失败，中止"
		fi
	fi
}

# 第一层：基础库（无内部依赖）
publish_crate "frp-common"

# 第二层：核心库（依赖 frp-common，互不依赖）
publish_crate "frp-server"
publish_crate "frp-client"

# 第三层：二进制 crate（依赖核心库）
if ! $SKIP_BINARIES; then
	publish_crate "frps"
	publish_crate "frpc"
else
	info "跳过二进制 crate (--skip-binaries)"
fi

# ---------------------------------------------------------------------------
# 完成
# ---------------------------------------------------------------------------
header "发布完成"

if $DRY_RUN; then
	info "这是 dry-run 模式，未实际上传"
	echo ""
	info "实际发布命令: $0"
else
	echo -e "  ${GREEN}${BOLD}✓ 全部发布成功！${NC}"
	echo ""
	echo -e "  ${CYAN}已发布:${NC}"
	echo -e "    frp-common  ${GREEN}$VERSION${NC}"
	echo -e "    frp-server  ${GREEN}$VERSION${NC}"
	echo -e "    frp-client  ${GREEN}$VERSION${NC}"
	if ! $SKIP_BINARIES; then
		echo -e "    frps        ${GREEN}$VERSION${NC}"
		echo -e "    frpc        ${GREEN}$VERSION${NC}"
	fi
	echo ""
	echo -e "  ${CYAN}安装: cargo install frps frpc${NC}"
fi
