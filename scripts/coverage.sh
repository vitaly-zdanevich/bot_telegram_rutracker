#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"

# Generate LCOV for SonarQube Cloud's Rust coverage importer. CI installs the
# matching rustup llvm-tools component, which cargo-llvm-cov selects itself.
if ! cargo llvm-cov --version >/dev/null 2>&1; then
  echo "cargo-llvm-cov is required. Install it with: cargo install cargo-llvm-cov --locked" >&2
  exit 1
fi

# Resolve system LLVM tools only when a non-rustup installation explicitly
# opts in. Arbitrary PATH tools may be incompatible with rustc's coverage data.
resolve_system_llvm_tools() {
	local llvm_cov_path
	local llvm_profdata_path

	if [[ -n "${LLVM_COV:-}" ]]; then
		return
	fi

	llvm_cov_path="$(command -v llvm-cov || true)"
	llvm_profdata_path="$(command -v llvm-profdata || true)"
	if [[ -z "$llvm_cov_path" || -z "$llvm_profdata_path" ]]; then
		echo "llvm-cov and llvm-profdata must both be available in PATH" >&2
		exit 1
	fi

	export LLVM_COV="${LLVM_COV:-$llvm_cov_path}"
	export LLVM_PROFDATA="${LLVM_PROFDATA:-$llvm_profdata_path}"
}

# Reject partial overrides because llvm-cov and llvm-profdata must come from a
# mutually compatible LLVM installation.
validate_llvm_overrides() {
	if [[ -n "${LLVM_COV:-}" && -z "${LLVM_PROFDATA:-}" ]] ||
		[[ -z "${LLVM_COV:-}" && -n "${LLVM_PROFDATA:-}" ]]; then
		echo "LLVM_COV and LLVM_PROFDATA must be set together" >&2
		exit 1
	fi

	if [[ -n "${LLVM_COV:-}" ]] &&
		(! command -v "$LLVM_COV" >/dev/null 2>&1 ||
			! command -v "$LLVM_PROFDATA" >/dev/null 2>&1); then
		echo "LLVM_COV and LLVM_PROFDATA must point to executable tools" >&2
		exit 1
	fi
}

validate_llvm_overrides
case "${RUTRACKER_COVERAGE_USE_SYSTEM_LLVM:-0}" in
	0) ;;
	1) resolve_system_llvm_tools ;;
	*)
		echo "RUTRACKER_COVERAGE_USE_SYSTEM_LLVM must be 0 or 1" >&2
		exit 1
		;;
esac
validate_llvm_overrides

mkdir -p target
cargo llvm-cov --locked --all-targets --lcov --output-path target/lcov.info
