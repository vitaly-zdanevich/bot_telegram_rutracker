#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
coverage_script="$repo_root/scripts/coverage.sh"
test_dir="$(mktemp -d)"
mock_bin="$test_dir/bin"
observed_env="$test_dir/coverage-env"

# Keep every generated fixture under one known temporary directory.
cleanup() {
	rm -rf "$test_dir"
}
trap cleanup EXIT

mkdir -p "$mock_bin"

# Record the LLVM overrides received by the coverage command. The version
# probe must succeed so the wrapper reaches its tool-selection logic.
cat >"$mock_bin/cargo" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

if [[ "$*" == "llvm-cov --version" ]]; then
	exit 0
fi

printf '%s\n' "${LLVM_COV-unset}" "${LLVM_PROFDATA-unset}" >"$COVERAGE_TEST_OBSERVED_ENV"
EOF

# These PATH tools deliberately exist to reproduce the CI mismatch risk.
cat >"$mock_bin/llvm-cov" <<'EOF'
#!/usr/bin/env bash
exit 0
EOF
cat >"$mock_bin/llvm-profdata" <<'EOF'
#!/usr/bin/env bash
exit 0
EOF
chmod +x "$mock_bin/cargo" "$mock_bin/llvm-cov" "$mock_bin/llvm-profdata"

env \
	-u LLVM_COV \
	-u LLVM_PROFDATA \
	-u RUTRACKER_COVERAGE_USE_SYSTEM_LLVM \
	PATH="$mock_bin:$PATH" \
	COVERAGE_TEST_OBSERVED_ENV="$observed_env" \
	"$coverage_script"

expected_env=$'unset\nunset'
actual_env="$(<"$observed_env")"
if [[ "$actual_env" != "$expected_env" ]]; then
	printf 'coverage wrapper unexpectedly selected PATH LLVM tools:\n%s\n' "$actual_env" >&2
	exit 1
fi

env \
	-u LLVM_COV \
	-u LLVM_PROFDATA \
	RUTRACKER_COVERAGE_USE_SYSTEM_LLVM=1 \
	PATH="$mock_bin:$PATH" \
	COVERAGE_TEST_OBSERVED_ENV="$observed_env" \
	"$coverage_script"

expected_env="$mock_bin/llvm-cov"$'\n'"$mock_bin/llvm-profdata"
actual_env="$(<"$observed_env")"
if [[ "$actual_env" != "$expected_env" ]]; then
	printf 'coverage wrapper did not select opted-in system LLVM tools:\n%s\n' "$actual_env" >&2
	exit 1
fi

partial_override_error="$test_dir/partial-override-error"
if env \
	-u LLVM_PROFDATA \
	LLVM_COV="$mock_bin/llvm-cov" \
	RUTRACKER_COVERAGE_USE_SYSTEM_LLVM=1 \
	PATH="$mock_bin:$PATH" \
	COVERAGE_TEST_OBSERVED_ENV="$observed_env" \
	"$coverage_script" 2>"$partial_override_error"; then
	echo "coverage wrapper accepted a partial LLVM override" >&2
	exit 1
fi

if [[ "$(<"$partial_override_error")" != *"LLVM_COV and LLVM_PROFDATA must be set together"* ]]; then
	echo "coverage wrapper returned the wrong partial-override error" >&2
	exit 1
fi
