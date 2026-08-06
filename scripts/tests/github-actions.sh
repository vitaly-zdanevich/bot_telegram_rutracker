#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"

# Keep Checkout pinned to the audited Node.js 24 release. A mutable major tag
# or older runtime can reintroduce GitHub's Node.js 20 deprecation warning.
expected_checkout_ref="actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"
mapfile -t checkout_refs < <(
	rg --no-filename --only-matching 'actions/checkout@[[:alnum:]._-]+' .github/workflows
)

if ((${#checkout_refs[@]} == 0)); then
	echo "no actions/checkout references found in GitHub workflows" >&2
	exit 1
fi

for checkout_ref in "${checkout_refs[@]}"; do
	if [[ "$checkout_ref" != "$expected_checkout_ref" ]]; then
		printf 'unexpected Checkout action: %s; expected %s (v7.0.1)\n' \
			"$checkout_ref" "$expected_checkout_ref" >&2
		exit 1
	fi
done
