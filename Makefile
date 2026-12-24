.PHONY: check-comments

COMMENTS_BASE ?= origin/main
PUBLISHED_CRATES := $(foreach m,$(wildcard crates/*/Cargo.toml),$(if $(shell grep -E '^publish *= *false' $(m)),,$(patsubst %Cargo.toml,%,$(m))))

check-comments:
	uv run --script skills/helix/scripts/check-comments.py --base "$(COMMENTS_BASE)" $(foreach c,$(PUBLISHED_CRATES),--public-api '$(c)*')
