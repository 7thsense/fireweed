.PHONY: check-comments

COMMENTS_BASE ?= origin/main

check-comments:
	uv run --script skills/helix/scripts/check-comments.py --base "$(COMMENTS_BASE)"
