# Global instructions

## Search

- Prefer `rg` (ripgrep) over `grep` for searching file contents.
- Prefer `rg --files` over `find` for listing files by name or pattern.
- Use plain `grep` only when ripgrep is unavailable or when its behavior is specifically required (for example, searching non-text input with `grep -a`, or a pipeline that depends on GNU grep flags).

## Inference API

- the inference api `metacentrum` is limited to 4 parallel requests. This is handled by a opencode proxy plugin, so you can use as many subagents as you want, but do not treat subagents that have not done any work as stuck, their requests are simply in queue.
