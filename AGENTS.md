# Global instructions

## Search

- Prefer `rg` (ripgrep) over `grep` for searching file contents.
- Prefer `rg --files` over `find` for listing files by name or pattern.
- Use plain `grep` only when ripgrep is unavailable or when its behavior is specifically required (for example, searching non-text input with `grep -a`, or a pipeline that depends on GNU grep flags).
