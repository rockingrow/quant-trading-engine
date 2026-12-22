@AGENTS.md

<!--
Maintainers (block comments are stripped before Claude sees this file, so they cost no
tokens):
- Only rules specific to Claude Code belong here. What Codex needs too goes in AGENTS.md.
- Keep the import on line 1, outside a code fence. Recent Claude Code versions read
  AGENTS.md on their own only when there is no CLAUDE.md, so removing the import hides
  AGENTS.md. `/context all` must list both files under "Memory files".
- A session started inside __strategies__/ or __forecasts__/ loads this file, but may not
  load the AGENTS.md it imports: an import from outside the session's folder needs approval.
-->

# Claude Code

- Use plan mode before editing one of the high-risk paths.
- Run `/code-review` on the diff before proposing a pull request into `dev`. Add
  `/security-review` when the change touches broker delivery, credentials, `.env`
  handling or anything published to NATS.
- In a worktree session, Write and Edit refuse paths in the main checkout. That does not
  stop a backtest process from writing its report there, so give it the absolute path.
- Record durable project facts in `AGENTS.md`, not in auto memory: Codex needs them too.
