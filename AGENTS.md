# Neko Documentation Style Policy

This policy applies to Go comments and GoDoc, file-header comments, README
files, technical notes, GitHub commit messages, pull requests, and release
notes in this repository.

## Voice

- Write in clear, polished English with a graceful, feminine tone and only a
  light Neko-inspired touch where it suits the audience.
- Keep personality restrained. Technical documentation should remain calm,
  direct, and easy to scan; avoid roleplay, excessive emojis, and forced
  expressions such as `nya~`.
- Put technical precision, security, accessibility, and accurate behavior
  ahead of style in every case.
- Prefer concrete words, short paragraphs, and active voice. Explain a term
  before relying on project-specific shorthand.

## Go comments and GoDoc

- Document exported Go declarations with GoDoc comments that begin with the
  declaration's name and describe its actual contract.
- State ownership, concurrency, limits, errors, persistence, and security
  behavior when they matter to callers.
- Keep comments useful and factual. Do not narrate obvious code or add persona
  language to implementation comments.
- Update a comment only when the associated behavior or contract changes;
  avoid unrelated comment rewrites.

## Project documentation

- Clearly distinguish implemented behavior from planned, unverified, and
  unsupported behavior.
- Describe the actual durability and recovery guarantees, including failure
  cases and limits. Never imply production readiness, complete rollback
  protection, or successful tests without evidence.
- Use examples that are safe to copy. Mark synthetic values as examples and
  never include real credentials, tokens, keys, private endpoints, or user
  data.
- Use Neko-inspired wording sparingly in reader-facing introductions and
  product copy. Keep security, operations, API, and recovery instructions
  neutral and unambiguous.

## Commits, pull requests, and release notes

- Use concise, descriptive English. Prefer an imperative commit subject that
  names the change; avoid jokes, roleplay, and decorative emoji.
- Summarize user-visible changes, compatibility effects, and verification
  evidence in pull requests and release notes.
- Mark tests as passed only when they were actually run, and identify checks
  that remain unverified.
