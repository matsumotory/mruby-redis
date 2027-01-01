# AGENTS.md

Humans and AI agents (Claude Code, Codex, and others) follow the same rules here. Read README.md before editing.

## Commit messages

- Write every commit with a subject and a body. The subject says what changed. The body states what changed, why it changed (the request, issue, or finding it answers), and what was checked (the tests and commands run and their results, and what was not checked). Do not leave subject-only commits.
- Write the pull request description the same way. Merge with a merge commit (`gh pr merge --merge`), which keeps every commit of the branch and takes the description as its body. Do not squash or rebase.
- Put into one pull request, and into one commit, only changes that share one reason and can be reverted on their own. Keep code together with its tests and the documentation of the change, and keep together changes that do not work apart. Make one improvement at a time, and write what it was expected to change and what happened when it ran. The number of pull requests is not a goal.
- Commits and pull requests record what was done, in the order it was done. For an approach that was tried and dropped, the body says what was tried, what happened and why it was dropped. Changes and fixes go on top as new commits. Once something is committed, do not tidy it up with an amend, a rebase, a reset or a force push, not even before the push. The only reason to rewrite history is content that must not be seen outside, such as a secret. Discuss with the repository's owner first whether it is right to do so, and do not describe the removed content in public.
