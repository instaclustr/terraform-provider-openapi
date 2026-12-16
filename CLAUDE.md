# Terraform Provider OpenAPI (Instaclustr fork)

## Branches: specs and code are kept apart

- **Specs branch** (this checkout, `feature/instaclustr-speckit-releases`): holds only `specs/` and
  `.specify/` (`spec.md`, `plan.md`, `tasks.md` and the other design documents). Every Spec Kit
  command that writes them (`/speckit-specify`, `-clarify`, `-plan`, `-tasks`, `-converge`,
  `-analyze`) runs here.
- **Code branch** (for example `feature/INS-45117-ignore_changes_lifecycle`): production code, tests
  and `docs/`. It is worked on in a git worktree, never in this checkout.

## Implementing code (`/speckit-implement` or any code change for a spec)

1. Run `git worktree list`. If the code branch already has a worktree, use it.
2. Otherwise create one next to the repository:
   `git worktree add ../terraform-provider-openapi-worktrees/<TICKET> <code-branch>`
   (add `-b <code-branch>` when the branch does not exist yet).
3. Say which worktree and branch you are using before editing anything. If the code branch or the
   worktree location is unclear, ask instead of guessing.
4. Make every code, test and `docs/` change, and run the quality gates (`go test`, `gofmt`,
   `go vet`), inside the worktree.
5. Read `tasks.md` from this checkout and tick completed tasks there. That is the only file written
   in this checkout while implementing.
6. Never commit code to the specs branch or spec files to the code branch. Commit on each branch
   separately, and only when asked.

The full rule is in `.specify/memory/constitution.md` (Development Workflow & Quality Gates).
