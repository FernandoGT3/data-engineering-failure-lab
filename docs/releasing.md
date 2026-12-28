# Publishing the project

**Nothing on this page has been done.** There is no remote, no tag, no release and no published site, and the
workflows have never run on GitHub. Every step needs the owner's decision.

## 1. Decide which email address becomes public

Git stores the author's address in every commit, and a push publishes it for good. Removing it afterwards does not
reach existing clones.

| | Keep the history | Use a `noreply` address |
|---|---|---|
| What it means | Push as it is | Rewrite all commits first, with the address from GitHub's *Settings → Emails* |
| Commits count for the profile | If the address is confirmed on the account | Yes |
| Commit hashes | Stay | All change. Harmless before the first push, and disruptive after it |
| Address visible to anyone | Yes | No |

To rewrite, work on a fresh clone, so that the original stays untouched. This needs
[git-filter-repo](https://github.com/newren/git-filter-repo):

```bash
git clone --no-local data-engineering-failure-lab publish && cd publish
printf '%s\n' '<name> <ID+user@users.noreply.github.com> <current address>' > ../mailmap
git filter-repo --mailmap ../mailmap
git config user.email 'ID+user@users.noreply.github.com'
```

Then compare the trees: `git rev-parse HEAD^{tree}` must be the same in both. In either case, *Block command line
pushes that expose my email* in the same settings protects against an accident.

## 2. Check

```bash
git status --short
git log --format='%an <%ae> | %cn <%ce>' | sort -u
git log --format='%(trailers)' | sort -u
uv sync --locked --extra dagster
uv run --extra dagster pytest
uv run ruff check . && uv run ruff format --check .
uv run failure-lab demo
uv run failure-lab check-export reports/demo
```

## 3. Create the repository

On GitHub, create an **empty** repository, without a README, a license or a `.gitignore`. It can be private at first.
GitHub Pages needs a public repository on the free plan.

- **Description:** `Reproducible lab for data pipeline failures: silent corruption, detection and recovery, judged by an independent ground truth.`
- **Topics:** `data-engineering`, `data-quality`, `data-pipelines`, `data-observability`, `fault-injection`,
  `chaos-engineering`, `reliability`, `idempotency`, `dbt`, `duckdb`, `dagster`, `python`

```bash
git remote add origin git@github.com:<owner>/data-engineering-failure-lab.git
git push -u origin main
```

Then, in the settings:

- *Actions → General*: read-only default permissions for workflows. Each job asks for what it needs.
- *Rules*: protect `main`, and require the jobs `lint`, `core`, `dagster` and `demo` once they have run.
- *Advanced Security*: private vulnerability reports, Dependabot alerts, and secret scanning with push protection.

## 4. Look at the first CI run

This is the first time that the workflow really runs. Up to now it was only checked locally: the same commands in a
clean clone, and both workflow files with `actionlint` and `zizmor`.

| Job | Proves |
|---|---|
| `lint` | Style, and no known vulnerability in `uv.lock` |
| `core` | The whole suite without Dagster, with the Explorer in the runner's Chrome |
| `dagster` | The orchestration tests |
| `demo` | All experiments end as documented, and the site contains nothing private |

Do not go on until all four are green. The demo is kept for 7 days as the artifact `failure-lab-explorer`. Download it
and open `index.html`. Timing differs between machines, so if a test fails on GitHub only, look there first.

## 5. Publish the demo on GitHub Pages

The site is static, uses relative addresses, and works below `/<repository>/`. It is generated again for every
publication, from 64 fixed experiments, and never committed. It takes about 2 MB; GitHub allows 1 GB.

1. In *Settings → Pages*, choose **GitHub Actions** as the source.
2. In *Settings → Environments → github-pages*, allow the branch `main` and tags `v*` only. A required reviewer is a
   further safeguard.
3. In *Actions → Publish demo*, choose **Run workflow**.

`pages.yml` never runs by itself, so no push publishes anything. Its first job has read access only. It builds the
demo, and stops if an experiment does not end as documented or if `check-export` finds something. The second job is
the only one that may publish, and runs no code of the repository. The artifact between them expires after a day.

Then open the address that the workflow shows, follow the three links under *Start here*, and look at it on a phone.

## 6. Release v0.1.0

```bash
git tag -a v0.1.0 -m "v0.1.0"
git push origin v0.1.0
gh release create v0.1.0 --title "v0.1.0" --notes-file docs/releases/v0.1.0.md --verify-tag
```

The links in the notes are relative to the file, so check them on the release page. Afterwards, add the address of the
demo to the README and to the repository's description.

## Going back

| What went wrong | What to do | What stays |
|---|---|---|
| The demo is bad | Run *Publish demo* again, on the last good tag | Nothing |
| The demo must go now | *Settings → Pages → Unpublish site* | Caches, for some minutes |
| The release is bad | `gh release delete v0.1.0`, fix it, and release v0.1.1. Do not move a published tag | Source archives that others downloaded |
| A commit is bad | `git revert`, and push | The commit |
| Something private was pushed | Make the repository private, and revoke the secret first. Then rewrite the history and ask GitHub Support to remove cached views | Whatever was already cloned |

Making a repository private also unpublishes its site on the free plan. None of this recalls what somebody copied, so
the time for care is before step 3.
