# Releasing

What to do for every version, how the demo gets on GitHub Pages, and how to go back.

## 1. Check

```bash
git status --short
git log --format='%an <%ae> | %cn <%ce>' | sort -u
uv sync --locked --all-extras
uv run --all-extras failure-lab streaming up
FAILURE_LAB_STREAMING=1 uv run --all-extras pytest
uv run --all-extras failure-lab streaming evaluate
uv run --all-extras failure-lab streaming down
uv run ruff check . && uv run ruff format --check .
uv run --all-extras failure-lab demo --streaming-dir artifacts/streaming
uv run --all-extras failure-lab check-export reports/demo
```

A push publishes the email address of every commit for good. This repository uses GitHub's `noreply` address, set
with `git config --local user.email`. A new clone needs that setting again.

## 2. Open a pull request, and wait for CI

`main` is protected: it only takes commits for which the required jobs passed, and nobody can rewrite or delete it. This
holds for the owner, too. No review is required, so one person can still maintain the project.

| Job | Proves |
|---|---|
| `lint` | Style, and no known vulnerability in `uv.lock` |
| `core` | The whole suite without Dagster, with the Explorer in the runner's Chrome |
| `dagster` | The orchestration tests |
| `demo` | All experiments end as documented, and the site contains nothing private |
| `streaming` | The live tests of the streaming lab, on real PostgreSQL, Debezium and Kafka |
| `streaming-experiments` | All streaming experiments end as documented, and the whole public site can be built |
| `lakehouse` | The lakehouse lab with both catalogs, its second reader, and tables that were damaged on purpose |
| `lakehouse-trials` | Every trial and a race, with both catalogs |
| `lakehouse-experiments` | All lakehouse experiments end as documented, and the Explorer that shows them contains nothing private |

```bash
git push -u origin <branch>
gh pr create --fill
gh pr checks --watch
git push origin <branch>:main    # the very commits that were checked. GitHub then closes the pull request as merged
```

The first six are required. The three of the lakehouse lab are not yet: that is to be decided [before
0.3.0](roadmap.md#what-030-has-to-show). All of them run for every pull request and every push to `main`, without
filters by path. A filter would leave a required check waiting for ever. None needs a secret, so they also run for forks
and for Dependabot.

The last two download images from public registries, and try that three times. If a registry stays away for longer,
`gh run rerun <id> --failed` is the way out, and not a weaker rule.

Only a commit for which all of them are green is released. The site as it would be published is kept for 7 days as the
artifact `public-demo`.

## 3. Publish the demo

*Actions → Publish demo → Run workflow*, or:

```bash
gh workflow run pages.yml --ref main
```

`pages.yml` never runs by itself, so no push publishes anything. Its first job has read access only. It runs the 92
streaming and the 64 batch experiments again, and stops if one of them does not end as documented or if `check-export`
finds something. PostgreSQL, Debezium and Kafka exist only in that job, and are removed before the site is built. The
second job is the only one that may publish, and runs no code of the repository. The artifact between them expires
after a day.

The site is static, uses relative addresses, and takes about 5 MB. It is never committed. In *Settings → Pages* the
source is **GitHub Actions**, and in *Settings → Environments* only `main` and tags `v*` may deploy to
`github-pages`.

Then open [the site](https://fernandogt3.github.io/data-engineering-failure-lab/), follow the links under *Start here*,
and look at it on a phone.

## 4. Tag and release

Write `docs/releases/<version>.md` first, with absolute links, because relative ones do not work on a release page.
The tag has to point to the commit that CI approved and that the demo names on its Overview.

```bash
VERSION=v0.2.0
git tag -a $VERSION -m "$VERSION"
git push origin $VERSION
gh release create $VERSION --title "$VERSION" --notes-file docs/releases/$VERSION.md --verify-tag
```

The version is also in `pyproject.toml`. `uv lock` copies it to `uv.lock`.

## Updates of dependencies

Dependabot opens at most one pull request a month for Python packages and one for actions, and warns about known
vulnerabilities. CI judges them like any other change. A new version of DuckDB or dbt can change what an experiment
measures, so read the output of the `demo` job before you merge one.

## Going back

| What went wrong | What to do | What stays |
|---|---|---|
| `deploy` fails with a server error of GitHub | `gh run rerun <id> --failed` within a day. It uses the artifact that was already checked | Nothing |
| The demo is bad | Run *Publish demo* again, on the last good tag | Nothing |
| The demo must go now | *Settings → Pages → Unpublish site* | Caches, for some minutes |
| The release is bad | Delete the release, fix it, and release the next version. Do not move a published tag | Source archives that others downloaded |
| A commit is bad | `git revert`, and push | The commit |
| Something private was pushed | Make the repository private, and revoke the secret first. Then rewrite the history and ask GitHub Support to remove cached views | Whatever was already cloned |

None of this recalls what somebody copied, so the time for care is before the push.
