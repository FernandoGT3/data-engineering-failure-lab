# Releasing

What to do for every version, how the demo gets on GitHub Pages, and how to go back.

## 1. Check

In a new clone of the very commit, with its own `.venv`:

```bash
git status --short
git log --format='%an <%ae> | %cn <%ce>' | sort -u
uv sync --locked --all-extras
uv run ruff check . && uv run ruff format --check .
uv run --all-extras failure-lab streaming up
uv run --all-extras failure-lab lakehouse up
FAILURE_LAB_STREAMING=1 FAILURE_LAB_LAKEHOUSE=1 uv run --all-extras pytest
uv run --all-extras failure-lab streaming evaluate
for c in postgres sqlite; do
  uv run --all-extras failure-lab lakehouse evaluate --catalog $c
  uv run --all-extras failure-lab lakehouse trial all --catalog $c
done
uv run --all-extras failure-lab lakehouse races
uv run --all-extras failure-lab streaming down
uv run --all-extras failure-lab lakehouse down
uv run --all-extras failure-lab demo --streaming-dir artifacts/streaming --lakehouse-dir artifacts/lakehouse
uv run --all-extras failure-lab check-export reports/demo
uv run --all-extras failure-lab check-demo reports/demo --commit "$(git rev-parse HEAD)"
```

All of it takes most of an hour, and CI does it as well. On a laptop, run one thing after the other.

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
| `streaming` | The live tests of the streaming lab, on real PostgreSQL, Debezium and Kafka |
| `streaming-experiments` | All streaming experiments end as documented |
| `lakehouse` | The lakehouse lab with both catalogs, its second reader, and tables that were damaged on purpose |
| `lakehouse-trials` | Every trial and a race, with both catalogs |
| `lakehouse-experiments` | All lakehouse experiments end as documented |
| `demo` | The public site can be built from nothing, with all 570 runs of the three labs, and contains nothing private |

All nine are required. They run for every pull request and every push to `main`, without filters by path. A filter would
leave a required check waiting for ever. None needs a secret, so they also run for forks and for Dependabot.

```bash
git push -u origin <branch>
gh pr create --fill
gh pr checks --watch
gh pr merge <number> --merge
```

A **merge commit** keeps every commit with its hash. The documents name commits in which hypotheses were written down
before the first run, so squashing or rebasing would take away their proof. The merge commit is a new one, so wait for the
nine jobs on `main` as well: **only a commit of `main` for which all of them are green is released.**

Some jobs download from public registries, and try that three times. If a registry stays away for longer,
`gh run rerun <id> --failed` is the way out, and not a weaker rule.

Actions are pinned by commit, images by digest and packages by hash. A pin keeps others from changing what runs here. It
does not keep them from [deleting it](streaming.md#the-image-of-kafka-connect). CI uses no cache, so each run also shows
that everything can still be downloaded, and a release needs a run of the same day.

## 3. Publish the demo

*Actions → Publish demo → Run workflow*, or:

```bash
gh workflow run pages.yml --ref main
```

`pages.yml` never runs by itself, so no push publishes anything.

| Job | What it does | What it may do |
|---|---|---|
| `build` | Runs all experiments again, with the [same steps](../.github/actions/public-demo/action.yml) as the job `demo` of CI, and builds the site. Copies what is public now | Read |
| `deploy` | Hands the files to GitHub Pages. Runs no code of the repository | Publish |
| `verify` | Downloads every file from the public address, and compares it with what was built | Read |

`build` stops, and nothing is published, if

- an experiment is missing, or did not end as documented
- the site does not have exactly 60 and 4 runs of batch, 92 of streaming and 414 of the lakehouse lab, the 371
  comparisons with the other catalog and the 27 races
- a run was made by other code than this commit, or the site is labelled with another one
- `check-export` finds something private, or a file is not on the list `SHA256SUMS` with its hash
- what is public now cannot be copied. The first publication has nothing to copy: `-f first=true`

The site is static, uses relative addresses, and takes about 15 MB. It is never committed. The artifacts `public-demo` and
`previous-demo` stay for 90 days. In *Settings → Pages* the source is **GitHub Actions**, and in *Settings →
Environments* only `main` and tags `v*` may deploy to `github-pages`.

Then open [the site](https://fernandogt3.github.io/data-engineering-failure-lab/), follow the links under *Start here*,
look at all three labs, and look at it on a phone.

## 4. Tag and release

Write `docs/releases/<version>.md` first, with absolute links, because relative ones do not work on a release page.
The tag has to point to the commit that CI approved and that the demo names on its Overview.

```bash
VERSION=v0.3.0
COMMIT=$(curl -fsS https://fernandogt3.github.io/data-engineering-failure-lab/data/report.json | jq -r .provenance.commit)
git tag -a $VERSION -m "$VERSION" $COMMIT
git push origin $VERSION
gh release create $VERSION --title "$VERSION" --notes-file docs/releases/$VERSION.md --verify-tag
```

The version is also in `pyproject.toml`. `uv lock` copies it to `uv.lock`.

Artifacts of GitHub Actions are deleted after 90 days. So the published site is also attached to the release, with its
hash, and does not depend on them:

```bash
gh run download <id of the publication> -n public-demo -D site-$VERSION
tar --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 -cf - site-$VERSION | gzip -n9 > site-$VERSION.tar.gz
sha256sum site-$VERSION.tar.gz > site-$VERSION.tar.gz.sha256
gh release upload $VERSION site-$VERSION.tar.gz site-$VERSION.tar.gz.sha256
```

## Updates of dependencies

Dependabot opens at most one pull request a month for Python packages and one for actions, and warns about known
vulnerabilities. CI judges them like any other change. A new version of DuckDB or dbt can change what an experiment
measures, so read the output of the `demo` job before you merge one.

It does not see two things: the images in `infra`, and the connector in `infra/streaming/connect.Dockerfile`. Change those
by hand, [as described](streaming.md#the-image-of-kafka-connect).

## Going back

| What went wrong | What to do | What stays |
|---|---|---|
| `deploy` fails with a server error of GitHub | `gh run rerun <id> --failed` within a day. It uses the artifact that was already checked | Nothing |
| `verify` fails | The public files are not those that were checked. If running it again does not help, put back the demo of before | Caches, for some minutes |
| The demo is bad | [Put back](#put-back-the-demo-of-before) the one of before | Nothing |
| The demo must go now | *Settings → Pages → Unpublish site* | Caches, for some minutes |
| The release is bad | Delete the release, fix it, and release the next version. Do not move a published tag | Source archives that others downloaded |
| A commit is bad | `git revert`, and push | The commit |
| Something private was pushed | Make the repository private, and revoke the secret first. Then rewrite the history and ask GitHub Support to remove cached views | Whatever was already cloned |

None of this recalls what somebody copied, so the time for care is before the push.

### Put back the demo of before

```bash
gh run list --workflow pages.yml                          # the ID of the publication that is to be undone
gh workflow run pages.yml --ref main -f undo=<that ID>
```

It publishes the artifact `previous-demo` of that run, after checking it again, and builds nothing. So it needs no image,
no package and no experiment, and takes some minutes. Publishing an old tag would run its experiments again. For 0.2.0,
that is [not possible any more](streaming.md#the-image-of-kafka-connect).

After 90 days, the site of a release is still attached to it. It is a directory of files, which any web server can show.
