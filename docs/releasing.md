# Publishing the project

Nothing here has been done. The repository has no remote, no license and no published site. Each step needs the
owner's decision.

## 1. License

**Recommendation: Apache-2.0.** Not applied yet.

| | MIT | Apache-2.0 |
|---|---|---|
| Use, change, redistribute, also commercially | Yes | Yes |
| Express patent grant | No | Yes |
| Changed files must be marked | No | Yes |
| Trademarks | Not mentioned | Not granted |
| Same as the main components (dbt, Dagster) | No | Yes |
| Length | Very short | Long |

Both would work. Every dependency is installed by the user, and none is copied into the repository, so none of
their licenses imposes one on this project. The runtime dependencies are under MIT, BSD, Apache-2.0, MPL-2.0 or
PSF licenses; `text-unidecode` offers the Artistic License or the GPL. MIT is the better choice if brevity
matters more than the patent grant. This is not legal advice.

To apply it: add `LICENSE` with the unmodified text, set `license = "Apache-2.0"` in `pyproject.toml`, and change the
last paragraph of the README and the first of `CONTRIBUTING.md`.

## 2. Check

```bash
git status --short
git log --format='%an <%ae> | %cn <%ce>' | sort -u
uv sync --locked --extra dagster
uv run --extra dagster pytest
uv run failure-lab evaluate
```

The author's email address becomes public with the history. If it should not, decide that before the first push.

## 3. Repository

Create an empty repository on GitHub, without a README or license, and push:

```bash
git remote add origin git@github.com:<owner>/data-engineering-failure-lab.git
git push -u origin main
```

Then look at the first CI run. The workflow has only been checked locally, step by step. It never ran on GitHub.

## 4. Live demo on GitHub Pages (optional)

The output of `failure-lab demo` is a static site with relative addresses, so it works under any path. The CI job
`demo` already builds it and keeps it as an artifact. To publish it, a separate workflow could pass it to
`actions/upload-pages-artifact` and `actions/deploy-pages`, with `pages: write` and `id-token: write` for that job
only. This is deliberately not in the repository, because adding it would publish on the next push.

The demo contains synthetic data only. It shows versions of the environment, and no paths of the machine.
