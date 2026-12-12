# Releasing

| Package (distribution) | Import name | Directory | Released to |
|---|---|---|---|
| `wdg-models` | `workload_models` | `packages/workload-models` | PyPI + GitHub Release |
| `wdg-extractor` | `workload_extractor` | `packages/workload-extractor` | PyPI + GitHub Release |
| `wdg-planner` | `workload_planner` | `packages/workload-planner` | GitHub Release only (internal) |

`wdg-extractor` depends on `wdg-models`, so a release of the extractor that needs a new models
version comes after that models release.

## Release a package

1. On a branch, bump `version` in `packages/<dir>/pyproject.toml` (and the `wdg-models` range in
   the extractor's dependencies if needed). Merge it to `main`.
2. Tag the merge commit on `main` and push the tag:

   ```sh
   git switch main && git pull
   git tag wdg-extractor-v0.1.0
   git push origin wdg-extractor-v0.1.0
   ```

3. The **Release** workflow checks that the tag matches the version in `pyproject.toml`, runs
   `scripts/check.sh`, builds the package, publishes it to PyPI (public packages only) and creates
   a GitHub Release with the wheel and sdist attached.

Install an internal wheel from a release:

```sh
pip install https://github.com/deepakdixit-e6x/workload-data-generator/releases/download/wdg-planner-v0.1.0/wdg_planner-0.1.0-py3-none-any.whl
```

## Try a public package on TestPyPI first

Actions → Release → Run workflow → pick `wdg-models` or `wdg-extractor`. It builds the version in
`pyproject.toml` from the selected branch and publishes it to TestPyPI. TestPyPI also refuses a
version that is already there, so bump to a pre-release (`0.1.1rc1`) to try again.

## One-time setup

PyPI and TestPyPI use trusted publishing: GitHub proves the upload comes from this repo's workflow,
so no API token is stored.

1. **GitHub environments**: Settings → Environments → create `pypi` and `testpypi`. Optionally
   require a reviewer on `pypi` so every PyPI upload needs an approval.
2. **PyPI pending publishers** (one per public package, before its first release): on
   https://pypi.org/manage/account/publishing/ add a pending publisher with
   - PyPI project name: `wdg-models` (then again for `wdg-extractor`)
   - Owner: `deepakdixit-e6x`
   - Repository: `workload-data-generator`
   - Workflow: `release.yml`
   - Environment: `pypi`
3. **TestPyPI**: the same on https://test.pypi.org/manage/account/publishing/ with environment
   `testpypi` (a separate account on test.pypi.org).
4. **Tag protection** (recommended): Settings → Rules → protect tags matching `wdg-*` so only
   maintainers can create release tags.
