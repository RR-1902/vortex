# Workflows waiting to be installed

These two files belong in `.github/workflows/`. They are parked here because the token used to push this
branch did not have GitHub's `workflow` scope, and GitHub rejects any push that creates or changes a workflow
file without it.

| File | What it does |
| :--- | :--- |
| `ci.yml` | Replaces the current workflow. Adds three jobs to the unit-test job: every live test against real Kafka, PostgreSQL and Redis started with `docker compose`; the frontend's tests and build; and a build of every service image. |
| `pages.yml` | Builds `vortex-web` and publishes the learning site to GitHub Pages. Needs Settings → Pages → Source set to "GitHub Actions" once. |

To install them, either:

- copy both into `.github/workflows/` from a checkout whose credentials have the `workflow` scope
  (`gh auth refresh -h github.com -s workflow`), commit and push; or
- create the two files in the GitHub web editor under `.github/workflows/` and paste the contents.

Then delete this folder. Neither file has run yet: expect to adjust them on the first run.
