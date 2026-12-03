# Team Git workflow

* `main` is protected: changes arrive only through pull requests with at least one approval from another
  team member.
* One branch per piece of work: `feat/<area>-<topic>`, `fix/<topic>`, `docs/<topic>`, `test/<topic>`.
* Each GitHub issue is assigned to its owner and linked from the PR (`Closes #n`).
* Commit messages follow Conventional Commits: `feat(processing): deduplicate by complaint_id`.
* Pair work is credited with a `Co-authored-by: Name <email>` trailer.
* The person who reviews a PR must be able to explain the change. Reviews are part of the
  "understand the complete pipeline" requirement.
* Before the demo: tag `v1.0` on `main`.

## Initial PR sequence

| PR | Branch | Owner | Content |
|---|---|---|---|
| 1 | `chore/platform-setup` | Account C | Docker Compose, Dockerfile, requirements, config, Makefile, package skeleton |
| 2 | `feat/ingestion` | Account A | historical load, API collector, storage, scheduler, fixtures, collector tests |
| 3 | `feat/spark-processing` | Account B | Spark job, transformations, quality report, Spark + quality tests |
| 4 | `feat/mongodb-serving` | Account A | loader, indexes, queries, benchmark, MongoDB tests |
| 5 | `feat/dashboard-analytics` | Account C | Streamlit dashboard, analysis, dashboard tests, README |
| 6 | `test/end-to-end` | Account B | end-to-end test, testing and quality docs |
