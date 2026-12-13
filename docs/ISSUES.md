# Member A: issues and repo rules

Project board columns: To do / In progress / Done. Branch: `feat/<area>-<short-name>`. One PR per issue, with `Closes #n`, a description and a log/screenshot; a teammate reviews and merges.

| # | Title | Branch | Done when |
|---|-------|--------|-----------|
| 1 | chore: repo setup (.gitignore, MIT licence, .env.example) | `feat/repo-setup` | No raw data or `.env` tracked |
| 2 | feat(infra): docker-compose stack | `feat/infra-compose` | `docker compose up -d`: all services up, 1 datanode live, 1 Spark worker alive |
| 3 | feat(infra): Mongo auth + least-privilege app user | `feat/infra-mongo-auth` | App user writes to `sentiment`; unauthenticated read denied |
| 4 | feat(kafka): producer with replay rate | `feat/kafka-producer` | N rows sent at the set `--rate` |
| 5 | feat(stream): stub model script | `feat/stream-stub-model` | Model saved to `models/stub_model`, clearly marked STUB |
| 6 | feat(stream): Structured Streaming Kafka -> model -> Mongo | `feat/stream-predict` | Rows land in `sentiment.predictions`; rows/s logged per batch |
| 7 | docs: README architecture + run section | `feat/docs-readme` | Fresh clone can follow it |
| 8 | test: producer parsing test | `feat/test-producer` | `pytest tests/` green |

## Branch protection (GitHub: Settings > Branches > Add rule for `main`)
- Require a pull request before merging; require 1 approval.
- Dismiss stale approvals on new commits; require conversation resolution.
- Block force pushes and branch deletion.
- Optional: require the pytest check once CI exists.

## Commits
Conventional Commits (`feat:`, `fix:`, `docs:`, `test:`, `chore:`), small and frequent, authored with your own git identity.
