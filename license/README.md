# Redpanda license

`cdc-aurora` reads Aurora with `postgres_cdc`, a Redpanda Connect Enterprise
component. Where `cdc-aurora` runs in Docker, it needs a Redpanda Enterprise
license that includes Redpanda Connect. The other pipelines use open-source
components only.

| Mode | License file |
|---|---|
| Redpanda BYOC (`DEMO_MODE=byoc`, the main path) | Not needed: Redpanda BYOC runs the pipelines and provides the license |
| Self-managed on the EC2 host (`DEMO_MODE=aws`, `make aws-self-managed`) | Needed on your laptop; `deploy/push.sh` copies it to the host |
| Laptop (`DEMO_MODE=local`, `make local`) | Needed |

## Get a license

- **30-day trial.** Request one at https://www.redpanda.com/try-enterprise,
  or generate one with `rpk`:

  ```bash
  rpk generate license --name <first> --last-name <last> \
    --email <work email> --company <company> \
    --path license/redpanda.license
  ```

- **Existing agreement.** Ask your Redpanda contact for a license that
  includes Redpanda Connect.

## Place it

Put the file at `license/redpanda.license`. To keep it somewhere else, set
`REDPANDA_LICENSE_FILE` in `.env` to its path (for `deploy/push.sh`, export
it in your shell instead; the host always reads `license/redpanda.license`):

```bash
REDPANDA_LICENSE_FILE=/secure/path/redpanda.license
```

`make local` (laptop) and `make aws-self-managed` (`deploy/push.sh`, EC2
host) stop before starting the stack if the file is missing or empty.
Docker Compose mounts it read-only into `cdc-aurora` at
`/etc/redpanda/redpanda.license` and points `REDPANDA_LICENSE_FILEPATH` at it.

The Connect container runs as a non-root user, so on a Linux host the file
must be readable by others (`chmod 644 license/redpanda.license`).
`deploy/push.sh` sets that on the EC2 host. macOS Docker Desktop hides this.

## Check that it loaded

On the laptop, or on the EC2 host (`make ssh`) in self-managed mode:

```bash
docker compose logs cdc-aurora | grep -i license
```

A good license logs `Successfully loaded Redpanda license` with its type and
expiry date. If the pipeline restarts in a loop and the log mentions the
license, the file is expired or does not include Redpanda Connect. Replace it
and recreate the pipeline:

```bash
docker compose --profile pipelines up -d --force-recreate cdc-aurora
```

## Never commit it

`.gitignore` ignores everything in `license/` except this README, and every
`*.license` file anywhere in the repository. CI fails if a `.license` file is
tracked. To check locally:

```bash
git check-ignore -v license/redpanda.license   # prints the rule that ignores it
git ls-files license/                          # lists only license/README.md
```

Do not paste the license into issues, chat or pipeline YAML. If one is ever
committed or shared, remove it from the repository history and ask Redpanda
for a replacement.
