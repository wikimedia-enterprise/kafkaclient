# Repository rulesets

These JSON files match the GitHub [rulesets API](https://docs.github.com/en/rest/repos/rules) and encode the acceptance criteria for this module:

- **main**: protect `main`, require ≥1 approving review, and require `test`, `lint`, and `gosec` checks
- **v\***: protect version tags matching `v*`, and require the same status checks

## Apply after the GitHub repo exists

Status check names must match the job `name` values in [`.github/workflows/ci.yml`](../workflows/ci.yml) (`test`, `lint`, `gosec`). Create those checks at least once (open a PR or push to `main`) before attaching them to a ruleset, or GitHub may not list them yet.

```bash
# Branch ruleset for main
gh api \
  --method POST \
  -H "Accept: application/vnd.github+json" \
  "/repos/wikimedia-enterprise/kafkaclient/rulesets" \
  --input .github/rulesets/main.json

# Tag ruleset for v*
gh api \
  --method POST \
  -H "Accept: application/vnd.github+json" \
  "/repos/wikimedia-enterprise/kafkaclient/rulesets" \
  --input .github/rulesets/tags-v.json
```

Requires admin access on `wikimedia-enterprise/kafkaclient`.
