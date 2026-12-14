# Release files

[Version 0.1.0](v0.1.0) contains the first distribution. The downloadable files
are part of the versioned source snapshot. GitHub release notes link to
the exact files in the tagged tree. The wheel and archive were built from
[the tested runtime](https://github.com/nazeeh111/Replica/commit/f412532dd363f48a686badd09931e70c36690883).
SHA-256 checks detect changes. They do not authenticate the publisher.

From a checkout of the v0.1.0 tag, compare all files to their original source. On macOS or Linux
with shasum, the manifest can also be checked separately.

```sh
python3 -m scripts.check_distribution --source
(cd releases/v0.1.0 && shasum -a 256 -c SHA256SUMS)
python3 -I -S releases/v0.1.0/replica.pyz demo
```

| File | Use |
| --- | --- |
| [Standalone CLI](v0.1.0/replica.pyz) | Python 3.11 or newer, no installation |
| [Python wheel](v0.1.0/replica_streams-0.1.0-py3-none-any.whl) | Install the CLI, SDK and MCP server with pip |
| [Offline viewer](v0.1.0/replica-viewer.html) | Download and open locally in a browser |
| [Agent instructions](v0.1.0/replica-agent.md) | Copy as SKILL.md inside a replica skill directory |
| [Paired decisions](v0.1.0/replica-pairs.csv) | Compare the 33 methods and seed combinations by case |
| [Study report](v0.1.0/replica-study.json) | Inspect bounds, call counts and benchmark assumptions |
| [Checksums](v0.1.0/SHA256SUMS) | Verify all six files |

To validate existing release files without comparing them with a later development
tree, omit `--source`. See the [workflow guide](../docs/guide.md) and
[experiment report](../docs/study.md) for behavior and limits.
