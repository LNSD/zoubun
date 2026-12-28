# zoubun

Delta stream processing for [Apache DataFusion](https://datafusion.apache.org/): incremental aggregation and
joins over blockchain data, with chain reorganizations handled inside the query engine.

*zōbun* (増分, ZOH-boon) is Japanese for "increment". The Z is for Z-sets.

This repository is a bootstrap. It holds the workspace, the tooling and the rules, and no engine code yet.

## Development

[just](https://just.systems/) runs every task; `just` alone lists them. Formatting needs a nightly toolchain,
tests need [cargo-nextest](https://nexte.st/), and `just check-docs` needs [uv](https://docs.astral.sh/uv/).

- [AGENTS.md](AGENTS.md) describes the development workflow.
- [docs/](docs/) holds the code rules and the format specifications [Lorecraft](https://github.com/LNSD/lorecraft)
  checks the documents against.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
