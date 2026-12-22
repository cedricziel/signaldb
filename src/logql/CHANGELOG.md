# Changelog

## [0.1.6](https://github.com/cedricziel/signaldb/compare/logql-parser-v0.1.5...logql-parser-v0.1.6) (2026-12-22)


### Tests

* verify LogQL diagnostics and SDK discovery requests ([#2422](https://github.com/cedricziel/signaldb/issues/2422)) ([f2db4a6](https://github.com/cedricziel/signaldb/commit/f2db4a603fea0cf31410ba67fa4154f9127d56fa))

## [0.1.5](https://github.com/cedricziel/signaldb/compare/logql-parser-v0.1.4...logql-parser-v0.1.5) (2026-10-12)


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))

## [0.1.4](https://github.com/cedricziel/signaldb/compare/logql-parser-v0.1.3...logql-parser-v0.1.4) (2026-09-26)


### Features

* **logs:** filter on an attribute's real dotted key from the explore UI ([#1594](https://github.com/cedricziel/signaldb/issues/1594)) ([523633b](https://github.com/cedricziel/signaldb/commit/523633b43096658ff884886134753e783500e1e6))

## [0.1.3](https://github.com/cedricziel/signaldb/compare/logql-parser-v0.1.2...logql-parser-v0.1.3) (2026-08-26)


### Code Refactoring

* **logql:** simplify pass ([#1179](https://github.com/cedricziel/signaldb/issues/1179)) ([9c83c1b](https://github.com/cedricziel/signaldb/commit/9c83c1ba5a23abaab0107c4c217f6a3a0e6baafe))
* make query-ir and tempo-api standalone, and cover the parser crates ([#1369](https://github.com/cedricziel/signaldb/issues/1369)) ([1a4d78f](https://github.com/cedricziel/signaldb/commit/1a4d78f077616a9c4846cb6c02715b147b5ad1c2))
* **querier:** dedupe query-path helpers and cut avoidable allocations ([#1325](https://github.com/cedricziel/signaldb/issues/1325)) ([54cf2a8](https://github.com/cedricziel/signaldb/commit/54cf2a8b3bfc5f8c7211818c449f184e4e1ba9a3))


### Continuous Integration

* **ql:** publish the parser crates on their own release train ([#1362](https://github.com/cedricziel/signaldb/issues/1362)) ([bfc2162](https://github.com/cedricziel/signaldb/commit/bfc216206d779b5a556b7513a882e06dc77bf116))

## [0.1.2](https://github.com/cedricziel/signaldb/compare/logql-v0.1.1...logql-v0.1.2) (2026-08-17)


### Code Refactoring

* **logql:** simplify pass ([#1179](https://github.com/cedricziel/signaldb/issues/1179)) ([9c83c1b](https://github.com/cedricziel/signaldb/commit/9c83c1ba5a23abaab0107c4c217f6a3a0e6baafe))

## [0.1.1](https://github.com/cedricziel/signaldb/compare/logql-v0.1.0...logql-v0.1.1) (2026-07-30)


### Features

* **logql:** add LogQL lexer crate ([#654](https://github.com/cedricziel/signaldb/issues/654)) ([37e6494](https://github.com/cedricziel/signaldb/commit/37e64944d46043344997a89f135b2f3ed2403916)), closes [#371](https://github.com/cedricziel/signaldb/issues/371)
* **logql:** parse metric queries with a real-world corpus ([#660](https://github.com/cedricziel/signaldb/issues/660)) ([d188eb8](https://github.com/cedricziel/signaldb/commit/d188eb81c39e469ea4a996347c30d501f9ae2012)), closes [#372](https://github.com/cedricziel/signaldb/issues/372)
* **logql:** support on/ignoring vector matching ([#722](https://github.com/cedricziel/signaldb/issues/722)) ([33492f4](https://github.com/cedricziel/signaldb/commit/33492f46d6f4c7ad8f587c9d4b1f4edd5441a674))
* **logql:** support the remaining common LogQL surface ([#662](https://github.com/cedricziel/signaldb/issues/662)) ([284610d](https://github.com/cedricziel/signaldb/commit/284610d3074836366a270f920595ff649842ff7d))
