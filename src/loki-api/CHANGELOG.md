# Changelog

## [0.1.4](https://github.com/cedricziel/signaldb/compare/loki-api-v0.1.3...loki-api-v0.1.4) (2026-12-22)


### Features

* **logql:** report scan statistics in Loki query responses ([#2438](https://github.com/cedricziel/signaldb/issues/2438)) ([14028a9](https://github.com/cedricziel/signaldb/commit/14028a9b3918efa90e801f9c44bbce4b57f52772))
* **logql:** resolve underscore labels through dataset metadata ([#2461](https://github.com/cedricziel/signaldb/issues/2461)) ([9bb6207](https://github.com/cedricziel/signaldb/commit/9bb620787b409cdb1b92e4afeaa73c409402d0c5))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))

## [0.1.3](https://github.com/cedricziel/signaldb/compare/loki-api-v0.1.2...loki-api-v0.1.3) (2026-09-12)


### Continuous Integration

* **ql:** publish the parser crates on their own release train ([#1362](https://github.com/cedricziel/signaldb/issues/1362)) ([bfc2162](https://github.com/cedricziel/signaldb/commit/bfc216206d779b5a556b7513a882e06dc77bf116))

## [0.1.2](https://github.com/cedricziel/signaldb/compare/loki-api-v0.1.1...loki-api-v0.1.2) (2026-08-17)


### Features

* **logs:** surface trace_id/span_id in log query responses ([#1048](https://github.com/cedricziel/signaldb/issues/1048)) ([5a84a04](https://github.com/cedricziel/signaldb/commit/5a84a04b3582befd76ea5f231b887f2cbed253ea))


### Code Refactoring

* **loki-api:** extract STATUS_SUCCESS constant ([#1180](https://github.com/cedricziel/signaldb/issues/1180)) ([b424031](https://github.com/cedricziel/signaldb/commit/b424031d2b04b9d4aecd46b7c5f8cf27aeaf37ea))

## [0.1.1](https://github.com/cedricziel/signaldb/compare/loki-api-v0.1.0...loki-api-v0.1.1) (2026-07-30)


### Features

* **loki:** add Loki API types crate and router LogQL endpoint skeleton ([#650](https://github.com/cedricziel/signaldb/issues/650)) ([9a938b7](https://github.com/cedricziel/signaldb/commit/9a938b7dea2e404492b54a0481415d2f36881880))
* **querier, router:** detected_fields discovery endpoint ([#738](https://github.com/cedricziel/signaldb/issues/738)) ([01bb757](https://github.com/cedricziel/signaldb/commit/01bb757889d4e178cad57a8696c6767a50b26384))
