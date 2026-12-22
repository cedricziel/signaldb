:robot: I have created a release *beep* *boop*
---


<details><summary>grafana-plugin: 1.3.2</summary>

## [1.3.2](https://github.com/cedricziel/signaldb/compare/grafana-plugin-v1.3.1...grafana-plugin-v1.3.2) (2026-12-22)


### Tests

* **core:** consolidate redundant checks and verify Grafana query limits ([#2404](https://github.com/cedricziel/signaldb/issues/2404)) ([96857a0](https://github.com/cedricziel/signaldb/commit/96857a01d7f65af119be798ad97ad7bc41326cd2))
* **grafana:** run live datasource journeys and route TraceQL to the querier ([#2492](https://github.com/cedricziel/signaldb/issues/2492)) ([4d29e97](https://github.com/cedricziel/signaldb/commit/4d29e97ee45b6faefc9316944096a0e7fc6e8ed2))


### Build System

* **deps-dev:** bump @grafana/plugin-e2e ([#2236](https://github.com/cedricziel/signaldb/issues/2236)) ([19a9b38](https://github.com/cedricziel/signaldb/commit/19a9b38701a1e905fd7345bdd365ceb68777fba3))
* **deps-dev:** bump css-loader from 7.1.4 to 7.1.5 ([#2113](https://github.com/cedricziel/signaldb/issues/2113)) ([ce67b81](https://github.com/cedricziel/signaldb/commit/ce67b81f69864c0c39fb0680abfe69b1d7bfe033))
* **deps-dev:** bump glob from 13.0.6 to 14.0.2 ([#2315](https://github.com/cedricziel/signaldb/issues/2315)) ([f255585](https://github.com/cedricziel/signaldb/commit/f25558537fa253b67c95a27f2792699cff065218))
* **deps-dev:** bump glob from 14.0.2 to 14.0.6 ([#2349](https://github.com/cedricziel/signaldb/issues/2349)) ([1300c0d](https://github.com/cedricziel/signaldb/commit/1300c0dd83f26493d753b4c981edf0cfd482740a))
* **deps-dev:** bump prettier from 3.9.6 to 3.9.9 ([#2116](https://github.com/cedricziel/signaldb/issues/2116)) ([12bb01e](https://github.com/cedricziel/signaldb/commit/12bb01e5276133f6c17c45d6818ed15c896b66bf))
* **deps-dev:** bump sass ([#2301](https://github.com/cedricziel/signaldb/issues/2301)) ([c2d99ec](https://github.com/cedricziel/signaldb/commit/c2d99ecb4c16d11699728353468747173ab26319))
* **deps-dev:** bump semver from 7.8.5 to 7.8.6 ([#2362](https://github.com/cedricziel/signaldb/issues/2362)) ([294694b](https://github.com/cedricziel/signaldb/commit/294694b42f384530c3cb681d76bc0c8fd238db97))
* **deps-dev:** bump the build-tools group across 1 directory with 2 updates ([#2215](https://github.com/cedricziel/signaldb/issues/2215)) ([6d68a65](https://github.com/cedricziel/signaldb/commit/6d68a654a86afc464006c51f08c240a71835be54))
* **deps-dev:** bump the testing group across 1 directory with 3 updates ([#2243](https://github.com/cedricziel/signaldb/issues/2243)) ([bf4b2ee](https://github.com/cedricziel/signaldb/commit/bf4b2eed5f45dc101befa64299ac1ccf52f695bc))
* **deps-dev:** bump the typescript-eslint group across 1 directory with 3 updates ([#2332](https://github.com/cedricziel/signaldb/issues/2332)) ([f2f9dae](https://github.com/cedricziel/signaldb/commit/f2f9daeb7cbe6051f47c50120efdb6b06b7982e9))
* **deps-dev:** bump the typescript-eslint group with 2 updates ([#2112](https://github.com/cedricziel/signaldb/issues/2112)) ([069d9a6](https://github.com/cedricziel/signaldb/commit/069d9a6b5194e608720209ca06890e7ee32a661f))
* **deps-dev:** bump the typescript-eslint group with 2 updates ([#2214](https://github.com/cedricziel/signaldb/issues/2214)) ([4dd42e5](https://github.com/cedricziel/signaldb/commit/4dd42e5f43dca8716da12392b8cce43c67e2e6df))
* **deps-dev:** bump the typescript-eslint group with 3 updates ([#2238](https://github.com/cedricziel/signaldb/issues/2238)) ([607eda8](https://github.com/cedricziel/signaldb/commit/607eda867c868f9557791757d58df9f9931c4dbd))
* **deps:** batch JS dependabot updates ([#2272](https://github.com/cedricziel/signaldb/issues/2272)) ([bf26b62](https://github.com/cedricziel/signaldb/commit/bf26b6219472273924c2e32b4691f73162293ee7))
* **deps:** bump anyhow in /src/grafana-plugin/backend ([#2348](https://github.com/cedricziel/signaldb/issues/2348)) ([38ed957](https://github.com/cedricziel/signaldb/commit/38ed9579a4a930ed4e9ee3b71c3eab66aa521b10))
* **deps:** bump chrono in /src/grafana-plugin/backend ([#2358](https://github.com/cedricziel/signaldb/issues/2358)) ([33e9af5](https://github.com/cedricziel/signaldb/commit/33e9af5f8cceb16faa82cd9a693bf93beb1b9116))
* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* **deps:** bump serde in /src/grafana-plugin/backend ([#2359](https://github.com/cedricziel/signaldb/issues/2359)) ([1c65a7a](https://github.com/cedricziel/signaldb/commit/1c65a7aaccda660ced1abe92ef85d49de93f676e))
* **deps:** bump serde_json in /src/grafana-plugin/backend ([#2235](https://github.com/cedricziel/signaldb/issues/2235)) ([a49f1b4](https://github.com/cedricziel/signaldb/commit/a49f1b4586cf399a86d300e9f91bc939e676d0b2))
* **deps:** bump serde_json in /src/grafana-plugin/backend ([#2354](https://github.com/cedricziel/signaldb/issues/2354)) ([d1183e0](https://github.com/cedricziel/signaldb/commit/d1183e01e8d91b146b9e7d03b528f9e65a73182e))
* **deps:** bump the arrow-ecosystem group ([#2320](https://github.com/cedricziel/signaldb/issues/2320)) ([7b8e3f3](https://github.com/cedricziel/signaldb/commit/7b8e3f373a126d0953e221ddeab08752a0d97eae))
* **deps:** bump the arrow-ecosystem group across 1 directory with 2 updates ([#2347](https://github.com/cedricziel/signaldb/issues/2347)) ([b4c676f](https://github.com/cedricziel/signaldb/commit/b4c676f3779cbffbdbaafb1c114b7fec0df78f0e))
* **deps:** bump the grafana-ecosystem group across 1 directory with 5 updates ([#2212](https://github.com/cedricziel/signaldb/issues/2212)) ([21807fd](https://github.com/cedricziel/signaldb/commit/21807fd7d87d0e858ad898d97ec294e850548e2e))
* **deps:** bump the grafana-ecosystem group across 1 directory with 5 updates ([#2361](https://github.com/cedricziel/signaldb/issues/2361)) ([6ea113b](https://github.com/cedricziel/signaldb/commit/6ea113badd31afc30c173a57ba220bed7e4264c0))
* **deps:** bump the grafana-ecosystem group with 6 updates ([#2257](https://github.com/cedricziel/signaldb/issues/2257)) ([5993008](https://github.com/cedricziel/signaldb/commit/59930082eac9adccba397047f554591bd3468177))
* **deps:** bump the react group across 1 directory with 2 updates ([#2350](https://github.com/cedricziel/signaldb/issues/2350)) ([d84b7a2](https://github.com/cedricziel/signaldb/commit/d84b7a2e7e0b06b122eba023369f0dd1fcecdefa))
* **deps:** bump thiserror in /src/grafana-plugin/backend ([#1906](https://github.com/cedricziel/signaldb/issues/1906)) ([10412a5](https://github.com/cedricziel/signaldb/commit/10412a575b7192f2dab164837da8100efe16cbc1))
* **deps:** bump tokio in /src/grafana-plugin/backend ([#2199](https://github.com/cedricziel/signaldb/issues/2199)) ([312cfc1](https://github.com/cedricziel/signaldb/commit/312cfc129bb1592b461f0e4a67caa67c3676f028))
* **deps:** bump tokio in /src/grafana-plugin/backend ([#2255](https://github.com/cedricziel/signaldb/issues/2255)) ([7437164](https://github.com/cedricziel/signaldb/commit/74371647f152e1e505ae4c5768441cd2a1c2fe2b))
* **deps:** bump tokio in /src/grafana-plugin/backend ([#2308](https://github.com/cedricziel/signaldb/issues/2308)) ([2c0ea82](https://github.com/cedricziel/signaldb/commit/2c0ea82c0a348d9be61e25cd8b438532a1d55458))
* **deps:** bump tokio in /src/grafana-plugin/backend ([#2365](https://github.com/cedricziel/signaldb/issues/2365)) ([bce15a6](https://github.com/cedricziel/signaldb/commit/bce15a682d8ee37f4e78c101b7281222c8263b50))
* **deps:** bump tonic in /src/grafana-plugin/backend ([#2313](https://github.com/cedricziel/signaldb/issues/2313)) ([b587efd](https://github.com/cedricziel/signaldb/commit/b587efd21394f9669a07daa69b89bd332ad9fc28))
* **deps:** bump tonic in /src/grafana-plugin/backend ([#2321](https://github.com/cedricziel/signaldb/issues/2321)) ([812b38d](https://github.com/cedricziel/signaldb/commit/812b38d1731708f6ca6136abe6c4020fc270d393))
* **grafana:** align the 13.4 SDK, upgrade the scaffold and patch frontend dependencies ([#2336](https://github.com/cedricziel/signaldb/issues/2336)) ([63c4f91](https://github.com/cedricziel/signaldb/commit/63c4f9143b7b25f44f7258180515c14f71e0acde))
</details>

<details><summary>signaldb-ui: 0.3.0</summary>

## [0.3.0](https://github.com/cedricziel/signaldb/compare/signaldb-ui-v0.2.2...signaldb-ui-v0.3.0) (2026-12-22)


###   BREAKING CHANGES

* **traceql:** `Condition` has a new public `op` field, so code that constructs one must set it.

### Features

* **auth:** delegate management of named datasets within a tenant ([#2472](https://github.com/cedricziel/signaldb/issues/2472)) ([4a372f1](https://github.com/cedricziel/signaldb/commit/4a372f14cfccb814c722cf34143c9756cd24f0d5))
* **catalog:** materialize resource entity history on ingest ([#2482](https://github.com/cedricziel/signaldb/issues/2482)) ([c3f5900](https://github.com/cedricziel/signaldb/commit/c3f59000d3e9d688173b90b9d17162cc84a1e88f))
* **catalog:** resolve retained resource digests to entity history ([#2487](https://github.com/cedricziel/signaldb/issues/2487)) ([a80ba97](https://github.com/cedricziel/signaldb/commit/a80ba978838b7b37086909d042598a94658aa84d))
* **common:** merge discovery fields with the type authority's canonical types ([#2074](https://github.com/cedricziel/signaldb/issues/2074)) ([36b7266](https://github.com/cedricziel/signaldb/commit/36b7266ec9442a10aaec8b7eb45d654b6cb27ec7))
* **logql:** return instant vectors for metric queries ([#2427](https://github.com/cedricziel/signaldb/issues/2427)) ([15afb01](https://github.com/cedricziel/signaldb/commit/15afb0158bf61d0c181c29be636d22706d8a8b4b))
* **promql:** return timestamped string literals for instant queries ([#2424](https://github.com/cedricziel/signaldb/issues/2424)) ([8c82be4](https://github.com/cedricziel/signaldb/commit/8c82be45c17afd4e4f0640d016d7ae65f305de42))
* **pyroscope:** populate render timelines and profile metadata ([#2435](https://github.com/cedricziel/signaldb/issues/2435)) ([cd36dd1](https://github.com/cedricziel/signaldb/commit/cd36dd118b7d9ae07165ac4d6d2e06d08126245e))
* **querier:** add histogram_avg, histogram_stddev and histogram_stdvar ([#2187](https://github.com/cedricziel/signaldb/issues/2187)) ([626a417](https://github.com/cedricziel/signaldb/commit/626a41777f5393eb364a00b9fa211cd674f2eb09))
* **query-ir:** correlate to another signal with semi and anti joins (irVersion 11) ([#2052](https://github.com/cedricziel/signaldb/issues/2052)) ([ad0cd64](https://github.com/cedricziel/signaldb/commit/ad0cd644101af8f140dd7ae89fdc09f94dab9ca2))
* **query-ir:** differential flamegraph over a baseline window (irVersion 13) ([#2100](https://github.com/cedricziel/signaldb/issues/2100)) ([5e36ddb](https://github.com/cedricziel/signaldb/commit/5e36ddbea6b114c7c2077eca2ee28b9b0fa8089f))
* **query-ir:** fetch one trace by ID without a range ([#2473](https://github.com/cedricziel/signaldb/issues/2473)) ([eaeaee8](https://github.com/cedricziel/signaldb/commit/eaeaee8366f55544a133fe2f4f5e9fee52d298c0))
* **query-ir:** trace result envelope (irVersion 12) ([#2063](https://github.com/cedricziel/signaldb/issues/2063)) ([934b6bc](https://github.com/cedricziel/signaldb/commit/934b6bccf5d5fdb12595c07191804091664ae145))
* **router:** accept OIDC back-channel logout tokens ([#2452](https://github.com/cedricziel/signaldb/issues/2452)) ([83430bb](https://github.com/cedricziel/signaldb/commit/83430bb93c8cc71e7afb75711466e8d471d165ff))
* **router:** end the provider session on SSO sign-out ([#2383](https://github.com/cedricziel/signaldb/issues/2383)) ([493938c](https://github.com/cedricziel/signaldb/commit/493938c563da4d481259942358ad6e7a1be84787))
* **router:** list discovery fields with their canonical authority type ([#2075](https://github.com/cedricziel/signaldb/issues/2075)) ([621aa46](https://github.com/cedricziel/signaldb/commit/621aa4674399a628470b73810e033963288a3866))
* **router:** live-tail Query IR rows and trace results (IR v15) ([#2148](https://github.com/cedricziel/signaldb/issues/2148)) ([57ac3c7](https://github.com/cedricziel/signaldb/commit/57ac3c74646037f2198b86f787da3b7a161d6ffd))
* **router:** paginate Query IR rows and trace results (IR v14) ([#2142](https://github.com/cedricziel/signaldb/issues/2142)) ([67023cc](https://github.com/cedricziel/signaldb/commit/67023cc0f71ab345f23d6278f9a917ee3d349941))
* **router:** publish the Query IR stage grammar as typed OpenAPI schemas ([#2088](https://github.com/cedricziel/signaldb/issues/2088)) ([55e79d8](https://github.com/cedricziel/signaldb/commit/55e79d8fdcb6b5703d1d66801477ae7c714ce6e3))
* **router:** publish UI login/logout and the full whoami response in OpenAPI ([#2110](https://github.com/cedricziel/signaldb/issues/2110)) ([664c8fe](https://github.com/cedricziel/signaldb/commit/664c8fe52a51505ef5fc46a63293e1e35a1a1913))
* **router:** report the oldest data a query's source holds ([#2191](https://github.com/cedricziel/signaldb/issues/2191)) ([7911eb5](https://github.com/cedricziel/signaldb/commit/7911eb512868a40075187e47fdce0303cf1507a0))
* **router:** report the retention that applies to a query ([#2182](https://github.com/cedricziel/signaldb/issues/2182)) ([91ca14d](https://github.com/cedricziel/signaldb/commit/91ca14dfc6f4478155ef9095c1b84e4078a6da90))
* **router:** serve each OIDC provider on its own paths ([#2430](https://github.com/cedricziel/signaldb/issues/2430)) ([5b171da](https://github.com/cedricziel/signaldb/commit/5b171da57c3f290a2442c78619a9facaa68af51c))
* **router:** symbolicate browser exceptions with tenant source maps ([#2471](https://github.com/cedricziel/signaldb/issues/2471)) ([0c2c5b6](https://github.com/cedricziel/signaldb/commit/0c2c5b619fc80b6c48aefa13db403c4a68a23ee3))
* **router:** type the Query IR request pipeline as IrStage ([#2095](https://github.com/cedricziel/signaldb/issues/2095)) ([414ed92](https://github.com/cedricziel/signaldb/commit/414ed92b136367e2650b1c8de8f0cd12250cce5b))
* **router:** warn match_incomplete_trace from the query report trailer ([#2090](https://github.com/cedricziel/signaldb/issues/2090)) ([7ee6f46](https://github.com/cedricziel/signaldb/commit/7ee6f464d3512df3a2c4fddc06f90302c3c55b16))
* **schema:** let registry metric definitions declare aliases ([#2188](https://github.com/cedricziel/signaldb/issues/2188)) ([0817836](https://github.com/cedricziel/signaldb/commit/08178369ba741145ea42dc6ff3aeb2517e2ad1bc))
* show span links in the Query IR, MCP get_trace and the trace view ([#2177](https://github.com/cedricziel/signaldb/issues/2177)) ([b873eab](https://github.com/cedricziel/signaldb/commit/b873eabee7f7e4e836a530a3fc75fe5261cafb49))
* **traceql:** support !=, =~ and !~ and surface search errors over MCP ([#2178](https://github.com/cedricziel/signaldb/issues/2178)) ([ce929f5](https://github.com/cedricziel/signaldb/commit/ce929f5f321e5d826e2ba43edc67d7e26de67659))
* **ui:** add a Connect dialog to the app shell for MCP, CLI and API access ([#2093](https://github.com/cedricziel/signaldb/issues/2093)) ([0539ecf](https://github.com/cedricziel/signaldb/commit/0539ecfebdd29201ef44dca7d9d7d0e9dee2eb9c))
* **ui:** browse retained entity history independently of windowed metrics ([#2483](https://github.com/cedricziel/signaldb/issues/2483)) ([74ca88f](https://github.com/cedricziel/signaldb/commit/74ca88f248f4fc3d119d33362fc065df6830808a))
* **ui:** follow the provider's end-session URL on sign-out ([#2384](https://github.com/cedricziel/signaldb/issues/2384)) ([0227835](https://github.com/cedricziel/signaldb/commit/02278353bc6590e14f0d83a398bb4c989eac6b58))
* **ui:** load more rows of an Explore IR query page by page ([#2145](https://github.com/cedricziel/signaldb/issues/2145)) ([e011352](https://github.com/cedricziel/signaldb/commit/e01135294ab1c4e636848645769c027fd5d81930))
* **ui:** route login, logout and whoami through the generated client ([#2111](https://github.com/cedricziel/signaldb/issues/2111)) ([40a5735](https://github.com/cedricziel/signaldb/commit/40a5735ea0b72cbc1080f768bd6d8180a33c1287))
* **ui:** show one SSO button per OIDC provider ([#2432](https://github.com/cedricziel/signaldb/issues/2432)) ([d647f53](https://github.com/cedricziel/signaldb/commit/d647f538117f140b08814f0de0727647162a19f5))
* **ui:** show Query IR discovery details in Explore field pickers ([#2450](https://github.com/cedricziel/signaldb/issues/2450)) ([aad02d3](https://github.com/cedricziel/signaldb/commit/aad02d347430d0284c0051a374c3a02eb065458b))
* **ui:** tail the Logs list in live mode instead of re-running the window ([#2151](https://github.com/cedricziel/signaldb/issues/2151)) ([deaf256](https://github.com/cedricziel/signaldb/commit/deaf25620cabc285dd248c0e75d544c696273a52))


### Bug Fixes

* **query-ir:** keep the newest flamegraph profiles and reject inverted windows ([#2098](https://github.com/cedricziel/signaldb/issues/2098)) ([dda9bad](https://github.com/cedricziel/signaldb/commit/dda9bad2c86140ee9be861ee0e4cd5f2788cf8a9))
* **router:** honor repeated match[] selectors on Prometheus metadata endpoints ([#2396](https://github.com/cedricziel/signaldb/issues/2396)) ([8411f20](https://github.com/cedricziel/signaldb/commit/8411f20c25e5c6d664f523c91ff21119fc4ba3b9))
* **router:** read data for sample:true and flag partial discovery statistics ([#2176](https://github.com/cedricziel/signaldb/issues/2176)) ([ab5dcf7](https://github.com/cedricziel/signaldb/commit/ab5dcf78f47567a6e2a8f8a10dcf5dfd06cdfed5))
* **ui:** anchor phone nav overlays below the top bar ([#2160](https://github.com/cedricziel/signaldb/issues/2160)) ([7fbef44](https://github.com/cedricziel/signaldb/commit/7fbef4434c8289c33c41748341f22c4171c07b73))
* **ui:** distinguish loading and failures from empty results ([#2241](https://github.com/cedricziel/signaldb/issues/2241)) ([2e0a66a](https://github.com/cedricziel/signaldb/commit/2e0a66a03b2972b840b89b726d162873e6a3df9c))
* **ui:** distinguish log search, discovery and clipboard states ([#2445](https://github.com/cedricziel/signaldb/issues/2445)) ([7d0f6e5](https://github.com/cedricziel/signaldb/commit/7d0f6e5a3d0cc682676a3dc7d0e66b55251eecda))
* **ui:** explain empty processor lists ([#2230](https://github.com/cedricziel/signaldb/issues/2230)) ([2ede9c5](https://github.com/cedricziel/signaldb/commit/2ede9c53621bbb0f7ed042939335f4f749610354))
* **ui:** handle empty evaluation datasets ([#2229](https://github.com/cedricziel/signaldb/issues/2229)) ([0c4582c](https://github.com/cedricziel/signaldb/commit/0c4582c43cb5483af78fb418709fefc77e99df92))
* **ui:** hold data queries until the session is known ([#2127](https://github.com/cedricziel/signaldb/issues/2127)) ([42acfde](https://github.com/cedricziel/signaldb/commit/42acfdefeeb4f0a357f5f9517824137ffe660422))
* **ui:** improve narrow telemetry tables ([#2232](https://github.com/cedricziel/signaldb/issues/2232)) ([d0e0364](https://github.com/cedricziel/signaldb/commit/d0e036463be7c388421cee3206c8b1c968ccea19))
* **ui:** keep live logs scoped to the current window and tenant ([#2442](https://github.com/cedricziel/signaldb/issues/2442)) ([d38c4a5](https://github.com/cedricziel/signaldb/commit/d38c4a53ebea1e0feee13c7e01c74b78464bb58c))
* **ui:** keep metric references unique and run the first row without a formula ([#2444](https://github.com/cedricziel/signaldb/issues/2444)) ([a863daf](https://github.com/cedricziel/signaldb/commit/a863dafe7b4f13b1b4fbe76542a711b47c434a7a))
* **ui:** pin playwright to the @playwright/test range ([#2210](https://github.com/cedricziel/signaldb/issues/2210)) ([7674738](https://github.com/cedricziel/signaldb/commit/767473889f3d0273939548721be665346f377de9))
* **ui:** preserve saved sidebar widths when CSS caps a drag ([#2394](https://github.com/cedricziel/signaldb/issues/2394)) ([0c1dd4a](https://github.com/cedricziel/signaldb/commit/0c1dd4a563844522c340326fa9c8f86ddad81a00))
* **ui:** preserve trace context across log and waterfall navigation ([#2443](https://github.com/cedricziel/signaldb/issues/2443)) ([76b4c06](https://github.com/cedricziel/signaldb/commit/76b4c069d3ad8c71211257688354e0e4369161d6))
* **ui:** probe the session before mounting routes for a remembered tenant ([#2205](https://github.com/cedricziel/signaldb/issues/2205)) ([3c4ffad](https://github.com/cedricziel/signaldb/commit/3c4ffadc57f6751000d6e7172283b407e67fc18e))
* **ui:** recognize profiles without service namespaces ([#2231](https://github.com/cedricziel/signaldb/issues/2231)) ([2f238b0](https://github.com/cedricziel/signaldb/commit/2f238b02248c342283647ebc643b6d0eaf3e90e9))
* **ui:** refresh repeated metric queries and disable unsupported Live modes ([#2441](https://github.com/cedricziel/signaldb/issues/2441)) ([b609630](https://github.com/cedricziel/signaldb/commit/b6096301f44ed882a69236bda477c64eb00ccd05))
* **ui:** stabilize attribute tooltip sizing near viewport edges ([#2242](https://github.com/cedricziel/signaldb/issues/2242)) ([7dbf1b5](https://github.com/cedricziel/signaldb/commit/7dbf1b5c1f1bb7493cb01e644b4f2fbb4f93076b))


### Documentation

* describe PromQL execution through the Query IR ([#2042](https://github.com/cedricziel/signaldb/issues/2042)) ([3375b34](https://github.com/cedricziel/signaldb/commit/3375b344ff68b1c6f1b546bf36f7de00dd508357))


### Code Refactoring

* **ui:** build Query IR stages with the generated Ir* types ([#2094](https://github.com/cedricziel/signaldb/issues/2094)) ([962ebd4](https://github.com/cedricziel/signaldb/commit/962ebd4a26a2f9aa88db3ed35c28d2e15974702d))
* **ui:** use the generated SDK for proxy login recovery ([#2437](https://github.com/cedricziel/signaldb/issues/2437)) ([9f063e9](https://github.com/cedricziel/signaldb/commit/9f063e9f3feada0dfbe37da31fe143622ce6f86b))


### Tests

* **e2e:** verify CLI and MCP queries and linked profile flamegraphs ([#2490](https://github.com/cedricziel/signaldb/issues/2490)) ([4f219db](https://github.com/cedricziel/signaldb/commit/4f219db4530138a851af8e2f07be6c2dc2ec2230))
* **ui:** add per-tab Connect stories and register the dialog for design-sync ([#2106](https://github.com/cedricziel/signaldb/issues/2106)) ([625ca5b](https://github.com/cedricziel/signaldb/commit/625ca5b77d3fae1acffd555bb03b34900a0547d1))
* **ui:** follow seeded logs and trace groups through Explore ([#2488](https://github.com/cedricziel/signaldb/issues/2488)) ([9c6b55c](https://github.com/cedricziel/signaldb/commit/9c6b55c9bb68f2071aa8393e87b6294a387d736c))
* **ui:** let every RUM Sessions test wait for the tab to settle ([#2037](https://github.com/cedricziel/signaldb/issues/2037)) ([be6da37](https://github.com/cedricziel/signaldb/commit/be6da376263e06bf8ed48c19cdff2c616b7976d5))
* **ui:** require assertions and wait for live query results ([#2407](https://github.com/cedricziel/signaldb/issues/2407)) ([7c9f148](https://github.com/cedricziel/signaldb/commit/7c9f148179f60c495e86a149514795978389749a))
* **ui:** wait for the RUM timeline to remount before selecting an event ([#2036](https://github.com/cedricziel/signaldb/issues/2036)) ([6ec67a5](https://github.com/cedricziel/signaldb/commit/6ec67a53adef7981eaf6fb0f7178180bb1d4e3c9))


### Build System

* **deps-dev:** bump @axe-core/playwright from 4.11.1 to 4.13.0 ([#2227](https://github.com/cedricziel/signaldb/issues/2227)) ([4927697](https://github.com/cedricziel/signaldb/commit/49276975eb5cbe5e59f449d11f25ee9694cd4d8f))
* **deps-dev:** bump @axe-core/playwright from 4.13.0 to 4.14.0 ([#2274](https://github.com/cedricziel/signaldb/issues/2274)) ([1bb3102](https://github.com/cedricziel/signaldb/commit/1bb31023393c10f8d6ca087494f1007089838e58))
* **deps-dev:** bump @storybook/addon-docs from 10.6.0 to 10.6.1 ([#2226](https://github.com/cedricziel/signaldb/issues/2226)) ([a1e5b28](https://github.com/cedricziel/signaldb/commit/a1e5b288cd6af0353f019de3515de337abd941c1))
* **deps-dev:** bump @vitest/browser-playwright from 4.1.11 to 5.0.4 ([#2222](https://github.com/cedricziel/signaldb/issues/2222)) ([0704c73](https://github.com/cedricziel/signaldb/commit/0704c73bf4dfdec74cf7129fff03a14bed326836))
* **deps-dev:** bump @vitest/browser-playwright from 5.0.4 to 5.0.5 ([#2263](https://github.com/cedricziel/signaldb/issues/2263)) ([f12d355](https://github.com/cedricziel/signaldb/commit/f12d3551227a6ed67855b36b51c4cfe91e50eb1e))
* **deps-dev:** bump jsdom from 30.0.1 to 30.1.2 ([#2225](https://github.com/cedricziel/signaldb/issues/2225)) ([53e8128](https://github.com/cedricziel/signaldb/commit/53e8128cb7f12c87eb86f4d388c2bcf6e88894d6))
* **deps-dev:** bump sharp from 0.35.4 to 0.35.5 ([#2208](https://github.com/cedricziel/signaldb/issues/2208)) ([1bd5188](https://github.com/cedricziel/signaldb/commit/1bd5188aed54706c7643c1214f900463ca1a9418))
* **deps-dev:** bump the storybook group across 1 directory with 7 updates ([#2374](https://github.com/cedricziel/signaldb/issues/2374)) ([6e96eda](https://github.com/cedricziel/signaldb/commit/6e96eda85595c973b40e01d281fcece0e0a11e88))
* **deps-dev:** bump the storybook group with 7 updates ([#2310](https://github.com/cedricziel/signaldb/issues/2310)) ([98c49bc](https://github.com/cedricziel/signaldb/commit/98c49bc6f776a23e4b0d984295dbb2694a0d37a2))
* **deps-dev:** bump the storybook group with 7 updates ([#2342](https://github.com/cedricziel/signaldb/issues/2342)) ([2621aee](https://github.com/cedricziel/signaldb/commit/2621aee922649fb7be356ded18e81364a2bf0166))
* **deps-dev:** bump the testing group across 1 directory with 3 updates ([#2243](https://github.com/cedricziel/signaldb/issues/2243)) ([bf4b2ee](https://github.com/cedricziel/signaldb/commit/bf4b2eed5f45dc101befa64299ac1ccf52f695bc))
* **deps-dev:** bump the typescript-eslint group with 2 updates ([#2214](https://github.com/cedricziel/signaldb/issues/2214)) ([4dd42e5](https://github.com/cedricziel/signaldb/commit/4dd42e5f43dca8716da12392b8cce43c67e2e6df))
* **deps-dev:** bump the vitest group across 1 directory with 2 updates ([#2293](https://github.com/cedricziel/signaldb/issues/2293)) ([bc2b722](https://github.com/cedricziel/signaldb/commit/bc2b7229a1cd1565a1e9aa03965ca84da529accf))
* **deps-dev:** bump the vitest group with 3 updates ([#2375](https://github.com/cedricziel/signaldb/issues/2375)) ([d6c6092](https://github.com/cedricziel/signaldb/commit/d6c6092164a97ec32d15534ccd8bdbd6d1dddb44))
* **deps-dev:** bump typescript-eslint from 8.67.0 to 8.70.1 ([#2115](https://github.com/cedricziel/signaldb/issues/2115)) ([278a6b5](https://github.com/cedricziel/signaldb/commit/278a6b5b3d76a9118ba5dea3336e13446d9cafea))
* **deps-dev:** bump vite from 8.3.5 to 8.3.7 ([#2360](https://github.com/cedricziel/signaldb/issues/2360)) ([213ba5d](https://github.com/cedricziel/signaldb/commit/213ba5d9becbf2aa9cd39f3bcce9fba6f9489de8))
* **deps-dev:** bump vite from 8.3.7 to 8.4.4 in the vite group ([#2376](https://github.com/cedricziel/signaldb/issues/2376)) ([bfe9fd8](https://github.com/cedricziel/signaldb/commit/bfe9fd8983bd8807c99876a9001a7b6edbbc9fa0))
* **deps-dev:** bump vite-plugin-pwa from 1.3.0 to 2.0.0 ([#2283](https://github.com/cedricziel/signaldb/issues/2283)) ([7caa192](https://github.com/cedricziel/signaldb/commit/7caa1922ba115c6e1708d21de625dc51720eb399))
* **deps:** batch JS dependabot updates ([#2272](https://github.com/cedricziel/signaldb/issues/2272)) ([bf26b62](https://github.com/cedricziel/signaldb/commit/bf26b6219472273924c2e32b4691f73162293ee7))
* **deps:** bump @opentelemetry/api-logs from 0.221.0 to 0.222.0 ([#2114](https://github.com/cedricziel/signaldb/issues/2114)) ([696c396](https://github.com/cedricziel/signaldb/commit/696c39667eed08f19cbdda651d241ca9a4e6e23e))
* **deps:** bump @opentelemetry/auto-instrumentations-web ([#2216](https://github.com/cedricziel/signaldb/issues/2216)) ([b30ec6f](https://github.com/cedricziel/signaldb/commit/b30ec6f0edadbf81704373820935435d8a59d77d))
* **deps:** bump @opentelemetry/browser-instrumentation ([#2309](https://github.com/cedricziel/signaldb/issues/2309)) ([4407b4c](https://github.com/cedricziel/signaldb/commit/4407b4c9bb66e09c75d8d96113a5832162f80ca5))
* **deps:** bump @opentelemetry/context-zone from 2.10.0 to 2.12.0 ([#2264](https://github.com/cedricziel/signaldb/issues/2264)) ([329849c](https://github.com/cedricziel/signaldb/commit/329849c1a4fa4a0a2f11d4d495397e2e57c28b60))
* **deps:** bump @opentelemetry/instrumentation from 0.221.0 to 0.222.0 ([#2217](https://github.com/cedricziel/signaldb/issues/2217)) ([0a708d1](https://github.com/cedricziel/signaldb/commit/0a708d1f3ff14ad892f868282b3277ae40af6b5b))
* **deps:** bump @tanstack/react-query ([#2311](https://github.com/cedricziel/signaldb/issues/2311)) ([f12d7d4](https://github.com/cedricziel/signaldb/commit/f12d7d4989967606d62a964752a5bd6299a49709))
* **deps:** bump @tanstack/react-query ([#2377](https://github.com/cedricziel/signaldb/issues/2377)) ([b34f189](https://github.com/cedricziel/signaldb/commit/b34f189dabc8f38c9d5f43bad6f35a7ffaebd6de))
* **deps:** bump @tanstack/react-query from 5.101.4 to 5.104.2 ([#2240](https://github.com/cedricziel/signaldb/issues/2240)) ([dbf9efd](https://github.com/cedricziel/signaldb/commit/dbf9efd68e89d62edba4569f435dc3b9fd5f06a2))
* **deps:** bump @tanstack/react-virtual from 3.14.9 to 3.14.13 ([#2218](https://github.com/cedricziel/signaldb/issues/2218)) ([4493fa2](https://github.com/cedricziel/signaldb/commit/4493fa28e7bebd20fd0f30abe8ae06da97575538))
* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* **deps:** bump react-router from 8.5.0 to 8.5.1 ([#2357](https://github.com/cedricziel/signaldb/issues/2357)) ([3ed996e](https://github.com/cedricziel/signaldb/commit/3ed996e84e6052c4e6064e7b1a4741392afee5cc))
* **deps:** bump the opentelemetry group across 1 directory with 11 updates ([#2334](https://github.com/cedricziel/signaldb/issues/2334)) ([6dc857c](https://github.com/cedricziel/signaldb/commit/6dc857c819f78eec60ea01637b22494ffec1664a))
* **deps:** bump the opentelemetry group across 1 directory with 11 updates ([#2355](https://github.com/cedricziel/signaldb/issues/2355)) ([e64b198](https://github.com/cedricziel/signaldb/commit/e64b1980b54a3b1ec2f8e80abed81f26f10bb800))
* **deps:** bump the opentelemetry group with 2 updates ([#2297](https://github.com/cedricziel/signaldb/issues/2297)) ([8693eed](https://github.com/cedricziel/signaldb/commit/8693eedab6fdfc4ff5d75727bf2f660ee2137edf))
* **deps:** bump the opentelemetry group with 2 updates ([#2370](https://github.com/cedricziel/signaldb/issues/2370)) ([6473568](https://github.com/cedricziel/signaldb/commit/6473568dee26f2d294262f346cce2d17f23e899f))
* **deps:** bump the opentelemetry group with 7 updates ([#2292](https://github.com/cedricziel/signaldb/issues/2292)) ([2d8b289](https://github.com/cedricziel/signaldb/commit/2d8b2895d1bb30d6659b9ce556946005f94ba9a3))
* **deps:** bump the react group across 1 directory with 2 updates ([#2350](https://github.com/cedricziel/signaldb/issues/2350)) ([d84b7a2](https://github.com/cedricziel/signaldb/commit/d84b7a2e7e0b06b122eba023369f0dd1fcecdefa))
* **deps:** bump the tanstack group across 1 directory with 2 updates ([#2324](https://github.com/cedricziel/signaldb/issues/2324)) ([f6cbfb1](https://github.com/cedricziel/signaldb/commit/f6cbfb1e33ce699f41040fdc70af410b7c21c73d))
* **deps:** upgrade utoipa to 6 ([#2289](https://github.com/cedricziel/signaldb/issues/2289)) ([a464b6a](https://github.com/cedricziel/signaldb/commit/a464b6af6b2869d30b7d25518505760d0e89c792))
* **ui:** migrate browser telemetry to the OpenTelemetry JS 3.x SDK ([#2295](https://github.com/cedricziel/signaldb/issues/2295)) ([ff9efdf](https://github.com/cedricziel/signaldb/commit/ff9efdfb6144071220de23b32dfb8edc4bc86c86))


### Continuous Integration

* **test:** flag duplicate tests and require reasons for ignored cases ([#2408](https://github.com/cedricziel/signaldb/issues/2408)) ([3ff2386](https://github.com/cedricziel/signaldb/commit/3ff2386459b3bfd495ce5cf9473ac7931d422085))
</details>

<details><summary>loki-api: 0.1.4</summary>

## [0.1.4](https://github.com/cedricziel/signaldb/compare/loki-api-v0.1.3...loki-api-v0.1.4) (2026-12-22)


### Features

* **logql:** report scan statistics in Loki query responses ([#2438](https://github.com/cedricziel/signaldb/issues/2438)) ([14028a9](https://github.com/cedricziel/signaldb/commit/14028a9b3918efa90e801f9c44bbce4b57f52772))
* **logql:** resolve underscore labels through dataset metadata ([#2461](https://github.com/cedricziel/signaldb/issues/2461)) ([9bb6207](https://github.com/cedricziel/signaldb/commit/9bb620787b409cdb1b92e4afeaa73c409402d0c5))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>mcp-server: 0.3.0</summary>

## [0.3.0](https://github.com/cedricziel/signaldb/compare/mcp-server-v0.2.2...mcp-server-v0.3.0) (2026-12-22)


###   BREAKING CHANGES

* **traceql:** `Condition` has a new public `op` field, so code that constructs one must set it.
* **mcp-server:** discover_attributes and discover_metrics return the Query IR metadata envelope (logical dotted names, levels, cost) instead of a Tempo tag list, a Loki/Prometheus {status,data} array, or Pyroscope {names}. scope narrows by attribute level rather than routing to the Tempo v2 endpoints, and tag values need a declared set, a statistics sketch, or sample: true.

### Features

* **auth:** delegate management of named datasets within a tenant ([#2472](https://github.com/cedricziel/signaldb/issues/2472)) ([4a372f1](https://github.com/cedricziel/signaldb/commit/4a372f14cfccb814c722cf34143c9756cd24f0d5))
* **cli,mcp:** follow a Query IR live tail through the IR endpoint ([#2150](https://github.com/cedricziel/signaldb/issues/2150)) ([1219d9d](https://github.com/cedricziel/signaldb/commit/1219d9d971107f485ffb7a4737bda901eceaedc0))
* **cli,mcp:** page Query IR results through the IR endpoint ([#2144](https://github.com/cedricziel/signaldb/issues/2144)) ([9fc147d](https://github.com/cedricziel/signaldb/commit/9fc147d416a5329a31040af566424f40db3e5f6c))
* **mcp-server:** discover attributes and metrics through the Query IR ([#2077](https://github.com/cedricziel/signaldb/issues/2077)) ([37d58ea](https://github.com/cedricziel/signaldb/commit/37d58eac6e5ac2b3766b324e494f0c4901812a5a))
* **mcp:** add a list_services tool ([#2180](https://github.com/cedricziel/signaldb/issues/2180)) ([1e048d5](https://github.com/cedricziel/signaldb/commit/1e048d5a2da962559256a17d5311bdcf26760450)), refs [#2172](https://github.com/cedricziel/signaldb/issues/2172)
* **mcp:** serve the query-ir reference as fetchable sections ([#2179](https://github.com/cedricziel/signaldb/issues/2179)) ([afc4ff2](https://github.com/cedricziel/signaldb/commit/afc4ff28e47bd8b69c227fc35cb8a556e8482527)), refs [#2173](https://github.com/cedricziel/signaldb/issues/2173)
* **query-ir:** fetch one trace by ID without a range ([#2473](https://github.com/cedricziel/signaldb/issues/2473)) ([eaeaee8](https://github.com/cedricziel/signaldb/commit/eaeaee8366f55544a133fe2f4f5e9fee52d298c0))
* **router:** list discovery fields with their canonical authority type ([#2075](https://github.com/cedricziel/signaldb/issues/2075)) ([621aa46](https://github.com/cedricziel/signaldb/commit/621aa4674399a628470b73810e033963288a3866))
* **router:** publish UI login/logout and the full whoami response in OpenAPI ([#2110](https://github.com/cedricziel/signaldb/issues/2110)) ([664c8fe](https://github.com/cedricziel/signaldb/commit/664c8fe52a51505ef5fc46a63293e1e35a1a1913))
* **router:** symbolicate browser exceptions with tenant source maps ([#2471](https://github.com/cedricziel/signaldb/issues/2471)) ([0c2c5b6](https://github.com/cedricziel/signaldb/commit/0c2c5b619fc80b6c48aefa13db403c4a68a23ee3))
* **router:** type the Query IR request pipeline as IrStage ([#2095](https://github.com/cedricziel/signaldb/issues/2095)) ([414ed92](https://github.com/cedricziel/signaldb/commit/414ed92b136367e2650b1c8de8f0cd12250cce5b))
* show span links in the Query IR, MCP get_trace and the trace view ([#2177](https://github.com/cedricziel/signaldb/issues/2177)) ([b873eab](https://github.com/cedricziel/signaldb/commit/b873eabee7f7e4e836a530a3fc75fe5261cafb49))
* **traceql:** support !=, =~ and !~ and surface search errors over MCP ([#2178](https://github.com/cedricziel/signaldb/issues/2178)) ([ce929f5](https://github.com/cedricziel/signaldb/commit/ce929f5f321e5d826e2ba43edc67d7e26de67659))


### Bug Fixes

* **cli:** preserve linked span details in trace ID lookups ([#2469](https://github.com/cedricziel/signaldb/issues/2469)) ([30eb944](https://github.com/cedricziel/signaldb/commit/30eb944302a1f03b34c98de7eef87489a57868cf)), refs [#2421](https://github.com/cedricziel/signaldb/issues/2421)
* **mcp:** report profiles_for_trace durations and cover the tool end to end ([#2131](https://github.com/cedricziel/signaldb/issues/2131)) ([760bcbb](https://github.com/cedricziel/signaldb/commit/760bcbbe5c251560e4b3928d8949157ad942bded))
* **mcp:** serve sessionless requests from clients that skip initialize ([#2198](https://github.com/cedricziel/signaldb/issues/2198)) ([b6387f5](https://github.com/cedricziel/signaldb/commit/b6387f58f4f8c9036f99a9bdfaf68d32351b76fc))
* **query-ir:** resolve trace.id/span.id on traces and logs, name bad predicates over MCP ([#2206](https://github.com/cedricziel/signaldb/issues/2206)) ([b462073](https://github.com/cedricziel/signaldb/commit/b462073340a278c6ac5f4335afe4f18b5398ebce))
* **router:** read data for sample:true and flag partial discovery statistics ([#2176](https://github.com/cedricziel/signaldb/issues/2176)) ([ab5dcf7](https://github.com/cedricziel/signaldb/commit/ab5dcf78f47567a6e2a8f8a10dcf5dfd06cdfed5))
* shut down gracefully on SIGTERM ([#2503](https://github.com/cedricziel/signaldb/issues/2503)) ([d99e759](https://github.com/cedricziel/signaldb/commit/d99e75958a5165977dfd2b6f934fac18e55346ef))


### Code Refactoring

* **mcp-server:** compare profiles through the Query IR baseline ([#2103](https://github.com/cedricziel/signaldb/issues/2103)) ([153704e](https://github.com/cedricziel/signaldb/commit/153704eb82aa6955f197ec354f9abcb5bc0b3d7e))
* **mcp-server:** complete prompt arguments through the Query IR ([#2097](https://github.com/cedricziel/signaldb/issues/2097)) ([3ab363d](https://github.com/cedricziel/signaldb/commit/3ab363d67579e4d75cb3bb551f5325ae270938bc))
* **mcp-server:** discover profile types through the Query IR ([#2101](https://github.com/cedricziel/signaldb/issues/2101)) ([b6ff25a](https://github.com/cedricziel/signaldb/commit/b6ff25a19b4e4d0578231c9ceeec249d88237d35))
* **mcp-server:** list a trace's profiles through the Query IR ([#2104](https://github.com/cedricziel/signaldb/issues/2104)) ([a351006](https://github.com/cedricziel/signaldb/commit/a351006e33b8cdba9c06c319c1fa5e53c26b6428))
* **mcp-server:** search profiles through the Query IR flamegraph ([#2102](https://github.com/cedricziel/signaldb/issues/2102)) ([26db597](https://github.com/cedricziel/signaldb/commit/26db597571d076b420eb4011510e5189f3e2cfb8))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* **deps:** bump rmcp from 3.10.0 to 3.16.0 ([#2391](https://github.com/cedricziel/signaldb/issues/2391)) ([0cc42a9](https://github.com/cedricziel/signaldb/commit/0cc42a9a67ad9212c8217374dcab55d2d836b614))
* **deps:** clear cargo-audit advisories (zstd, arrow, pulldown-cmark, sqlx 0.9, quinn, rustix, rmcp) ([#2329](https://github.com/cedricziel/signaldb/issues/2329)) ([711ef27](https://github.com/cedricziel/signaldb/commit/711ef2772547b8e034b12f4a54701b18b07390ac))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>prometheus-api: 0.1.5</summary>

## [0.1.5](https://github.com/cedricziel/signaldb/compare/prometheus-api-v0.1.4...prometheus-api-v0.1.5) (2026-12-22)


### Features

* **promql:** return timestamped string literals for instant queries ([#2424](https://github.com/cedricziel/signaldb/issues/2424)) ([8c82be4](https://github.com/cedricziel/signaldb/commit/8c82be45c17afd4e4f0640d016d7ae65f305de42))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>pyroscope-api: 0.1.4</summary>

## [0.1.4](https://github.com/cedricziel/signaldb/compare/pyroscope-api-v0.1.3...pyroscope-api-v0.1.4) (2026-12-22)


### Features

* **pyroscope:** populate render timelines and profile metadata ([#2435](https://github.com/cedricziel/signaldb/issues/2435)) ([cd36dd1](https://github.com/cedricziel/signaldb/commit/cd36dd118b7d9ae07165ac4d6d2e06d08126245e))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>signal-producer: 0.2.3</summary>

## [0.2.3](https://github.com/cedricziel/signaldb/compare/signal-producer-v0.2.2...signal-producer-v0.2.3) (2026-12-22)


### Tests

* **grafana:** run live datasource journeys and route TraceQL to the querier ([#2492](https://github.com/cedricziel/signaldb/issues/2492)) ([4d29e97](https://github.com/cedricziel/signaldb/commit/4d29e97ee45b6faefc9316944096a0e7fc6e8ed2))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>signaldb-api: 0.2.3</summary>

## [0.2.3](https://github.com/cedricziel/signaldb/compare/signaldb-api-v0.2.2...signaldb-api-v0.2.3) (2026-12-22)


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>signaldb-sdk: 0.3.0</summary>

## [0.3.0](https://github.com/cedricziel/signaldb/compare/signaldb-sdk-v0.2.2...signaldb-sdk-v0.3.0) (2026-12-22)


###   BREAKING CHANGES

* **traceql:** `Condition` has a new public `op` field, so code that constructs one must set it.
* **mcp-server:** discover_attributes and discover_metrics return the Query IR metadata envelope (logical dotted names, levels, cost) instead of a Tempo tag list, a Loki/Prometheus {status,data} array, or Pyroscope {names}. scope narrows by attribute level rather than routing to the Tempo v2 endpoints, and tag values need a declared set, a statistics sketch, or sample: true.

### Features

* **auth:** delegate management of named datasets within a tenant ([#2472](https://github.com/cedricziel/signaldb/issues/2472)) ([4a372f1](https://github.com/cedricziel/signaldb/commit/4a372f14cfccb814c722cf34143c9756cd24f0d5))
* **catalog:** materialize resource entity history on ingest ([#2482](https://github.com/cedricziel/signaldb/issues/2482)) ([c3f5900](https://github.com/cedricziel/signaldb/commit/c3f59000d3e9d688173b90b9d17162cc84a1e88f))
* **catalog:** resolve retained resource digests to entity history ([#2487](https://github.com/cedricziel/signaldb/issues/2487)) ([a80ba97](https://github.com/cedricziel/signaldb/commit/a80ba978838b7b37086909d042598a94658aa84d))
* **common:** merge discovery fields with the type authority's canonical types ([#2074](https://github.com/cedricziel/signaldb/issues/2074)) ([36b7266](https://github.com/cedricziel/signaldb/commit/36b7266ec9442a10aaec8b7eb45d654b6cb27ec7))
* **logql:** return instant vectors for metric queries ([#2427](https://github.com/cedricziel/signaldb/issues/2427)) ([15afb01](https://github.com/cedricziel/signaldb/commit/15afb0158bf61d0c181c29be636d22706d8a8b4b))
* **mcp-server:** discover attributes and metrics through the Query IR ([#2077](https://github.com/cedricziel/signaldb/issues/2077)) ([37d58ea](https://github.com/cedricziel/signaldb/commit/37d58eac6e5ac2b3766b324e494f0c4901812a5a))
* **promql:** return timestamped string literals for instant queries ([#2424](https://github.com/cedricziel/signaldb/issues/2424)) ([8c82be4](https://github.com/cedricziel/signaldb/commit/8c82be45c17afd4e4f0640d016d7ae65f305de42))
* **pyroscope:** populate render timelines and profile metadata ([#2435](https://github.com/cedricziel/signaldb/issues/2435)) ([cd36dd1](https://github.com/cedricziel/signaldb/commit/cd36dd118b7d9ae07165ac4d6d2e06d08126245e))
* **querier:** add histogram_avg, histogram_stddev and histogram_stdvar ([#2187](https://github.com/cedricziel/signaldb/issues/2187)) ([626a417](https://github.com/cedricziel/signaldb/commit/626a41777f5393eb364a00b9fa211cd674f2eb09))
* **query-ir:** correlate to another signal with semi and anti joins (irVersion 11) ([#2052](https://github.com/cedricziel/signaldb/issues/2052)) ([ad0cd64](https://github.com/cedricziel/signaldb/commit/ad0cd644101af8f140dd7ae89fdc09f94dab9ca2))
* **query-ir:** differential flamegraph over a baseline window (irVersion 13) ([#2100](https://github.com/cedricziel/signaldb/issues/2100)) ([5e36ddb](https://github.com/cedricziel/signaldb/commit/5e36ddbea6b114c7c2077eca2ee28b9b0fa8089f))
* **query-ir:** fetch one trace by ID without a range ([#2473](https://github.com/cedricziel/signaldb/issues/2473)) ([eaeaee8](https://github.com/cedricziel/signaldb/commit/eaeaee8366f55544a133fe2f4f5e9fee52d298c0))
* **query-ir:** trace result envelope (irVersion 12) ([#2063](https://github.com/cedricziel/signaldb/issues/2063)) ([934b6bc](https://github.com/cedricziel/signaldb/commit/934b6bccf5d5fdb12595c07191804091664ae145))
* **router:** accept OIDC back-channel logout tokens ([#2452](https://github.com/cedricziel/signaldb/issues/2452)) ([83430bb](https://github.com/cedricziel/signaldb/commit/83430bb93c8cc71e7afb75711466e8d471d165ff))
* **router:** end the provider session on SSO sign-out ([#2383](https://github.com/cedricziel/signaldb/issues/2383)) ([493938c](https://github.com/cedricziel/signaldb/commit/493938c563da4d481259942358ad6e7a1be84787))
* **router:** list discovery fields with their canonical authority type ([#2075](https://github.com/cedricziel/signaldb/issues/2075)) ([621aa46](https://github.com/cedricziel/signaldb/commit/621aa4674399a628470b73810e033963288a3866))
* **router:** live-tail Query IR rows and trace results (IR v15) ([#2148](https://github.com/cedricziel/signaldb/issues/2148)) ([57ac3c7](https://github.com/cedricziel/signaldb/commit/57ac3c74646037f2198b86f787da3b7a161d6ffd))
* **router:** paginate Query IR rows and trace results (IR v14) ([#2142](https://github.com/cedricziel/signaldb/issues/2142)) ([67023cc](https://github.com/cedricziel/signaldb/commit/67023cc0f71ab345f23d6278f9a917ee3d349941))
* **router:** publish the Query IR stage grammar as typed OpenAPI schemas ([#2088](https://github.com/cedricziel/signaldb/issues/2088)) ([55e79d8](https://github.com/cedricziel/signaldb/commit/55e79d8fdcb6b5703d1d66801477ae7c714ce6e3))
* **router:** publish UI login/logout and the full whoami response in OpenAPI ([#2110](https://github.com/cedricziel/signaldb/issues/2110)) ([664c8fe](https://github.com/cedricziel/signaldb/commit/664c8fe52a51505ef5fc46a63293e1e35a1a1913))
* **router:** report the oldest data a query's source holds ([#2191](https://github.com/cedricziel/signaldb/issues/2191)) ([7911eb5](https://github.com/cedricziel/signaldb/commit/7911eb512868a40075187e47fdce0303cf1507a0))
* **router:** report the retention that applies to a query ([#2182](https://github.com/cedricziel/signaldb/issues/2182)) ([91ca14d](https://github.com/cedricziel/signaldb/commit/91ca14dfc6f4478155ef9095c1b84e4078a6da90))
* **router:** serve each OIDC provider on its own paths ([#2430](https://github.com/cedricziel/signaldb/issues/2430)) ([5b171da](https://github.com/cedricziel/signaldb/commit/5b171da57c3f290a2442c78619a9facaa68af51c))
* **router:** symbolicate browser exceptions with tenant source maps ([#2471](https://github.com/cedricziel/signaldb/issues/2471)) ([0c2c5b6](https://github.com/cedricziel/signaldb/commit/0c2c5b619fc80b6c48aefa13db403c4a68a23ee3))
* **router:** type the Query IR request pipeline as IrStage ([#2095](https://github.com/cedricziel/signaldb/issues/2095)) ([414ed92](https://github.com/cedricziel/signaldb/commit/414ed92b136367e2650b1c8de8f0cd12250cce5b))
* **router:** warn match_incomplete_trace from the query report trailer ([#2090](https://github.com/cedricziel/signaldb/issues/2090)) ([7ee6f46](https://github.com/cedricziel/signaldb/commit/7ee6f464d3512df3a2c4fddc06f90302c3c55b16))
* **schema:** let registry metric definitions declare aliases ([#2188](https://github.com/cedricziel/signaldb/issues/2188)) ([0817836](https://github.com/cedricziel/signaldb/commit/08178369ba741145ea42dc6ff3aeb2517e2ad1bc))
* **traceql:** support !=, =~ and !~ and surface search errors over MCP ([#2178](https://github.com/cedricziel/signaldb/issues/2178)) ([ce929f5](https://github.com/cedricziel/signaldb/commit/ce929f5f321e5d826e2ba43edc67d7e26de67659))
* **ui:** show one SSO button per OIDC provider ([#2432](https://github.com/cedricziel/signaldb/issues/2432)) ([d647f53](https://github.com/cedricziel/signaldb/commit/d647f538117f140b08814f0de0727647162a19f5))


### Bug Fixes

* **cli:** preserve linked span details in trace ID lookups ([#2469](https://github.com/cedricziel/signaldb/issues/2469)) ([30eb944](https://github.com/cedricziel/signaldb/commit/30eb944302a1f03b34c98de7eef87489a57868cf)), refs [#2421](https://github.com/cedricziel/signaldb/issues/2421)
* **deps:** repair main after the DataFusion 56 / arrow 60 dependabot merges ([#2363](https://github.com/cedricziel/signaldb/issues/2363)) ([0f65fa9](https://github.com/cedricziel/signaldb/commit/0f65fa9dcafdb3a27a25d835e904363b4e925fcf))
* **query-ir:** keep the newest flamegraph profiles and reject inverted windows ([#2098](https://github.com/cedricziel/signaldb/issues/2098)) ([dda9bad](https://github.com/cedricziel/signaldb/commit/dda9bad2c86140ee9be861ee0e4cd5f2788cf8a9))
* **router:** honor repeated match[] selectors on Prometheus metadata endpoints ([#2396](https://github.com/cedricziel/signaldb/issues/2396)) ([8411f20](https://github.com/cedricziel/signaldb/commit/8411f20c25e5c6d664f523c91ff21119fc4ba3b9))
* **router:** read data for sample:true and flag partial discovery statistics ([#2176](https://github.com/cedricziel/signaldb/issues/2176)) ([ab5dcf7](https://github.com/cedricziel/signaldb/commit/ab5dcf78f47567a6e2a8f8a10dcf5dfd06cdfed5))


### Documentation

* describe PromQL execution through the Query IR ([#2042](https://github.com/cedricziel/signaldb/issues/2042)) ([3375b34](https://github.com/cedricziel/signaldb/commit/3375b344ff68b1c6f1b546bf36f7de00dd508357))


### Tests

* verify LogQL diagnostics and SDK discovery requests ([#2422](https://github.com/cedricziel/signaldb/issues/2422)) ([f2db4a6](https://github.com/cedricziel/signaldb/commit/f2db4a603fea0cf31410ba67fa4154f9127d56fa))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* **deps:** bump the codegen-toolchain group with 2 updates ([#2366](https://github.com/cedricziel/signaldb/issues/2366)) ([05e870b](https://github.com/cedricziel/signaldb/commit/05e870b3ba5af8ccd8ec8a34486373ab67f4edb8))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>tempo-api: 0.1.4</summary>

## [0.1.4](https://github.com/cedricziel/signaldb/compare/tempo-api-v0.1.3...tempo-api-v0.1.4) (2026-12-22)


### Features

* **tempo:** evaluate TraceQL metrics over stored spans ([#2447](https://github.com/cedricziel/signaldb/issues/2447)) ([8817edc](https://github.com/cedricziel/signaldb/commit/8817edc049c9229d60cdd0ffa1b4d28e6a491b47))


### Bug Fixes

* **deps:** repair main after the DataFusion 56 / arrow 60 dependabot merges ([#2363](https://github.com/cedricziel/signaldb/issues/2363)) ([0f65fa9](https://github.com/cedricziel/signaldb/commit/0f65fa9dcafdb3a27a25d835e904363b4e925fcf))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* **deps:** bump tonic-prost-build from 0.14.6 to 0.14.9 ([#2317](https://github.com/cedricziel/signaldb/issues/2317)) ([6da64a1](https://github.com/cedricziel/signaldb/commit/6da64a19e6f1912dd93bee111c8d5142d2c17138))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>tests-integration: 0.1.8</summary>

### Dependencies


</details>

<details><summary>acceptor: 0.5.0</summary>

## [0.5.0](https://github.com/cedricziel/signaldb/compare/acceptor-v0.4.1...acceptor-v0.5.0) (2026-12-22)


### Features

* **acceptor:** cap attributes per record at ingest ([#2185](https://github.com/cedricziel/signaldb/issues/2185)) ([56cc1f0](https://github.com/cedricziel/signaldb/commit/56cc1f0cad0aef215eb54639f187f55cd8055af5)), refs [#821](https://github.com/cedricziel/signaldb/issues/821)
* **acceptor:** override attribute limits per tenant ([#2186](https://github.com/cedricziel/signaldb/issues/2186)) ([6f8d408](https://github.com/cedricziel/signaldb/commit/6f8d408c823bc1fbd95533cadfb8cd6d1f24791b)), refs [#821](https://github.com/cedricziel/signaldb/issues/821)


### Bug Fixes

* **acceptor:** route Snappy remote writes to the Prometheus decoder ([#2489](https://github.com/cedricziel/signaldb/issues/2489)) ([0aa50af](https://github.com/cedricziel/signaldb/commit/0aa50af38c3987fd54979a7b08c3d2e79d1dfd65))
* **compactor:** advertise COMPACTOR_ADVERTISE_ADDR instead of the bind address ([#2107](https://github.com/cedricziel/signaldb/issues/2107)) ([2b8adb7](https://github.com/cedricziel/signaldb/commit/2b8adb7f23df02ee44a7d7f72dde53bcdd436254)), refs [#1844](https://github.com/cedricziel/signaldb/issues/1844)
* **monolith:** share the service catalog across registrations ([#2439](https://github.com/cedricziel/signaldb/issues/2439)) ([ba76d09](https://github.com/cedricziel/signaldb/commit/ba76d09ceee12888a5534be57925aaa5c430f490))
* **monolith:** supervise listeners and drain OTLP before writer shutdown ([#2463](https://github.com/cedricziel/signaldb/issues/2463)) ([132fb41](https://github.com/cedricziel/signaldb/commit/132fb41def4812f0daa8eb1f2c36e5bbc8ae43f0))
* shut down gracefully on SIGTERM ([#2503](https://github.com/cedricziel/signaldb/issues/2503)) ([d99e759](https://github.com/cedricziel/signaldb/commit/d99e75958a5165977dfd2b6f934fac18e55346ef))
* **wal:** keep entries pending across storage read failures ([#2434](https://github.com/cedricziel/signaldb/issues/2434)) ([b9b2a10](https://github.com/cedricziel/signaldb/commit/b9b2a10038e4902ea0040327943ca4d8136493e3))
* **wal:** keep partially processed segments intact during cleanup ([#2425](https://github.com/cedricziel/signaldb/issues/2425)) ([b983914](https://github.com/cedricziel/signaldb/commit/b98391476840e24139c5cb81ac2c922e70c36bab))


### Performance Improvements

* **acceptor:** send WAL IPC bytes to the writer without re-encoding ([#2192](https://github.com/cedricziel/signaldb/issues/2192)) ([be7e5ee](https://github.com/cedricziel/signaldb/commit/be7e5ee93f9f539ed86adf476e03fe044ee00768)), refs [#942](https://github.com/cedricziel/signaldb/issues/942)


### Code Refactoring

* **acceptor:** share OTLP export and WAL forwarding paths ([#2474](https://github.com/cedricziel/signaldb/issues/2474)) ([c05a876](https://github.com/cedricziel/signaldb/commit/c05a8766bc6373939d737f8120591a4114767da6))
* **common:** let ServiceBootstrap resolve the advertised address ([#2121](https://github.com/cedricziel/signaldb/issues/2121)) ([6bef83b](https://github.com/cedricziel/signaldb/commit/6bef83b68b873ea7407d0f92981665a2b4cb420e))


### Tests

* wait for the SQLite worker before reading DB spans ([#2509](https://github.com/cedricziel/signaldb/issues/2509)) ([a34e4c0](https://github.com/cedricziel/signaldb/commit/a34e4c0e0049e082c7ab53262a572c4246dcb663)), refs [#2507](https://github.com/cedricziel/signaldb/issues/2507)


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>common: 0.5.0</summary>

## [0.5.0](https://github.com/cedricziel/signaldb/compare/common-v0.4.1...common-v0.5.0) (2026-12-22)


###   BREAKING CHANGES

* **common:** the acceptor, router, writer, querier and compactor no longer start as standalone services when [storage].dsn is unset or uses memory://, or when a dataset override uses memory://. Set the same SIGNALDB_STORAGE_DSN on all of them before upgrading.
* **querier:** a standalone querier with no `memory_limit_mb` is now bounded (set 0 to opt out), and a tenant running more than 8 concurrent queries gets RESOURCE_EXHAUSTED unless `max_concurrent_queries_per_tenant` is raised (0 = unlimited).

### Features

* **acceptor:** cap attributes per record at ingest ([#2185](https://github.com/cedricziel/signaldb/issues/2185)) ([56cc1f0](https://github.com/cedricziel/signaldb/commit/56cc1f0cad0aef215eb54639f187f55cd8055af5)), refs [#821](https://github.com/cedricziel/signaldb/issues/821)
* **acceptor:** override attribute limits per tenant ([#2186](https://github.com/cedricziel/signaldb/issues/2186)) ([6f8d408](https://github.com/cedricziel/signaldb/commit/6f8d408c823bc1fbd95533cadfb8cd6d1f24791b)), refs [#821](https://github.com/cedricziel/signaldb/issues/821)
* **auth:** delegate management of named datasets within a tenant ([#2472](https://github.com/cedricziel/signaldb/issues/2472)) ([4a372f1](https://github.com/cedricziel/signaldb/commit/4a372f14cfccb814c722cf34143c9756cd24f0d5))
* **auth:** optionally apply allowed_email_domains to OIDC account linking ([#2403](https://github.com/cedricziel/signaldb/issues/2403)) ([ca2aa98](https://github.com/cedricziel/signaldb/commit/ca2aa989ca6a784c8c19032d128853a3b0fe5fda))
* **catalog:** materialize resource entity history on ingest ([#2482](https://github.com/cedricziel/signaldb/issues/2482)) ([c3f5900](https://github.com/cedricziel/signaldb/commit/c3f59000d3e9d688173b90b9d17162cc84a1e88f))
* **catalog:** record how each UI session was created ([#2382](https://github.com/cedricziel/signaldb/issues/2382)) ([37c6db3](https://github.com/cedricziel/signaldb/commit/37c6db30896408708e5a9e8bc2ce9a2dae69b441))
* **catalog:** record the OIDC sid and subject on SSO sessions ([#2451](https://github.com/cedricziel/signaldb/issues/2451)) ([c92a52c](https://github.com/cedricziel/signaldb/commit/c92a52c85ad30f822ab0adb05ab8675bddf5f1a1))
* **catalog:** resolve retained resource digests to entity history ([#2487](https://github.com/cedricziel/signaldb/issues/2487)) ([a80ba97](https://github.com/cedricziel/signaldb/commit/a80ba978838b7b37086909d042598a94658aa84d))
* **cli:** use Query IR in the TUI and share panel state ([#2477](https://github.com/cedricziel/signaldb/issues/2477)) ([e9f1979](https://github.com/cedricziel/signaldb/commit/e9f1979aada2a7fc5bf27fcbaafe2930fc4b1014))
* **common:** add the Query IR pagination cursor codec ([#2136](https://github.com/cedricziel/signaldb/issues/2136)) ([54f01b4](https://github.com/cedricziel/signaldb/commit/54f01b40dc4f46882751e3998853c104dc6a75e6))
* **common:** enforce the SignalDB telemetry registry contract ([#2465](https://github.com/cedricziel/signaldb/issues/2465)) ([e6e974b](https://github.com/cedricziel/signaldb/commit/e6e974be3b8da4df614ea3c8b877723fcffeae4c))
* **common:** merge discovery fields with the type authority's canonical types ([#2074](https://github.com/cedricziel/signaldb/issues/2074)) ([36b7266](https://github.com/cedricziel/signaldb/commit/36b7266ec9442a10aaec8b7eb45d654b6cb27ec7))
* **common:** sign and bound Query IR cursors ([#2137](https://github.com/cedricziel/signaldb/issues/2137)) ([f41dbe4](https://github.com/cedricziel/signaldb/commit/f41dbe4632c5c588af77c4600274e22f1fb7acb8))
* **common:** source-aware attribute qualifier shared with the planner ([#2073](https://github.com/cedricziel/signaldb/issues/2073)) ([a0ec69f](https://github.com/cedricziel/signaldb/commit/a0ec69ff596d0033ce7064e9cedbb6dd8ef6790e))
* **compactor:** backfill and compact trace ID postings by dataset ([#2478](https://github.com/cedricziel/signaldb/issues/2478)) ([1234631](https://github.com/cedricziel/signaldb/commit/12346310c3d4d698574a6e4e85c79d022a5bae3c))
* **compactor:** demote legacy labels after consecutive quiet rewrites ([#2467](https://github.com/cedricziel/signaldb/issues/2467)) ([7a39509](https://github.com/cedricziel/signaldb/commit/7a395095453c068cae894c4f1c24940bbd2be9d3))
* **compactor:** resolve promotion budgets per tenant and dataset ([#2464](https://github.com/cedricziel/signaldb/issues/2464)) ([3b87260](https://github.com/cedricziel/signaldb/commit/3b872606023c04aa05a8deaf98f0250d8df6201f))
* **config:** accept a list of OIDC providers ([#2429](https://github.com/cedricziel/signaldb/issues/2429)) ([f45edab](https://github.com/cedricziel/signaldb/commit/f45edab93281eaa9d6fbef1cb72cc8c64ac2c38c))
* **logql:** report scan statistics in Loki query responses ([#2438](https://github.com/cedricziel/signaldb/issues/2438)) ([14028a9](https://github.com/cedricziel/signaldb/commit/14028a9b3918efa90e801f9c44bbce4b57f52772))
* **pyroscope:** populate render timelines and profile metadata ([#2435](https://github.com/cedricziel/signaldb/issues/2435)) ([cd36dd1](https://github.com/cedricziel/signaldb/commit/cd36dd118b7d9ae07165ac4d6d2e06d08126245e))
* **querier:** bound a Query IR page to a live-tail window ([#2146](https://github.com/cedricziel/signaldb/issues/2146)) ([10421b0](https://github.com/cedricziel/signaldb/commit/10421b0ec2a787b62f515ba61b8e193787e5940b))
* **querier:** bound memory and per-tenant concurrency by default ([#2161](https://github.com/cedricziel/signaldb/issues/2161)) ([93dc0d9](https://github.com/cedricziel/signaldb/commit/93dc0d9e60c84ddfc6fb876b09e40be4e7b305cc))
* **querier:** cut a page off a sorted Query IR result ([#2138](https://github.com/cedricziel/signaldb/issues/2138)) ([3dfe244](https://github.com/cedricziel/signaldb/commit/3dfe24454916835dad0025181660e13b78096303))
* **querier:** execute a Query IR ticket's page ([#2139](https://github.com/cedricziel/signaldb/issues/2139)) ([32a3f27](https://github.com/cedricziel/signaldb/commit/32a3f271e3e737a26587f702a217d4c7b69ae323))
* **querier:** prune covered hours for bare trace ID lookups ([#2480](https://github.com/cedricziel/signaldb/issues/2480)) ([1dc5c17](https://github.com/cedricziel/signaldb/commit/1dc5c17548aa348e68ccf13fc649b86a1423673a))
* **query-ir:** correlate to another signal with semi and anti joins (irVersion 11) ([#2052](https://github.com/cedricziel/signaldb/issues/2052)) ([ad0cd64](https://github.com/cedricziel/signaldb/commit/ad0cd644101af8f140dd7ae89fdc09f94dab9ca2))
* **query-ir:** structural match stage over traces (irVersion 12) ([#2065](https://github.com/cedricziel/signaldb/issues/2065)) ([c34ee37](https://github.com/cedricziel/signaldb/commit/c34ee3789ae0b695f0e2a052e5af28adb1d2e284))
* **router:** end the provider session on SSO sign-out ([#2383](https://github.com/cedricziel/signaldb/issues/2383)) ([493938c](https://github.com/cedricziel/signaldb/commit/493938c563da4d481259942358ad6e7a1be84787))
* **router:** publish the Query IR stage grammar as typed OpenAPI schemas ([#2088](https://github.com/cedricziel/signaldb/issues/2088)) ([55e79d8](https://github.com/cedricziel/signaldb/commit/55e79d8fdcb6b5703d1d66801477ae7c714ce6e3))
* **router:** publish UI login/logout and the full whoami response in OpenAPI ([#2110](https://github.com/cedricziel/signaldb/issues/2110)) ([664c8fe](https://github.com/cedricziel/signaldb/commit/664c8fe52a51505ef5fc46a63293e1e35a1a1913))
* **router:** report the oldest data a query's source holds ([#2191](https://github.com/cedricziel/signaldb/issues/2191)) ([7911eb5](https://github.com/cedricziel/signaldb/commit/7911eb512868a40075187e47fdce0303cf1507a0))
* **router:** report the retention that applies to a query ([#2182](https://github.com/cedricziel/signaldb/issues/2182)) ([91ca14d](https://github.com/cedricziel/signaldb/commit/91ca14dfc6f4478155ef9095c1b84e4078a6da90))
* **router:** send OIDC prompt, max_age and acr_values ([#2380](https://github.com/cedricziel/signaldb/issues/2380)) ([e952d75](https://github.com/cedricziel/signaldb/commit/e952d7573764c5edf661ace81a1c04064250f546))
* **router:** sign SSO sessions out at the provider that created them ([#2431](https://github.com/cedricziel/signaldb/issues/2431)) ([7f51f77](https://github.com/cedricziel/signaldb/commit/7f51f776a05e865376f46d2e2e02dd15ae4e7d7f))
* **router:** warn match_incomplete_trace from the query report trailer ([#2090](https://github.com/cedricziel/signaldb/issues/2090)) ([7ee6f46](https://github.com/cedricziel/signaldb/commit/7ee6f464d3512df3a2c4fddc06f90302c3c55b16))
* **schema:** bundle Docker Stats receiver metrics for the container entity ([#2209](https://github.com/cedricziel/signaldb/issues/2209)) ([b839ed5](https://github.com/cedricziel/signaldb/commit/b839ed56d4743fd15c4912d6f73d77f95c7b3077))
* **schema:** let registry metric definitions declare aliases ([#2188](https://github.com/cedricziel/signaldb/issues/2188)) ([0817836](https://github.com/cedricziel/signaldb/commit/08178369ba741145ea42dc6ff3aeb2517e2ad1bc))
* **self-monitoring:** support opt-in exception log records ([#2456](https://github.com/cedricziel/signaldb/issues/2456)) ([21b4543](https://github.com/cedricziel/signaldb/commit/21b4543862016a4b5ea35e242de061aa59255a54))
* show span links in the Query IR, MCP get_trace and the trace view ([#2177](https://github.com/cedricziel/signaldb/issues/2177)) ([b873eab](https://github.com/cedricziel/signaldb/commit/b873eabee7f7e4e836a530a3fc75fe5261cafb49))
* **storage:** dictionary-encode repeated resource snapshots in typed signal files ([#2485](https://github.com/cedricziel/signaldb/issues/2485)) ([8cb30c6](https://github.com/cedricziel/signaldb/commit/8cb30c653f00fbc7e334de2adcb78ff9153081a2))
* **writer:** verify trace index postings before publishing spans ([#2475](https://github.com/cedricziel/signaldb/issues/2475)) ([f13d53c](https://github.com/cedricziel/signaldb/commit/f13d53c1105e57a49b87277156995d4c57d38eb8))


### Bug Fixes

* **common:** clear attribute statistics when a table is recreated ([#2169](https://github.com/cedricziel/signaldb/issues/2169)) ([63e5286](https://github.com/cedricziel/signaldb/commit/63e5286c7d6c5b41b493d0bf98d10c1bed9a8738))
* **common:** refuse in-memory object storage in standalone services ([#2502](https://github.com/cedricziel/signaldb/issues/2502)) ([162fe9b](https://github.com/cedricziel/signaldb/commit/162fe9b042d9677e6f1b9cb90fc7105795f74a3b)), refs [#2499](https://github.com/cedricziel/signaldb/issues/2499)
* **common:** reject demo mode combined with disable_password_login ([#2402](https://github.com/cedricziel/signaldb/issues/2402)) ([2d7a010](https://github.com/cedricziel/signaldb/commit/2d7a010bf8ae20409f7db38ddcb65ac20df9c811)), refs [#2401](https://github.com/cedricziel/signaldb/issues/2401)
* **common:** serialize PostgreSQL catalog schema creation across services ([#2504](https://github.com/cedricziel/signaldb/issues/2504)) ([3fbe25e](https://github.com/cedricziel/signaldb/commit/3fbe25ec3b2357da265b16d25e860f99a574f612))
* **compactor:** advertise COMPACTOR_ADVERTISE_ADDR instead of the bind address ([#2107](https://github.com/cedricziel/signaldb/issues/2107)) ([2b8adb7](https://github.com/cedricziel/signaldb/commit/2b8adb7f23df02ee44a7d7f72dde53bcdd436254)), refs [#1844](https://github.com/cedricziel/signaldb/issues/1844)
* **config:** keep connection credentials out of startup logs ([#2457](https://github.com/cedricziel/signaldb/issues/2457)) ([3215101](https://github.com/cedricziel/signaldb/commit/321510171c765eb050eb41a58cae846918be4b0f))
* **config:** merge a tenant's schema block over the global [schema] ([#2086](https://github.com/cedricziel/signaldb/issues/2086)) ([0832345](https://github.com/cedricziel/signaldb/commit/0832345521808cf865d627580dc1a0621692adcc))
* **deps:** repair main after the DataFusion 56 / arrow 60 dependabot merges ([#2363](https://github.com/cedricziel/signaldb/issues/2363)) ([0f65fa9](https://github.com/cedricziel/signaldb/commit/0f65fa9dcafdb3a27a25d835e904363b4e925fcf))
* **discovery:** keep statistics coverage honest about what it bounds ([#2184](https://github.com/cedricziel/signaldb/issues/2184)) ([211cce5](https://github.com/cedricziel/signaldb/commit/211cce55e7d11d533d929f728b903004f605b03d))
* **flight:** keep writer routing stable across re-registration ([#2448](https://github.com/cedricziel/signaldb/issues/2448)) ([b92977e](https://github.com/cedricziel/signaldb/commit/b92977e1f1cde846f38df79cb357bac7797ca04c)), refs [#2414](https://github.com/cedricziel/signaldb/issues/2414)
* **monolith:** share the service catalog across registrations ([#2439](https://github.com/cedricziel/signaldb/issues/2439)) ([ba76d09](https://github.com/cedricziel/signaldb/commit/ba76d09ceee12888a5534be57925aaa5c430f490))
* **monolith:** supervise listeners and drain OTLP before writer shutdown ([#2463](https://github.com/cedricziel/signaldb/issues/2463)) ([132fb41](https://github.com/cedricziel/signaldb/commit/132fb41def4812f0daa8eb1f2c36e5bbc8ae43f0))
* **querier:** keep the correlate trailer compatible across adjacent releases ([#2051](https://github.com/cedricziel/signaldb/issues/2051)) ([706f25e](https://github.com/cedricziel/signaldb/commit/706f25ed1c9d01b5d08ea6b368ff31cd5fc199f7))
* **querier:** resolve label columns by their origin-key doc ([#2183](https://github.com/cedricziel/signaldb/issues/2183)) ([73768e9](https://github.com/cedricziel/signaldb/commit/73768e96e645b50157c04864dac913637f2d1068))
* **router:** read data for sample:true and flag partial discovery statistics ([#2176](https://github.com/cedricziel/signaldb/issues/2176)) ([ab5dcf7](https://github.com/cedricziel/signaldb/commit/ab5dcf78f47567a6e2a8f8a10dcf5dfd06cdfed5))
* **self-monitoring:** give span_error ERROR logs the error text as body ([#2089](https://github.com/cedricziel/signaldb/issues/2089)) ([eb84c7a](https://github.com/cedricziel/signaldb/commit/eb84c7a9a0f60537d2755bd13690ff300ff6844f)), refs [#1825](https://github.com/cedricziel/signaldb/issues/1825)
* shut down gracefully on SIGTERM ([#2503](https://github.com/cedricziel/signaldb/issues/2503)) ([d99e759](https://github.com/cedricziel/signaldb/commit/d99e75958a5165977dfd2b6f934fac18e55346ef))
* **tempo:** preserve colons in tag-value Flight tickets ([#2466](https://github.com/cedricziel/signaldb/issues/2466)) ([388d830](https://github.com/cedricziel/signaldb/commit/388d830a43afabfea0c1fcc6dc9a4a574790045d)), refs [#2420](https://github.com/cedricziel/signaldb/issues/2420)
* **type-authority:** expire cached signal scopes so registry edits reach ingest ([#2087](https://github.com/cedricziel/signaldb/issues/2087)) ([670277b](https://github.com/cedricziel/signaldb/commit/670277b61d83e82b81856d1f3b228bfee35b55e0))
* **wal:** keep entries pending across storage read failures ([#2434](https://github.com/cedricziel/signaldb/issues/2434)) ([b9b2a10](https://github.com/cedricziel/signaldb/commit/b9b2a10038e4902ea0040327943ca4d8136493e3))
* **wal:** keep partially processed segments intact during cleanup ([#2425](https://github.com/cedricziel/signaldb/issues/2425)) ([b983914](https://github.com/cedricziel/signaldb/commit/b98391476840e24139c5cb81ac2c922e70c36bab))
* **wal:** publish processed-entry checkpoints atomically ([#2436](https://github.com/cedricziel/signaldb/issues/2436)) ([65cc83c](https://github.com/cedricziel/signaldb/commit/65cc83c8f4a303893f0b070847908c28fa7bf406))
* **wal:** wait for durable completion across concurrent flushes ([#2423](https://github.com/cedricziel/signaldb/issues/2423)) ([f5312bd](https://github.com/cedricziel/signaldb/commit/f5312bd736aeae27f92812ea7ee958b123fda0a6))
* **writer:** deduplicate retries before WAL replay ([#2460](https://github.com/cedricziel/signaldb/issues/2460)) ([93a5bbc](https://github.com/cedricziel/signaldb/commit/93a5bbc96176ec57b8b69922559d5c73d5975fc8))


### Performance Improvements

* **acceptor:** send WAL IPC bytes to the writer without re-encoding ([#2192](https://github.com/cedricziel/signaldb/issues/2192)) ([be7e5ee](https://github.com/cedricziel/signaldb/commit/be7e5ee93f9f539ed86adf476e03fe044ee00768)), refs [#942](https://github.com/cedricziel/signaldb/issues/942)
* **common:** build Flight schemas once per process ([#2190](https://github.com/cedricziel/signaldb/issues/2190)) ([e84c7a4](https://github.com/cedricziel/signaldb/commit/e84c7a4b337b8a5c1132d6c4535c63e009e51feb)), refs [#942](https://github.com/cedricziel/signaldb/issues/942)
* **common:** stop gRPC-compressing Flight requests ([#2207](https://github.com/cedricziel/signaldb/issues/2207)) ([1ca77d8](https://github.com/cedricziel/signaldb/commit/1ca77d8209a98542dd9749d31980e2522261c8c0)), refs [#942](https://github.com/cedricziel/signaldb/issues/942)
* **compactor:** size the compaction scan batch from bytes per row ([#2181](https://github.com/cedricziel/signaldb/issues/2181)) ([96bf899](https://github.com/cedricziel/signaldb/commit/96bf8994075bd0c01a533b12114c835e03b8fbf5)), refs [#1358](https://github.com/cedricziel/signaldb/issues/1358)
* **querier:** prune sparse promoted attributes safely ([#2458](https://github.com/cedricziel/signaldb/issues/2458)) ([6365181](https://github.com/cedricziel/signaldb/commit/6365181b8b17bc56ce05a05143b78aa1ea09b5b7))
* **querier:** reuse resolved Iceberg tables for a short TTL ([#2162](https://github.com/cedricziel/signaldb/issues/2162)) ([a3ef245](https://github.com/cedricziel/signaldb/commit/a3ef245e5a9e4860367d0b832ec53bf68128c202))
* **querier:** stream do_get results instead of buffering them ([#2164](https://github.com/cedricziel/signaldb/issues/2164)) ([e3d3087](https://github.com/cedricziel/signaldb/commit/e3d308782ab637f57fd4ac9dc79588aa0cee9a04))
* **router:** decode querier results as they arrive ([#2165](https://github.com/cedricziel/signaldb/issues/2165)) ([60f55b7](https://github.com/cedricziel/signaldb/commit/60f55b7c05267a4f869b0d24c3ded8630fc92a0a)), refs [#938](https://github.com/cedricziel/signaldb/issues/938)


### Code Refactoring

* **common:** let ServiceBootstrap resolve the advertised address ([#2121](https://github.com/cedricziel/signaldb/issues/2121)) ([6bef83b](https://github.com/cedricziel/signaldb/commit/6bef83b68b873ea7407d0f92981665a2b4cb420e))
* **querier:** report correlate bounds as a structured Flight trailer ([#2050](https://github.com/cedricziel/signaldb/issues/2050)) ([d538baf](https://github.com/cedricziel/signaldb/commit/d538baf416f8710b922b3c275a65873edd4cdd86))


### Tests

* **core:** consolidate redundant checks and verify Grafana query limits ([#2404](https://github.com/cedricziel/signaldb/issues/2404)) ([96857a0](https://github.com/cedricziel/signaldb/commit/96857a01d7f65af119be798ad97ad7bc41326cd2))
* **integration:** run the backend matrix and enforce Rust coverage ([#2486](https://github.com/cedricziel/signaldb/issues/2486)) ([e292ce6](https://github.com/cedricziel/signaldb/commit/e292ce61c71903418cc00d63208f1ef59393668c))
* wait for the SQLite worker before reading DB spans ([#2509](https://github.com/cedricziel/signaldb/issues/2509)) ([a34e4c0](https://github.com/cedricziel/signaldb/commit/a34e4c0e0049e082c7ab53262a572c4246dcb663)), refs [#2507](https://github.com/cedricziel/signaldb/issues/2507)


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* **deps:** bump rsa from 0.9.10 to 0.10.0 ([#2369](https://github.com/cedricziel/signaldb/issues/2369)) ([aa8a3e2](https://github.com/cedricziel/signaldb/commit/aa8a3e2889da7ee7c36c66ccd471fb3099c7be0a))
* **deps:** bump sysinfo from 0.39.6 to 0.40.0 ([#2318](https://github.com/cedricziel/signaldb/issues/2318)) ([588819b](https://github.com/cedricziel/signaldb/commit/588819b6e3cb8098c3d7bafc32c40b9ccc904b9f))
* **deps:** clear cargo-audit advisories (zstd, arrow, pulldown-cmark, sqlx 0.9, quinn, rustix, rmcp) ([#2329](https://github.com/cedricziel/signaldb/issues/2329)) ([711ef27](https://github.com/cedricziel/signaldb/commit/711ef2772547b8e034b12f4a54701b18b07390ac))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>compactor: 0.5.0</summary>

## [0.5.0](https://github.com/cedricziel/signaldb/compare/compactor-v0.4.1...compactor-v0.5.0) (2026-12-22)


### Features

* **catalog:** materialize resource entity history on ingest ([#2482](https://github.com/cedricziel/signaldb/issues/2482)) ([c3f5900](https://github.com/cedricziel/signaldb/commit/c3f59000d3e9d688173b90b9d17162cc84a1e88f))
* **compactor:** backfill and compact trace ID postings by dataset ([#2478](https://github.com/cedricziel/signaldb/issues/2478)) ([1234631](https://github.com/cedricziel/signaldb/commit/12346310c3d4d698574a6e4e85c79d022a5bae3c))
* **compactor:** demote legacy labels after consecutive quiet rewrites ([#2467](https://github.com/cedricziel/signaldb/issues/2467)) ([7a39509](https://github.com/cedricziel/signaldb/commit/7a395095453c068cae894c4f1c24940bbd2be9d3))
* **compactor:** resolve promotion budgets per tenant and dataset ([#2464](https://github.com/cedricziel/signaldb/issues/2464)) ([3b87260](https://github.com/cedricziel/signaldb/commit/3b872606023c04aa05a8deaf98f0250d8df6201f))
* **router:** report the retention that applies to a query ([#2182](https://github.com/cedricziel/signaldb/issues/2182)) ([91ca14d](https://github.com/cedricziel/signaldb/commit/91ca14dfc6f4478155ef9095c1b84e4078a6da90))
* **storage:** dictionary-encode repeated resource snapshots in typed signal files ([#2485](https://github.com/cedricziel/signaldb/issues/2485)) ([8cb30c6](https://github.com/cedricziel/signaldb/commit/8cb30c653f00fbc7e334de2adcb78ff9153081a2))


### Bug Fixes

* **common:** clear attribute statistics when a table is recreated ([#2169](https://github.com/cedricziel/signaldb/issues/2169)) ([63e5286](https://github.com/cedricziel/signaldb/commit/63e5286c7d6c5b41b493d0bf98d10c1bed9a8738))
* **compactor:** advertise COMPACTOR_ADVERTISE_ADDR instead of the bind address ([#2107](https://github.com/cedricziel/signaldb/issues/2107)) ([2b8adb7](https://github.com/cedricziel/signaldb/commit/2b8adb7f23df02ee44a7d7f72dde53bcdd436254)), refs [#1844](https://github.com/cedricziel/signaldb/issues/1844)
* **compactor:** read SIGNALDB_* variables without a config file ([#2510](https://github.com/cedricziel/signaldb/issues/2510)) ([d5d68b8](https://github.com/cedricziel/signaldb/commit/d5d68b880d166098cfdba78ff64361134e6181b6))
* **deps:** repair main after the DataFusion 56 / arrow 60 dependabot merges ([#2363](https://github.com/cedricziel/signaldb/issues/2363)) ([0f65fa9](https://github.com/cedricziel/signaldb/commit/0f65fa9dcafdb3a27a25d835e904363b4e925fcf))
* **discovery:** keep statistics coverage honest about what it bounds ([#2184](https://github.com/cedricziel/signaldb/issues/2184)) ([211cce5](https://github.com/cedricziel/signaldb/commit/211cce55e7d11d533d929f728b903004f605b03d))
* **router:** read data for sample:true and flag partial discovery statistics ([#2176](https://github.com/cedricziel/signaldb/issues/2176)) ([ab5dcf7](https://github.com/cedricziel/signaldb/commit/ab5dcf78f47567a6e2a8f8a10dcf5dfd06cdfed5))
* shut down gracefully on SIGTERM ([#2503](https://github.com/cedricziel/signaldb/issues/2503)) ([d99e759](https://github.com/cedricziel/signaldb/commit/d99e75958a5165977dfd2b6f934fac18e55346ef))


### Performance Improvements

* **compactor:** size the compaction scan batch from bytes per row ([#2181](https://github.com/cedricziel/signaldb/issues/2181)) ([96bf899](https://github.com/cedricziel/signaldb/commit/96bf8994075bd0c01a533b12114c835e03b8fbf5)), refs [#1358](https://github.com/cedricziel/signaldb/issues/1358)
* **querier:** prune sparse promoted attributes safely ([#2458](https://github.com/cedricziel/signaldb/issues/2458)) ([6365181](https://github.com/cedricziel/signaldb/commit/6365181b8b17bc56ce05a05143b78aa1ea09b5b7))


### Code Refactoring

* **common:** let ServiceBootstrap resolve the advertised address ([#2121](https://github.com/cedricziel/signaldb/issues/2121)) ([6bef83b](https://github.com/cedricziel/signaldb/commit/6bef83b68b873ea7407d0f92981665a2b4cb420e))


### Tests

* **core:** consolidate redundant checks and verify Grafana query limits ([#2404](https://github.com/cedricziel/signaldb/issues/2404)) ([96857a0](https://github.com/cedricziel/signaldb/commit/96857a01d7f65af119be798ad97ad7bc41326cd2))
* **integration:** run the backend matrix and enforce Rust coverage ([#2486](https://github.com/cedricziel/signaldb/issues/2486)) ([e292ce6](https://github.com/cedricziel/signaldb/commit/e292ce61c71903418cc00d63208f1ef59393668c))
* **integration:** verify persisted retention and Flight responses ([#2405](https://github.com/cedricziel/signaldb/issues/2405)) ([d18db7e](https://github.com/cedricziel/signaldb/commit/d18db7e0edf4fef75e5fc63bf2e942a89f170825))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>querier: 0.5.0</summary>

## [0.5.0](https://github.com/cedricziel/signaldb/compare/querier-v0.4.1...querier-v0.5.0) (2026-12-22)


###   BREAKING CHANGES

* **traceql:** `Condition` has a new public `op` field, so code that constructs one must set it.
* **querier:** a standalone querier with no `memory_limit_mb` is now bounded (set 0 to opt out), and a tenant running more than 8 concurrent queries gets RESOURCE_EXHAUSTED unless `max_concurrent_queries_per_tenant` is raised (0 = unlimited).

### Features

* **cli:** use Query IR in the TUI and share panel state ([#2477](https://github.com/cedricziel/signaldb/issues/2477)) ([e9f1979](https://github.com/cedricziel/signaldb/commit/e9f1979aada2a7fc5bf27fcbaafe2930fc4b1014))
* **common:** source-aware attribute qualifier shared with the planner ([#2073](https://github.com/cedricziel/signaldb/issues/2073)) ([a0ec69f](https://github.com/cedricziel/signaldb/commit/a0ec69ff596d0033ce7064e9cedbb6dd8ef6790e))
* **logql:** report scan statistics in Loki query responses ([#2438](https://github.com/cedricziel/signaldb/issues/2438)) ([14028a9](https://github.com/cedricziel/signaldb/commit/14028a9b3918efa90e801f9c44bbce4b57f52772))
* **logql:** resolve underscore labels through dataset metadata ([#2461](https://github.com/cedricziel/signaldb/issues/2461)) ([9bb6207](https://github.com/cedricziel/signaldb/commit/9bb620787b409cdb1b92e4afeaa73c409402d0c5))
* **logql:** return instant vectors for metric queries ([#2427](https://github.com/cedricziel/signaldb/issues/2427)) ([15afb01](https://github.com/cedricziel/signaldb/commit/15afb0158bf61d0c181c29be636d22706d8a8b4b))
* **promql:** return timestamped string literals for instant queries ([#2424](https://github.com/cedricziel/signaldb/issues/2424)) ([8c82be4](https://github.com/cedricziel/signaldb/commit/8c82be45c17afd4e4f0640d016d7ae65f305de42))
* **pyroscope:** populate render timelines and profile metadata ([#2435](https://github.com/cedricziel/signaldb/issues/2435)) ([cd36dd1](https://github.com/cedricziel/signaldb/commit/cd36dd118b7d9ae07165ac4d6d2e06d08126245e))
* **querier:** add histogram_avg, histogram_stddev and histogram_stdvar ([#2187](https://github.com/cedricziel/signaldb/issues/2187)) ([626a417](https://github.com/cedricziel/signaldb/commit/626a41777f5393eb364a00b9fa211cd674f2eb09))
* **querier:** bound a Query IR page to a live-tail window ([#2146](https://github.com/cedricziel/signaldb/issues/2146)) ([10421b0](https://github.com/cedricziel/signaldb/commit/10421b0ec2a787b62f515ba61b8e193787e5940b))
* **querier:** bound memory and per-tenant concurrency by default ([#2161](https://github.com/cedricziel/signaldb/issues/2161)) ([93dc0d9](https://github.com/cedricziel/signaldb/commit/93dc0d9e60c84ddfc6fb876b09e40be4e7b305cc))
* **querier:** correlate to another signal with inner and left joins ([#2053](https://github.com/cedricziel/signaldb/issues/2053)) ([e25f6da](https://github.com/cedricziel/signaldb/commit/e25f6da0ad24aa0b8e35c54a3e13dbf3126b0e8c))
* **querier:** count match traces cut by the query range ([#2091](https://github.com/cedricziel/signaldb/issues/2091)) ([932817d](https://github.com/cedricziel/signaldb/commit/932817d7f0c657e006233b50d78ac4dc21fa9b3f))
* **querier:** cut a page off a sorted Query IR result ([#2138](https://github.com/cedricziel/signaldb/issues/2138)) ([3dfe244](https://github.com/cedricziel/signaldb/commit/3dfe24454916835dad0025181660e13b78096303))
* **querier:** execute a Query IR ticket's page ([#2139](https://github.com/cedricziel/signaldb/issues/2139)) ([32a3f27](https://github.com/cedricziel/signaldb/commit/32a3f271e3e737a26587f702a217d4c7b69ae323))
* **querier:** execute per_series on the IR histogram stages ([#2039](https://github.com/cedricziel/signaldb/issues/2039)) ([da055a7](https://github.com/cedricziel/signaldb/commit/da055a712a9413c65a44375b9a2a89864d2a9851))
* **querier:** execute the IR absent and over_time stages ([#2025](https://github.com/cedricziel/signaldb/issues/2025)) ([154ef0a](https://github.com/cedricziel/signaldb/commit/154ef0af783447c1a8d725e811494d53aa88d129))
* **querier:** execute the IR binop stage with a number operand ([#2026](https://github.com/cedricziel/signaldb/issues/2026)) ([30899f5](https://github.com/cedricziel/signaldb/commit/30899f54e71f889a10f067d17c4c51e51e0179ed))
* **querier:** execute the IR binop stage with a sub-document operand ([#2027](https://github.com/cedricziel/signaldb/issues/2027)) ([d74af7b](https://github.com/cedricziel/signaldb/commit/d74af7bd2eccdce2cab81dc610dfb04eff0bba28))
* **querier:** execute the IR histogram_fraction stage ([#2030](https://github.com/cedricziel/signaldb/issues/2030)) ([1e20520](https://github.com/cedricziel/signaldb/commit/1e205201efaf805380885ffc315eb8da104e66b7))
* **querier:** execute the IR labels stage over metric Series ([#2021](https://github.com/cedricziel/signaldb/issues/2021)) ([d866522](https://github.com/cedricziel/signaldb/commit/d86652211b4757176834381aedcc486ac0e59785))
* **querier:** execute the IR map and filter stages over metric Series ([#2022](https://github.com/cedricziel/signaldb/issues/2022)) ([6bf0b4e](https://github.com/cedricziel/signaldb/commit/6bf0b4edab8867de1206ead1f9b127b77145e811))
* **querier:** execute the IR reduce stage over metric Series ([#2024](https://github.com/cedricziel/signaldb/issues/2024)) ([4ee0463](https://github.com/cedricziel/signaldb/commit/4ee0463d2888d49e9635e725f2cdda79b249f4d9))
* **querier:** execute the IR sort stage over metric Series ([#2023](https://github.com/cedricziel/signaldb/issues/2023)) ([61bd207](https://github.com/cedricziel/signaldb/commit/61bd207af93016b215bdbb5a49c90d91ae213600))
* **querier:** fetch one row past a Query IR page and bound trace pages ([#2140](https://github.com/cedricziel/signaldb/issues/2140)) ([5152fa4](https://github.com/cedricziel/signaldb/commit/5152fa479d4ca715f0be0eb6144c4950180648c2))
* **querier:** IR histogram_quantile honours an instant-mode lookback ([#2016](https://github.com/cedricziel/signaldb/issues/2016)) ([a7f4e6e](https://github.com/cedricziel/signaldb/commit/a7f4e6e88dd1fd9e01e4e53ed1e485deb6823750))
* **querier:** merge explicit histograms with different bounds on their union ([#2014](https://github.com/cedricziel/signaldb/issues/2014)) ([06a4425](https://github.com/cedricziel/signaldb/commit/06a4425733859ebdc71bc323fd8baedd45a990fe))
* **querier:** prune covered hours for bare trace ID lookups ([#2480](https://github.com/cedricziel/signaldb/issues/2480)) ([1dc5c17](https://github.com/cedricziel/signaldb/commit/1dc5c17548aa348e68ccf13fc649b86a1423673a))
* **querier:** trace Parquet scan time and reads per partition ([#2462](https://github.com/cedricziel/signaldb/issues/2462)) ([e40bb90](https://github.com/cedricziel/signaldb/commit/e40bb90272b447dfd3c7d11348467434f59e88f4))
* **query-ir:** add document-level page and tail with their validation ([#2133](https://github.com/cedricziel/signaldb/issues/2133)) ([32732f4](https://github.com/cedricziel/signaldb/commit/32732f49d64d32e1e42929ee9836e2e2b4cd3ab3))
* **query-ir:** correlate to another signal with semi and anti joins (irVersion 11) ([#2052](https://github.com/cedricziel/signaldb/issues/2052)) ([ad0cd64](https://github.com/cedricziel/signaldb/commit/ad0cd644101af8f140dd7ae89fdc09f94dab9ca2))
* **query-ir:** differential flamegraph over a baseline window (irVersion 13) ([#2100](https://github.com/cedricziel/signaldb/issues/2100)) ([5e36ddb](https://github.com/cedricziel/signaldb/commit/5e36ddbea6b114c7c2077eca2ee28b9b0fa8089f))
* **query-ir:** fetch one trace by ID without a range ([#2473](https://github.com/cedricziel/signaldb/issues/2473)) ([eaeaee8](https://github.com/cedricziel/signaldb/commit/eaeaee8366f55544a133fe2f4f5e9fee52d298c0))
* **query-ir:** filter trace spans on their events and links ([#2062](https://github.com/cedricziel/signaldb/issues/2062)) ([db966c5](https://github.com/cedricziel/signaldb/commit/db966c593dc3cb1d0e244a579f81c781c19e5d78))
* **query-ir:** structural match stage over traces (irVersion 12) ([#2065](https://github.com/cedricziel/signaldb/issues/2065)) ([c34ee37](https://github.com/cedricziel/signaldb/commit/c34ee3789ae0b695f0e2a052e5af28adb1d2e284))
* **router:** list discovery fields with their canonical authority type ([#2075](https://github.com/cedricziel/signaldb/issues/2075)) ([621aa46](https://github.com/cedricziel/signaldb/commit/621aa4674399a628470b73810e033963288a3866))
* **router:** warn match_incomplete_trace from the query report trailer ([#2090](https://github.com/cedricziel/signaldb/issues/2090)) ([7ee6f46](https://github.com/cedricziel/signaldb/commit/7ee6f464d3512df3a2c4fddc06f90302c3c55b16))
* show span links in the Query IR, MCP get_trace and the trace view ([#2177](https://github.com/cedricziel/signaldb/issues/2177)) ([b873eab](https://github.com/cedricziel/signaldb/commit/b873eabee7f7e4e836a530a3fc75fe5261cafb49))
* **storage:** dictionary-encode repeated resource snapshots in typed signal files ([#2485](https://github.com/cedricziel/signaldb/issues/2485)) ([8cb30c6](https://github.com/cedricziel/signaldb/commit/8cb30c653f00fbc7e334de2adcb78ff9153081a2))
* **traceql:** support !=, =~ and !~ and surface search errors over MCP ([#2178](https://github.com/cedricziel/signaldb/issues/2178)) ([ce929f5](https://github.com/cedricziel/signaldb/commit/ce929f5f321e5d826e2ba43edc67d7e26de67659))


### Bug Fixes

* **compactor:** advertise COMPACTOR_ADVERTISE_ADDR instead of the bind address ([#2107](https://github.com/cedricziel/signaldb/issues/2107)) ([2b8adb7](https://github.com/cedricziel/signaldb/commit/2b8adb7f23df02ee44a7d7f72dde53bcdd436254)), refs [#1844](https://github.com/cedricziel/signaldb/issues/1844)
* correlate follow-ups from layer 9 (version error, target attribute demand) ([#2061](https://github.com/cedricziel/signaldb/issues/2061)) ([cf31200](https://github.com/cedricziel/signaldb/commit/cf3120059404ad3f6c00beb1321c06ce31648d4b))
* **deps:** repair main after the DataFusion 56 / arrow 60 dependabot merges ([#2363](https://github.com/cedricziel/signaldb/issues/2363)) ([0f65fa9](https://github.com/cedricziel/signaldb/commit/0f65fa9dcafdb3a27a25d835e904363b4e925fcf))
* **querier:** address metric Series review findings ([#2003](https://github.com/cedricziel/signaldb/issues/2003)) ([e8a13d1](https://github.com/cedricziel/signaldb/commit/e8a13d12226e7a63162a6e2539cd4b7ee7b9785d))
* **querier:** bound stepped metrics aggregates on the bare timestamp column ([#2129](https://github.com/cedricziel/signaldb/issues/2129)) ([596c5b3](https://github.com/cedricziel/signaldb/commit/596c5b322c3bd4af45da9fd4213250172c80eea3))
* **querier:** correlate target attribute demand and typed resolution on a missing target ([#2071](https://github.com/cedricziel/signaldb/issues/2071)) ([15e8cdc](https://github.com/cedricziel/signaldb/commit/15e8cdcd6cb83a3590809f61c24aabebf9ec1667))
* **querier:** count cut traces missing a span-set in match_incomplete_trace ([#2130](https://github.com/cedricziel/signaldb/issues/2130)) ([6ddc7a3](https://github.com/cedricziel/signaldb/commit/6ddc7a35491ff36c2a1f3ca21cf4cbe09626a5a8))
* **querier:** derive a series identity where series_id is missing ([#2015](https://github.com/cedricziel/signaldb/issues/2015)) ([5a578e4](https://github.com/cedricziel/signaldb/commit/5a578e42024b7d25d27bdfd598624a220584f992))
* **querier:** erase the DoGet body type to bound Send checking ([#2495](https://github.com/cedricziel/signaldb/issues/2495)) ([bf2542e](https://github.com/cedricziel/signaldb/commit/bf2542e67326dcfb5aa41c9972cab3afcc90b92e))
* **querier:** histogram statistics skip unreadable rows and read histograms only ([#2013](https://github.com/cedricziel/signaldb/issues/2013)) ([0233f48](https://github.com/cedricziel/signaldb/commit/0233f48b850c65ef6d7a290dc0b31c1e734e2388))
* **querier:** histogram_fraction parity with Prometheus ([#2038](https://github.com/cedricziel/signaldb/issues/2038)) ([8cd9ccb](https://github.com/cedricziel/signaldb/commit/8cd9ccbc5771212327a9992e4089841c95b68722))
* **querier:** honor PromQL matchers in metric metadata queries ([#2399](https://github.com/cedricziel/signaldb/issues/2399)) ([6aef0ac](https://github.com/cedricziel/signaldb/commit/6aef0aca706cc3815c81a6b913c4de5956f89b84))
* **querier:** keep any QuerierError raised inside execution ([#2064](https://github.com/cedricziel/signaldb/issues/2064)) ([bd6d43d](https://github.com/cedricziel/signaldb/commit/bd6d43d49084c18d701b92f371b2202292534b9c))
* **querier:** keep the correlate trailer compatible across adjacent releases ([#2051](https://github.com/cedricziel/signaldb/issues/2051)) ([706f25e](https://github.com/cedricziel/signaldb/commit/706f25ed1c9d01b5d08ea6b368ff31cd5fc199f7))
* **querier:** missing-table and subquery-instant fixes for IR Series ([#2032](https://github.com/cedricziel/signaldb/issues/2032)) ([926d644](https://github.com/cedricziel/signaldb/commit/926d644b59347021fa65b6605a4b78512fec8af1))
* **querier:** pointwise temporality and value-drop resets in range math ([#2012](https://github.com/cedricziel/signaldb/issues/2012)) ([b1775e5](https://github.com/cedricziel/signaldb/commit/b1775e566a0ffbe5bb75c172ed39cebda6d97e85))
* **querier:** prevent late table loads from reverting cached snapshots ([#2455](https://github.com/cedricziel/signaldb/issues/2455)) ([83a3ff6](https://github.com/cedricziel/signaldb/commit/83a3ff66a951a5866f110bef8aeef1a6d422ee71)), refs [#2415](https://github.com/cedricziel/signaldb/issues/2415)
* **querier:** Prometheus parity for quantile, absent, topk and the step limit ([#2035](https://github.com/cedricziel/signaldb/issues/2035)) ([0cdcf28](https://github.com/cedricziel/signaldb/commit/0cdcf28237122e6db38db5a392bce9c3ddb8668f))
* **querier:** PromQL histogram values on the step buckets, with @ and a 5m lookback ([#2017](https://github.com/cedricziel/signaldb/issues/2017)) ([11d1b58](https://github.com/cedricziel/signaldb/commit/11d1b58d116f578c6120910e2ee2c7856b5b416c))
* **querier:** read the partition hour a sample window opens in ([#2028](https://github.com/cedricziel/signaldb/issues/2028)) ([4691ad7](https://github.com/cedricziel/signaldb/commit/4691ad79db7795fa40dd6d30aa4ef0d2a7966489))
* **querier:** reject histogram_quantile over Summary metrics ([#2072](https://github.com/cedricziel/signaldb/issues/2072)) ([aa3cb05](https://github.com/cedricziel/signaldb/commit/aa3cb05087419b8a58e0160a3cf542f789be739e))
* **querier:** reject Series that collapse to one labelset ([#2033](https://github.com/cedricziel/signaldb/issues/2033)) ([1db9ca0](https://github.com/cedricziel/signaldb/commit/1db9ca0e771b4a1f9def2091737ef8c99877d850))
* **querier:** resolve each table once per query ([#2175](https://github.com/cedricziel/signaldb/issues/2175)) ([a2c24ee](https://github.com/cedricziel/signaldb/commit/a2c24eea5f6a5024afe0dde74079c878b11bd90d)), refs [#949](https://github.com/cedricziel/signaldb/issues/949)
* **querier:** resolve label columns by their origin-key doc ([#2183](https://github.com/cedricziel/signaldb/issues/2183)) ([73768e9](https://github.com/cedricziel/signaldb/commit/73768e96e645b50157c04864dac913637f2d1068))
* **querier:** return complete Prometheus metadata label sets ([#2400](https://github.com/cedricziel/signaldb/issues/2400)) ([13a0dea](https://github.com/cedricziel/signaldb/commit/13a0dea71c226bdd2d02427dc21c038d54ef953b))
* **querier:** run Series stages over a histogram_quantile ([#2034](https://github.com/cedricziel/signaldb/issues/2034)) ([f8badb4](https://github.com/cedricziel/signaldb/commit/f8badb4790055f1811e49244a4345ef3e7b1adab))
* **querier:** use full exponential buckets for quantiles ([#2395](https://github.com/cedricziel/signaldb/issues/2395)) ([0245331](https://github.com/cedricziel/signaldb/commit/0245331f71c6ac035be84b69276668a80d9281a3))
* **query-ir:** keep the newest flamegraph profiles and reject inverted windows ([#2098](https://github.com/cedricziel/signaldb/issues/2098)) ([dda9bad](https://github.com/cedricziel/signaldb/commit/dda9bad2c86140ee9be861ee0e4cd5f2788cf8a9))
* **query-ir:** resolve trace.id/span.id on traces and logs, name bad predicates over MCP ([#2206](https://github.com/cedricziel/signaldb/issues/2206)) ([b462073](https://github.com/cedricziel/signaldb/commit/b462073340a278c6ac5f4335afe4f18b5398ebce))
* **router:** honor repeated match[] selectors on Prometheus metadata endpoints ([#2396](https://github.com/cedricziel/signaldb/issues/2396)) ([8411f20](https://github.com/cedricziel/signaldb/commit/8411f20c25e5c6d664f523c91ff21119fc4ba3b9))
* **router:** read data for sample:true and flag partial discovery statistics ([#2176](https://github.com/cedricziel/signaldb/issues/2176)) ([ab5dcf7](https://github.com/cedricziel/signaldb/commit/ab5dcf78f47567a6e2a8f8a10dcf5dfd06cdfed5))
* shut down gracefully on SIGTERM ([#2503](https://github.com/cedricziel/signaldb/issues/2503)) ([d99e759](https://github.com/cedricziel/signaldb/commit/d99e75958a5165977dfd2b6f934fac18e55346ef))
* **tempo:** preserve colons in tag-value Flight tickets ([#2466](https://github.com/cedricziel/signaldb/issues/2466)) ([388d830](https://github.com/cedricziel/signaldb/commit/388d830a43afabfea0c1fcc6dc9a4a574790045d)), refs [#2420](https://github.com/cedricziel/signaldb/issues/2420)


### Performance Improvements

* **querier:** prune sparse promoted attributes safely ([#2458](https://github.com/cedricziel/signaldb/issues/2458)) ([6365181](https://github.com/cedricziel/signaldb/commit/6365181b8b17bc56ce05a05143b78aa1ea09b5b7))
* **querier:** reuse resolved Iceberg tables for a short TTL ([#2162](https://github.com/cedricziel/signaldb/issues/2162)) ([a3ef245](https://github.com/cedricziel/signaldb/commit/a3ef245e5a9e4860367d0b832ec53bf68128c202))
* **querier:** reverse ordered scan tails for descending timestamp limits ([#2468](https://github.com/cedricziel/signaldb/issues/2468)) ([8887349](https://github.com/cedricziel/signaldb/commit/88873498a0e271e41ffc5aa5282c207c79b9ba62))
* **querier:** stream do_get results instead of buffering them ([#2164](https://github.com/cedricziel/signaldb/issues/2164)) ([e3d3087](https://github.com/cedricziel/signaldb/commit/e3d308782ab637f57fd4ac9dc79588aa0cee9a04))


### Documentation

* describe PromQL execution through the Query IR ([#2042](https://github.com/cedricziel/signaldb/issues/2042)) ([3375b34](https://github.com/cedricziel/signaldb/commit/3375b344ff68b1c6f1b546bf36f7de00dd508357))
* **openspec:** explore materialized ancestry for structural matching (for review) ([#2092](https://github.com/cedricziel/signaldb/issues/2092)) ([282a19c](https://github.com/cedricziel/signaldb/commit/282a19c6a7414328b0de982e930991002bfc6f56))


### Code Refactoring

* **common:** let ServiceBootstrap resolve the advertised address ([#2121](https://github.com/cedricziel/signaldb/issues/2121)) ([6bef83b](https://github.com/cedricziel/signaldb/commit/6bef83b68b873ea7407d0f92981665a2b4cb420e))
* **querier:** drop the legacy PromQL evaluator ([#2044](https://github.com/cedricziel/signaldb/issues/2044)) ([7b0c7fb](https://github.com/cedricziel/signaldb/commit/7b0c7fbde50d51c352c03e08be30cb3e55c74cc4))
* **querier:** report correlate bounds as a structured Flight trailer ([#2050](https://github.com/cedricziel/signaldb/issues/2050)) ([d538baf](https://github.com/cedricziel/signaldb/commit/d538baf416f8710b922b3c275a65873edd4cdd86))
* **querier:** serve metric metadata from MetricMetadataService ([#2043](https://github.com/cedricziel/signaldb/issues/2043)) ([98111fb](https://github.com/cedricziel/signaldb/commit/98111fb8674db6e24cd719e0bb3cd235ac54d3a2))


### Tests

* **core:** consolidate redundant checks and verify Grafana query limits ([#2404](https://github.com/cedricziel/signaldb/issues/2404)) ([96857a0](https://github.com/cedricziel/signaldb/commit/96857a01d7f65af119be798ad97ad7bc41326cd2))
* **querier:** discriminating hive regression fixtures ([#2018](https://github.com/cedricziel/signaldb/issues/2018)) ([799940b](https://github.com/cedricziel/signaldb/commit/799940bfd84421a892a73bac32d91e2c4ae9824b))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>router: 0.5.0</summary>

## [0.5.0](https://github.com/cedricziel/signaldb/compare/router-v0.4.1...router-v0.5.0) (2026-12-22)


###   BREAKING CHANGES

* **traceql:** `Condition` has a new public `op` field, so code that constructs one must set it.

### Features

* **auth:** delegate management of named datasets within a tenant ([#2472](https://github.com/cedricziel/signaldb/issues/2472)) ([4a372f1](https://github.com/cedricziel/signaldb/commit/4a372f14cfccb814c722cf34143c9756cd24f0d5))
* **auth:** optionally apply allowed_email_domains to OIDC account linking ([#2403](https://github.com/cedricziel/signaldb/issues/2403)) ([ca2aa98](https://github.com/cedricziel/signaldb/commit/ca2aa989ca6a784c8c19032d128853a3b0fe5fda))
* **catalog:** materialize resource entity history on ingest ([#2482](https://github.com/cedricziel/signaldb/issues/2482)) ([c3f5900](https://github.com/cedricziel/signaldb/commit/c3f59000d3e9d688173b90b9d17162cc84a1e88f))
* **catalog:** record how each UI session was created ([#2382](https://github.com/cedricziel/signaldb/issues/2382)) ([37c6db3](https://github.com/cedricziel/signaldb/commit/37c6db30896408708e5a9e8bc2ce9a2dae69b441))
* **catalog:** record the OIDC sid and subject on SSO sessions ([#2451](https://github.com/cedricziel/signaldb/issues/2451)) ([c92a52c](https://github.com/cedricziel/signaldb/commit/c92a52c85ad30f822ab0adb05ab8675bddf5f1a1))
* **catalog:** resolve retained resource digests to entity history ([#2487](https://github.com/cedricziel/signaldb/issues/2487)) ([a80ba97](https://github.com/cedricziel/signaldb/commit/a80ba978838b7b37086909d042598a94658aa84d))
* **common:** merge discovery fields with the type authority's canonical types ([#2074](https://github.com/cedricziel/signaldb/issues/2074)) ([36b7266](https://github.com/cedricziel/signaldb/commit/36b7266ec9442a10aaec8b7eb45d654b6cb27ec7))
* **config:** accept a list of OIDC providers ([#2429](https://github.com/cedricziel/signaldb/issues/2429)) ([f45edab](https://github.com/cedricziel/signaldb/commit/f45edab93281eaa9d6fbef1cb72cc8c64ac2c38c))
* **logql:** report scan statistics in Loki query responses ([#2438](https://github.com/cedricziel/signaldb/issues/2438)) ([14028a9](https://github.com/cedricziel/signaldb/commit/14028a9b3918efa90e801f9c44bbce4b57f52772))
* **logql:** resolve underscore labels through dataset metadata ([#2461](https://github.com/cedricziel/signaldb/issues/2461)) ([9bb6207](https://github.com/cedricziel/signaldb/commit/9bb620787b409cdb1b92e4afeaa73c409402d0c5))
* **logql:** return instant vectors for metric queries ([#2427](https://github.com/cedricziel/signaldb/issues/2427)) ([15afb01](https://github.com/cedricziel/signaldb/commit/15afb0158bf61d0c181c29be636d22706d8a8b4b))
* **promql:** return timestamped string literals for instant queries ([#2424](https://github.com/cedricziel/signaldb/issues/2424)) ([8c82be4](https://github.com/cedricziel/signaldb/commit/8c82be45c17afd4e4f0640d016d7ae65f305de42))
* **pyroscope:** populate render timelines and profile metadata ([#2435](https://github.com/cedricziel/signaldb/issues/2435)) ([cd36dd1](https://github.com/cedricziel/signaldb/commit/cd36dd118b7d9ae07165ac4d6d2e06d08126245e))
* **querier:** add histogram_avg, histogram_stddev and histogram_stdvar ([#2187](https://github.com/cedricziel/signaldb/issues/2187)) ([626a417](https://github.com/cedricziel/signaldb/commit/626a41777f5393eb364a00b9fa211cd674f2eb09))
* **querier:** bound a Query IR page to a live-tail window ([#2146](https://github.com/cedricziel/signaldb/issues/2146)) ([10421b0](https://github.com/cedricziel/signaldb/commit/10421b0ec2a787b62f515ba61b8e193787e5940b))
* **query-ir:** add document-level page and tail with their validation ([#2133](https://github.com/cedricziel/signaldb/issues/2133)) ([32732f4](https://github.com/cedricziel/signaldb/commit/32732f49d64d32e1e42929ee9836e2e2b4cd3ab3))
* **query-ir:** correlate to another signal with semi and anti joins (irVersion 11) ([#2052](https://github.com/cedricziel/signaldb/issues/2052)) ([ad0cd64](https://github.com/cedricziel/signaldb/commit/ad0cd644101af8f140dd7ae89fdc09f94dab9ca2))
* **query-ir:** differential flamegraph over a baseline window (irVersion 13) ([#2100](https://github.com/cedricziel/signaldb/issues/2100)) ([5e36ddb](https://github.com/cedricziel/signaldb/commit/5e36ddbea6b114c7c2077eca2ee28b9b0fa8089f))
* **query-ir:** fetch one trace by ID without a range ([#2473](https://github.com/cedricziel/signaldb/issues/2473)) ([eaeaee8](https://github.com/cedricziel/signaldb/commit/eaeaee8366f55544a133fe2f4f5e9fee52d298c0))
* **query-ir:** trace result envelope (irVersion 12) ([#2063](https://github.com/cedricziel/signaldb/issues/2063)) ([934b6bc](https://github.com/cedricziel/signaldb/commit/934b6bccf5d5fdb12595c07191804091664ae145))
* **router:** accept OIDC back-channel logout tokens ([#2452](https://github.com/cedricziel/signaldb/issues/2452)) ([83430bb](https://github.com/cedricziel/signaldb/commit/83430bb93c8cc71e7afb75711466e8d471d165ff))
* **router:** end the provider session on SSO sign-out ([#2383](https://github.com/cedricziel/signaldb/issues/2383)) ([493938c](https://github.com/cedricziel/signaldb/commit/493938c563da4d481259942358ad6e7a1be84787))
* **router:** list discovery fields with their canonical authority type ([#2075](https://github.com/cedricziel/signaldb/issues/2075)) ([621aa46](https://github.com/cedricziel/signaldb/commit/621aa4674399a628470b73810e033963288a3866))
* **router:** live-tail Query IR rows and trace results (IR v15) ([#2148](https://github.com/cedricziel/signaldb/issues/2148)) ([57ac3c7](https://github.com/cedricziel/signaldb/commit/57ac3c74646037f2198b86f787da3b7a161d6ffd))
* **router:** paginate Query IR rows and trace results (IR v14) ([#2142](https://github.com/cedricziel/signaldb/issues/2142)) ([67023cc](https://github.com/cedricziel/signaldb/commit/67023cc0f71ab345f23d6278f9a917ee3d349941))
* **router:** plan a Query IR live-tail call from its cursor ([#2147](https://github.com/cedricziel/signaldb/issues/2147)) ([52a4eb9](https://github.com/cedricziel/signaldb/commit/52a4eb95c72a27aaa687a9c87822fcc4247a513b))
* **router:** plan a Query IR page from its cursor ([#2141](https://github.com/cedricziel/signaldb/issues/2141)) ([0b4a30b](https://github.com/cedricziel/signaldb/commit/0b4a30bda720145847e27294b582b5ee769ea4ee))
* **router:** publish the Query IR stage grammar as typed OpenAPI schemas ([#2088](https://github.com/cedricziel/signaldb/issues/2088)) ([55e79d8](https://github.com/cedricziel/signaldb/commit/55e79d8fdcb6b5703d1d66801477ae7c714ce6e3))
* **router:** publish UI login/logout and the full whoami response in OpenAPI ([#2110](https://github.com/cedricziel/signaldb/issues/2110)) ([664c8fe](https://github.com/cedricziel/signaldb/commit/664c8fe52a51505ef5fc46a63293e1e35a1a1913))
* **router:** read missing OIDC claims from the userinfo endpoint ([#2379](https://github.com/cedricziel/signaldb/issues/2379)) ([152c5fa](https://github.com/cedricziel/signaldb/commit/152c5fa3039f88ad5cbe3faef6a8c62d8c9dddf1))
* **router:** report the oldest data a query's source holds ([#2191](https://github.com/cedricziel/signaldb/issues/2191)) ([7911eb5](https://github.com/cedricziel/signaldb/commit/7911eb512868a40075187e47fdce0303cf1507a0))
* **router:** report the retention that applies to a query ([#2182](https://github.com/cedricziel/signaldb/issues/2182)) ([91ca14d](https://github.com/cedricziel/signaldb/commit/91ca14dfc6f4478155ef9095c1b84e4078a6da90))
* **router:** run the Prometheus query endpoints on the Query IR ([#2040](https://github.com/cedricziel/signaldb/issues/2040)) ([aa66d18](https://github.com/cedricziel/signaldb/commit/aa66d1825b7165312114ec4e111e512e684f5e73))
* **router:** send OIDC prompt, max_age and acr_values ([#2380](https://github.com/cedricziel/signaldb/issues/2380)) ([e952d75](https://github.com/cedricziel/signaldb/commit/e952d7573764c5edf661ace81a1c04064250f546))
* **router:** serve each OIDC provider on its own paths ([#2430](https://github.com/cedricziel/signaldb/issues/2430)) ([5b171da](https://github.com/cedricziel/signaldb/commit/5b171da57c3f290a2442c78619a9facaa68af51c))
* **router:** sign SSO sessions out at the provider that created them ([#2431](https://github.com/cedricziel/signaldb/issues/2431)) ([7f51f77](https://github.com/cedricziel/signaldb/commit/7f51f776a05e865376f46d2e2e02dd15ae4e7d7f))
* **router:** symbolicate browser exceptions with tenant source maps ([#2471](https://github.com/cedricziel/signaldb/issues/2471)) ([0c2c5b6](https://github.com/cedricziel/signaldb/commit/0c2c5b619fc80b6c48aefa13db403c4a68a23ee3))
* **router:** type the Query IR request pipeline as IrStage ([#2095](https://github.com/cedricziel/signaldb/issues/2095)) ([414ed92](https://github.com/cedricziel/signaldb/commit/414ed92b136367e2650b1c8de8f0cd12250cce5b))
* **router:** warn match_incomplete_trace from the query report trailer ([#2090](https://github.com/cedricziel/signaldb/issues/2090)) ([7ee6f46](https://github.com/cedricziel/signaldb/commit/7ee6f464d3512df3a2c4fddc06f90302c3c55b16))
* **tempo:** evaluate TraceQL metrics over stored spans ([#2447](https://github.com/cedricziel/signaldb/issues/2447)) ([8817edc](https://github.com/cedricziel/signaldb/commit/8817edc049c9229d60cdd0ffa1b4d28e6a491b47))
* **traceql:** support !=, =~ and !~ and surface search errors over MCP ([#2178](https://github.com/cedricziel/signaldb/issues/2178)) ([ce929f5](https://github.com/cedricziel/signaldb/commit/ce929f5f321e5d826e2ba43edc67d7e26de67659))
* **ui:** show one SSO button per OIDC provider ([#2432](https://github.com/cedricziel/signaldb/issues/2432)) ([d647f53](https://github.com/cedricziel/signaldb/commit/d647f538117f140b08814f0de0727647162a19f5))


### Bug Fixes

* **config:** merge a tenant's schema block over the global [schema] ([#2086](https://github.com/cedricziel/signaldb/issues/2086)) ([0832345](https://github.com/cedricziel/signaldb/commit/0832345521808cf865d627580dc1a0621692adcc))
* **deps:** repair main after the DataFusion 56 / arrow 60 dependabot merges ([#2363](https://github.com/cedricziel/signaldb/issues/2363)) ([0f65fa9](https://github.com/cedricziel/signaldb/commit/0f65fa9dcafdb3a27a25d835e904363b4e925fcf))
* **discovery:** keep statistics coverage honest about what it bounds ([#2184](https://github.com/cedricziel/signaldb/issues/2184)) ([211cce5](https://github.com/cedricziel/signaldb/commit/211cce55e7d11d533d929f728b903004f605b03d))
* **flight:** keep writer routing stable across re-registration ([#2448](https://github.com/cedricziel/signaldb/issues/2448)) ([b92977e](https://github.com/cedricziel/signaldb/commit/b92977e1f1cde846f38df79cb357bac7797ca04c)), refs [#2414](https://github.com/cedricziel/signaldb/issues/2414)
* **querier:** address metric Series review findings ([#2003](https://github.com/cedricziel/signaldb/issues/2003)) ([e8a13d1](https://github.com/cedricziel/signaldb/commit/e8a13d12226e7a63162a6e2539cd4b7ee7b9785d))
* **querier:** keep the correlate trailer compatible across adjacent releases ([#2051](https://github.com/cedricziel/signaldb/issues/2051)) ([706f25e](https://github.com/cedricziel/signaldb/commit/706f25ed1c9d01b5d08ea6b368ff31cd5fc199f7))
* **query-ir:** keep the newest flamegraph profiles and reject inverted windows ([#2098](https://github.com/cedricziel/signaldb/issues/2098)) ([dda9bad](https://github.com/cedricziel/signaldb/commit/dda9bad2c86140ee9be861ee0e4cd5f2788cf8a9))
* **router:** accept the ID-token signing algorithms the IdP advertises ([#2378](https://github.com/cedricziel/signaldb/issues/2378)) ([f04ae76](https://github.com/cedricziel/signaldb/commit/f04ae76b9548de23e845d177a6d9cf21dd91228f))
* **router:** connect standalone queries to discovered Flight services ([#2493](https://github.com/cedricziel/signaldb/issues/2493)) ([4410c5a](https://github.com/cedricziel/signaldb/commit/4410c5a45b6438c5aa867a630198740c22058a65))
* **router:** drop trace indexes on dataset and tenant deletion ([#2481](https://github.com/cedricziel/signaldb/issues/2481)) ([0e2e376](https://github.com/cedricziel/signaldb/commit/0e2e3762b86fe32e85b52752d0ab1cebf4c1b039))
* **router:** harden the Prometheus query endpoints on the IR ([#2041](https://github.com/cedricziel/signaldb/issues/2041)) ([22a3369](https://github.com/cedricziel/signaldb/commit/22a33699346ac63517f0ef5b7f18a4980b9dd444))
* **router:** honor repeated match[] selectors on Prometheus metadata endpoints ([#2396](https://github.com/cedricziel/signaldb/issues/2396)) ([8411f20](https://github.com/cedricziel/signaldb/commit/8411f20c25e5c6d664f523c91ff21119fc4ba3b9))
* **router:** keep OIDC-mapped memberships when the group claim is absent ([#2387](https://github.com/cedricziel/signaldb/issues/2387)) ([0cc152d](https://github.com/cedricziel/signaldb/commit/0cc152d5844ad8253aa1259622c558bd723fae32))
* **router:** pin upstream OpenID Connect to remove vulnerable rsa 0.9 ([#2393](https://github.com/cedricziel/signaldb/issues/2393)) ([d4ded0a](https://github.com/cedricziel/signaldb/commit/d4ded0aea957db07305754d24c96eba65142225e))
* **router:** preserve PromQL lookback boundaries after WAL replay ([#2397](https://github.com/cedricziel/signaldb/issues/2397)) ([ba6c296](https://github.com/cedricziel/signaldb/commit/ba6c2967d6fb71a2cf4f75b2d432237809aaab75))
* **router:** read data for sample:true and flag partial discovery statistics ([#2176](https://github.com/cedricziel/signaldb/issues/2176)) ([ab5dcf7](https://github.com/cedricziel/signaldb/commit/ab5dcf78f47567a6e2a8f8a10dcf5dfd06cdfed5))
* **router:** update group-claim tests to the new mount_discovery signature ([#2392](https://github.com/cedricziel/signaldb/issues/2392)) ([0fff360](https://github.com/cedricziel/signaldb/commit/0fff360d39b38c8b05026b131de7dc00d5394763))
* **router:** validate Prometheus metadata time windows ([#2398](https://github.com/cedricziel/signaldb/issues/2398)) ([d3b77d0](https://github.com/cedricziel/signaldb/commit/d3b77d07634ac7c3650fea1e90f581e640ae6d10))
* shut down gracefully on SIGTERM ([#2503](https://github.com/cedricziel/signaldb/issues/2503)) ([d99e759](https://github.com/cedricziel/signaldb/commit/d99e75958a5165977dfd2b6f934fac18e55346ef))
* **tempo:** preserve colons in tag-value Flight tickets ([#2466](https://github.com/cedricziel/signaldb/issues/2466)) ([388d830](https://github.com/cedricziel/signaldb/commit/388d830a43afabfea0c1fcc6dc9a4a574790045d)), refs [#2420](https://github.com/cedricziel/signaldb/issues/2420)


### Performance Improvements

* **acceptor:** send WAL IPC bytes to the writer without re-encoding ([#2192](https://github.com/cedricziel/signaldb/issues/2192)) ([be7e5ee](https://github.com/cedricziel/signaldb/commit/be7e5ee93f9f539ed86adf476e03fe044ee00768)), refs [#942](https://github.com/cedricziel/signaldb/issues/942)
* **router:** decode querier results as they arrive ([#2165](https://github.com/cedricziel/signaldb/issues/2165)) ([60f55b7](https://github.com/cedricziel/signaldb/commit/60f55b7c05267a4f869b0d24c3ded8630fc92a0a)), refs [#938](https://github.com/cedricziel/signaldb/issues/938)


### Documentation

* describe PromQL execution through the Query IR ([#2042](https://github.com/cedricziel/signaldb/issues/2042)) ([3375b34](https://github.com/cedricziel/signaldb/commit/3375b344ff68b1c6f1b546bf36f7de00dd508357))


### Code Refactoring

* **common:** let ServiceBootstrap resolve the advertised address ([#2121](https://github.com/cedricziel/signaldb/issues/2121)) ([6bef83b](https://github.com/cedricziel/signaldb/commit/6bef83b68b873ea7407d0f92981665a2b4cb420e))
* **querier:** report correlate bounds as a structured Flight trailer ([#2050](https://github.com/cedricziel/signaldb/issues/2050)) ([d538baf](https://github.com/cedricziel/signaldb/commit/d538baf416f8710b922b3c275a65873edd4cdd86))
* **router:** share query execution and session authorization lookups ([#2476](https://github.com/cedricziel/signaldb/issues/2476)) ([26c1315](https://github.com/cedricziel/signaldb/commit/26c1315b39f7819af24b0d5759ed48b689d884fa))


### Tests

* **integration:** verify persisted retention and Flight responses ([#2405](https://github.com/cedricziel/signaldb/issues/2405)) ([d18db7e](https://github.com/cedricziel/signaldb/commit/d18db7e0edf4fef75e5fc63bf2e942a89f170825))


### Build System

* **deps:** bump jsonwebtoken from 11.1.0 to 12.0.0 ([#2496](https://github.com/cedricziel/signaldb/issues/2496)) ([84921ce](https://github.com/cedricziel/signaldb/commit/84921ce73973844e98ecd81da13554cd6c9200c3))
* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* **deps:** bump rsa from 0.9.10 to 0.10.0 ([#2369](https://github.com/cedricziel/signaldb/issues/2369)) ([aa8a3e2](https://github.com/cedricziel/signaldb/commit/aa8a3e2889da7ee7c36c66ccd471fb3099c7be0a))
* **deps:** upgrade utoipa to 6 ([#2289](https://github.com/cedricziel/signaldb/issues/2289)) ([a464b6a](https://github.com/cedricziel/signaldb/commit/a464b6af6b2869d30b7d25518505760d0e89c792))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>signaldb-bin: 0.5.0</summary>

## [0.5.0](https://github.com/cedricziel/signaldb/compare/signaldb-bin-v0.4.1...signaldb-bin-v0.5.0) (2026-12-22)


###   BREAKING CHANGES

* **common:** the acceptor, router, writer, querier and compactor no longer start as standalone services when [storage].dsn is unset or uses memory://, or when a dataset override uses memory://. Set the same SIGNALDB_STORAGE_DSN on all of them before upgrading.
* **querier:** a standalone querier with no `memory_limit_mb` is now bounded (set 0 to opt out), and a tenant running more than 8 concurrent queries gets RESOURCE_EXHAUSTED unless `max_concurrent_queries_per_tenant` is raised (0 = unlimited).

### Features

* **acceptor:** cap attributes per record at ingest ([#2185](https://github.com/cedricziel/signaldb/issues/2185)) ([56cc1f0](https://github.com/cedricziel/signaldb/commit/56cc1f0cad0aef215eb54639f187f55cd8055af5)), refs [#821](https://github.com/cedricziel/signaldb/issues/821)
* **querier:** bound memory and per-tenant concurrency by default ([#2161](https://github.com/cedricziel/signaldb/issues/2161)) ([93dc0d9](https://github.com/cedricziel/signaldb/commit/93dc0d9e60c84ddfc6fb876b09e40be4e7b305cc))
* **router:** paginate Query IR rows and trace results (IR v14) ([#2142](https://github.com/cedricziel/signaldb/issues/2142)) ([67023cc](https://github.com/cedricziel/signaldb/commit/67023cc0f71ab345f23d6278f9a917ee3d349941))


### Bug Fixes

* **common:** refuse in-memory object storage in standalone services ([#2502](https://github.com/cedricziel/signaldb/issues/2502)) ([162fe9b](https://github.com/cedricziel/signaldb/commit/162fe9b042d9677e6f1b9cb90fc7105795f74a3b)), refs [#2499](https://github.com/cedricziel/signaldb/issues/2499)
* **compactor:** read SIGNALDB_* variables without a config file ([#2510](https://github.com/cedricziel/signaldb/issues/2510)) ([d5d68b8](https://github.com/cedricziel/signaldb/commit/d5d68b880d166098cfdba78ff64361134e6181b6))
* **config:** keep connection credentials out of startup logs ([#2457](https://github.com/cedricziel/signaldb/issues/2457)) ([3215101](https://github.com/cedricziel/signaldb/commit/321510171c765eb050eb41a58cae846918be4b0f))
* **flight:** keep writer routing stable across re-registration ([#2448](https://github.com/cedricziel/signaldb/issues/2448)) ([b92977e](https://github.com/cedricziel/signaldb/commit/b92977e1f1cde846f38df79cb357bac7797ca04c)), refs [#2414](https://github.com/cedricziel/signaldb/issues/2414)
* **monolith:** share the service catalog across registrations ([#2439](https://github.com/cedricziel/signaldb/issues/2439)) ([ba76d09](https://github.com/cedricziel/signaldb/commit/ba76d09ceee12888a5534be57925aaa5c430f490))
* **monolith:** supervise listeners and drain OTLP before writer shutdown ([#2463](https://github.com/cedricziel/signaldb/issues/2463)) ([132fb41](https://github.com/cedricziel/signaldb/commit/132fb41def4812f0daa8eb1f2c36e5bbc8ae43f0))
* **router:** connect standalone queries to discovered Flight services ([#2493](https://github.com/cedricziel/signaldb/issues/2493)) ([4410c5a](https://github.com/cedricziel/signaldb/commit/4410c5a45b6438c5aa867a630198740c22058a65))
* shut down gracefully on SIGTERM ([#2503](https://github.com/cedricziel/signaldb/issues/2503)) ([d99e759](https://github.com/cedricziel/signaldb/commit/d99e75958a5165977dfd2b6f934fac18e55346ef))
* **signaldb-bin:** honour the *_ADVERTISE_ADDR overrides in the monolith ([#2109](https://github.com/cedricziel/signaldb/issues/2109)) ([de5de92](https://github.com/cedricziel/signaldb/commit/de5de922ee7ae88d5ee82f9fded3dac0caf38976)), refs [#1843](https://github.com/cedricziel/signaldb/issues/1843)


### Code Refactoring

* **common:** let ServiceBootstrap resolve the advertised address ([#2121](https://github.com/cedricziel/signaldb/issues/2121)) ([6bef83b](https://github.com/cedricziel/signaldb/commit/6bef83b68b873ea7407d0f92981665a2b4cb420e))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>signaldb-cli: 0.5.0</summary>

## [0.5.0](https://github.com/cedricziel/signaldb/compare/signaldb-cli-v0.4.1...signaldb-cli-v0.5.0) (2026-12-22)


###   BREAKING CHANGES

* **mcp-server:** discover_attributes and discover_metrics return the Query IR metadata envelope (logical dotted names, levels, cost) instead of a Tempo tag list, a Loki/Prometheus {status,data} array, or Pyroscope {names}. scope narrows by attribute level rather than routing to the Tempo v2 endpoints, and tag values need a declared set, a statistics sketch, or sample: true.
* **signaldb-cli:** discover attributes and discover metrics print the Query IR metadata envelope (logical dotted names, levels, cost) instead of a Tempo tag list, a Loki/Prometheus {status,data} array, or the PromQL __name__ values. --scope narrows by attribute level rather than routing to the Tempo v2 endpoints, and tag values need a declared set, a statistics sketch, or --sample.

### Features

* **auth:** delegate management of named datasets within a tenant ([#2472](https://github.com/cedricziel/signaldb/issues/2472)) ([4a372f1](https://github.com/cedricziel/signaldb/commit/4a372f14cfccb814c722cf34143c9756cd24f0d5))
* **cli,mcp:** follow a Query IR live tail through the IR endpoint ([#2150](https://github.com/cedricziel/signaldb/issues/2150)) ([1219d9d](https://github.com/cedricziel/signaldb/commit/1219d9d971107f485ffb7a4737bda901eceaedc0))
* **cli,mcp:** page Query IR results through the IR endpoint ([#2144](https://github.com/cedricziel/signaldb/issues/2144)) ([9fc147d](https://github.com/cedricziel/signaldb/commit/9fc147d416a5329a31040af566424f40db3e5f6c))
* **cli:** use Query IR in the TUI and share panel state ([#2477](https://github.com/cedricziel/signaldb/issues/2477)) ([e9f1979](https://github.com/cedricziel/signaldb/commit/e9f1979aada2a7fc5bf27fcbaafe2930fc4b1014))
* **mcp-server:** discover attributes and metrics through the Query IR ([#2077](https://github.com/cedricziel/signaldb/issues/2077)) ([37d58ea](https://github.com/cedricziel/signaldb/commit/37d58eac6e5ac2b3766b324e494f0c4901812a5a))
* **query-ir:** differential flamegraph over a baseline window (irVersion 13) ([#2100](https://github.com/cedricziel/signaldb/issues/2100)) ([5e36ddb](https://github.com/cedricziel/signaldb/commit/5e36ddbea6b114c7c2077eca2ee28b9b0fa8089f))
* **query-ir:** fetch one trace by ID without a range ([#2473](https://github.com/cedricziel/signaldb/issues/2473)) ([eaeaee8](https://github.com/cedricziel/signaldb/commit/eaeaee8366f55544a133fe2f4f5e9fee52d298c0))
* **query-ir:** trace result envelope (irVersion 12) ([#2063](https://github.com/cedricziel/signaldb/issues/2063)) ([934b6bc](https://github.com/cedricziel/signaldb/commit/934b6bccf5d5fdb12595c07191804091664ae145))
* **router:** live-tail Query IR rows and trace results (IR v15) ([#2148](https://github.com/cedricziel/signaldb/issues/2148)) ([57ac3c7](https://github.com/cedricziel/signaldb/commit/57ac3c74646037f2198b86f787da3b7a161d6ffd))
* **router:** paginate Query IR rows and trace results (IR v14) ([#2142](https://github.com/cedricziel/signaldb/issues/2142)) ([67023cc](https://github.com/cedricziel/signaldb/commit/67023cc0f71ab345f23d6278f9a917ee3d349941))
* **router:** report the oldest data a query's source holds ([#2191](https://github.com/cedricziel/signaldb/issues/2191)) ([7911eb5](https://github.com/cedricziel/signaldb/commit/7911eb512868a40075187e47fdce0303cf1507a0))
* **router:** report the retention that applies to a query ([#2182](https://github.com/cedricziel/signaldb/issues/2182)) ([91ca14d](https://github.com/cedricziel/signaldb/commit/91ca14dfc6f4478155ef9095c1b84e4078a6da90))
* **router:** symbolicate browser exceptions with tenant source maps ([#2471](https://github.com/cedricziel/signaldb/issues/2471)) ([0c2c5b6](https://github.com/cedricziel/signaldb/commit/0c2c5b619fc80b6c48aefa13db403c4a68a23ee3))
* **signaldb-cli:** discover attributes and metrics through the Query IR ([#2076](https://github.com/cedricziel/signaldb/issues/2076)) ([f398305](https://github.com/cedricziel/signaldb/commit/f398305ed42d5833150e2e19c5f0c7bb90d411d5))


### Bug Fixes

* **cli:** preserve linked span details in trace ID lookups ([#2469](https://github.com/cedricziel/signaldb/issues/2469)) ([30eb944](https://github.com/cedricziel/signaldb/commit/30eb944302a1f03b34c98de7eef87489a57868cf)), refs [#2421](https://github.com/cedricziel/signaldb/issues/2421)
* **router:** read data for sample:true and flag partial discovery statistics ([#2176](https://github.com/cedricziel/signaldb/issues/2176)) ([ab5dcf7](https://github.com/cedricziel/signaldb/commit/ab5dcf78f47567a6e2a8f8a10dcf5dfd06cdfed5))


### Tests

* **core:** consolidate redundant checks and verify Grafana query limits ([#2404](https://github.com/cedricziel/signaldb/issues/2404)) ([96857a0](https://github.com/cedricziel/signaldb/commit/96857a01d7f65af119be798ad97ad7bc41326cd2))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))
</details>

<details><summary>writer: 0.5.0</summary>

## [0.5.0](https://github.com/cedricziel/signaldb/compare/writer-v0.4.1...writer-v0.5.0) (2026-12-22)


### Features

* **catalog:** materialize resource entity history on ingest ([#2482](https://github.com/cedricziel/signaldb/issues/2482)) ([c3f5900](https://github.com/cedricziel/signaldb/commit/c3f59000d3e9d688173b90b9d17162cc84a1e88f))
* **catalog:** resolve retained resource digests to entity history ([#2487](https://github.com/cedricziel/signaldb/issues/2487)) ([a80ba97](https://github.com/cedricziel/signaldb/commit/a80ba978838b7b37086909d042598a94658aa84d))
* **storage:** dictionary-encode repeated resource snapshots in typed signal files ([#2485](https://github.com/cedricziel/signaldb/issues/2485)) ([8cb30c6](https://github.com/cedricziel/signaldb/commit/8cb30c653f00fbc7e334de2adcb78ff9153081a2))
* **writer:** verify trace index postings before publishing spans ([#2475](https://github.com/cedricziel/signaldb/issues/2475)) ([f13d53c](https://github.com/cedricziel/signaldb/commit/f13d53c1105e57a49b87277156995d4c57d38eb8))


### Bug Fixes

* **compactor:** advertise COMPACTOR_ADVERTISE_ADDR instead of the bind address ([#2107](https://github.com/cedricziel/signaldb/issues/2107)) ([2b8adb7](https://github.com/cedricziel/signaldb/commit/2b8adb7f23df02ee44a7d7f72dde53bcdd436254)), refs [#1844](https://github.com/cedricziel/signaldb/issues/1844)
* **config:** merge a tenant's schema block over the global [schema] ([#2086](https://github.com/cedricziel/signaldb/issues/2086)) ([0832345](https://github.com/cedricziel/signaldb/commit/0832345521808cf865d627580dc1a0621692adcc))
* **deps:** repair main after the DataFusion 56 / arrow 60 dependabot merges ([#2363](https://github.com/cedricziel/signaldb/issues/2363)) ([0f65fa9](https://github.com/cedricziel/signaldb/commit/0f65fa9dcafdb3a27a25d835e904363b4e925fcf))
* **flight:** keep writer routing stable across re-registration ([#2448](https://github.com/cedricziel/signaldb/issues/2448)) ([b92977e](https://github.com/cedricziel/signaldb/commit/b92977e1f1cde846f38df79cb357bac7797ca04c)), refs [#2414](https://github.com/cedricziel/signaldb/issues/2414)
* **querier:** resolve label columns by their origin-key doc ([#2183](https://github.com/cedricziel/signaldb/issues/2183)) ([73768e9](https://github.com/cedricziel/signaldb/commit/73768e96e645b50157c04864dac913637f2d1068))
* shut down gracefully on SIGTERM ([#2503](https://github.com/cedricziel/signaldb/issues/2503)) ([d99e759](https://github.com/cedricziel/signaldb/commit/d99e75958a5165977dfd2b6f934fac18e55346ef))
* **wal:** keep entries pending across storage read failures ([#2434](https://github.com/cedricziel/signaldb/issues/2434)) ([b9b2a10](https://github.com/cedricziel/signaldb/commit/b9b2a10038e4902ea0040327943ca4d8136493e3))
* **wal:** keep partially processed segments intact during cleanup ([#2425](https://github.com/cedricziel/signaldb/issues/2425)) ([b983914](https://github.com/cedricziel/signaldb/commit/b98391476840e24139c5cb81ac2c922e70c36bab))
* **wal:** publish processed-entry checkpoints atomically ([#2436](https://github.com/cedricziel/signaldb/issues/2436)) ([65cc83c](https://github.com/cedricziel/signaldb/commit/65cc83c8f4a303893f0b070847908c28fa7bf406))
* **writer:** deduplicate retries before WAL replay ([#2460](https://github.com/cedricziel/signaldb/issues/2460)) ([93a5bbc](https://github.com/cedricziel/signaldb/commit/93a5bbc96176ec57b8b69922559d5c73d5975fc8))


### Performance Improvements

* **acceptor:** send WAL IPC bytes to the writer without re-encoding ([#2192](https://github.com/cedricziel/signaldb/issues/2192)) ([be7e5ee](https://github.com/cedricziel/signaldb/commit/be7e5ee93f9f539ed86adf476e03fe044ee00768)), refs [#942](https://github.com/cedricziel/signaldb/issues/942)
* **querier:** prune sparse promoted attributes safely ([#2458](https://github.com/cedricziel/signaldb/issues/2458)) ([6365181](https://github.com/cedricziel/signaldb/commit/6365181b8b17bc56ce05a05143b78aa1ea09b5b7))


### Code Refactoring

* **common:** let ServiceBootstrap resolve the advertised address ([#2121](https://github.com/cedricziel/signaldb/issues/2121)) ([6bef83b](https://github.com/cedricziel/signaldb/commit/6bef83b68b873ea7407d0f92981665a2b4cb420e))


### Tests

* **core:** consolidate redundant checks and verify Grafana query limits ([#2404](https://github.com/cedricziel/signaldb/issues/2404)) ([96857a0](https://github.com/cedricziel/signaldb/commit/96857a01d7f65af119be798ad97ad7bc41326cd2))


### Build System

* **deps:** bump object from 0.37.3 to 0.39.1 ([#2203](https://github.com/cedricziel/signaldb/issues/2203)) ([b6de77a](https://github.com/cedricziel/signaldb/commit/b6de77a4378388901382c517ed72e7a93c309c48))
* fix the beta test leg for cargo's unused-dependency lints ([#2047](https://github.com/cedricziel/signaldb/issues/2047)) ([6867d69](https://github.com/cedricziel/signaldb/commit/6867d69dceb26f2e55ccfac31e60ae42aad76418))


### Continuous Integration

* run every Criterion bench once on core PRs ([#2167](https://github.com/cedricziel/signaldb/issues/2167)) ([918f9c5](https://github.com/cedricziel/signaldb/commit/918f9c558ab655cc4b71071ce981d9ba5ed6ec8a))
</details>

---
This PR was generated with [Release Please](https://github.com/googleapis/release-please). See [documentation](https://github.com/googleapis/release-please#release-please).