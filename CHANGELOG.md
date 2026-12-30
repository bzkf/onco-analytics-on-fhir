# Changelog

## [2.48.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.48.0...v2.48.1) (2026-12-30)


### Bug Fixes

* corrected death extraction ([#650](https://github.com/bzkf/onco-analytics-on-fhir/issues/650)) ([6bd06b5](https://github.com/bzkf/onco-analytics-on-fhir/commit/6bd06b5b343a9a8dc4c3eaed22da4d47b2449ec5))
* **deps:** update dependency mlflow to v3.18.0 [security] ([#651](https://github.com/bzkf/onco-analytics-on-fhir/issues/651)) ([02d8139](https://github.com/bzkf/onco-analytics-on-fhir/commit/02d8139e6fe7aa2028b8ff073904d02ee4dccb40))
* limit exported columns for gene/karyotype/eln ([#654](https://github.com/bzkf/onco-analytics-on-fhir/issues/654)) ([e10fafe](https://github.com/bzkf/onco-analytics-on-fhir/commit/e10fafec0bd7a5b7004746c1df344e1cdc237965))


### Miscellaneous Chores

* **deps:** update dependency sqlparse to v0.6.1 [security] ([#653](https://github.com/bzkf/onco-analytics-on-fhir/issues/653)) ([0b55f76](https://github.com/bzkf/onco-analytics-on-fhir/commit/0b55f7644fbbd0faa383cc5762e4bd83b797e1b4))

## [2.48.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.47.0...v2.48.0) (2026-12-16)


### Features

* extract vitalstatus for death and follow-up info from the fhir server ([#646](https://github.com/bzkf/onco-analytics-on-fhir/issues/646)) ([ca60c8f](https://github.com/bzkf/onco-analytics-on-fhir/commit/ca60c8f519c6988e7b946b09c058253578280b29))


### Bug Fixes

* lab performance improvements for large exports ([#645](https://github.com/bzkf/onco-analytics-on-fhir/issues/645)) ([869bac9](https://github.com/bzkf/onco-analytics-on-fhir/commit/869bac9614ad7f9952959b51b3935e5bc2315829))

## [2.47.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.46.0...v2.47.0) (2026-12-09)


### Features

* option to set the reasoning effort ([#643](https://github.com/bzkf/onco-analytics-on-fhir/issues/643)) ([ed8a376](https://github.com/bzkf/onco-analytics-on-fhir/commit/ed8a376c8af60c7ffd4d19db232912eca06e3744))
* support CSV patho exports and external system prompt ([#607](https://github.com/bzkf/onco-analytics-on-fhir/issues/607)) ([8d7e87b](https://github.com/bzkf/onco-analytics-on-fhir/commit/8d7e87bb559bd13ceead5e87494a4c50599f6319))


### Bug Fixes

* read date column from csv import ([#644](https://github.com/bzkf/onco-analytics-on-fhir/issues/644)) ([39b2aba](https://github.com/bzkf/onco-analytics-on-fhir/commit/39b2aba292b9150e821798cdada22220a8765e48))

## [2.46.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.45.0...v2.46.0) (2026-12-07)


### Features

* added config for the crypto hash key for repeatable exports ([#640](https://github.com/bzkf/onco-analytics-on-fhir/issues/640)) ([09eadc4](https://github.com/bzkf/onco-analytics-on-fhir/commit/09eadc47aa316e06685548c214e7aa5f890428ee))

## [2.45.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.44.2...v2.45.0) (2026-11-27)


### Features

* include export metadata ([#637](https://github.com/bzkf/onco-analytics-on-fhir/issues/637)) ([6cbf487](https://github.com/bzkf/onco-analytics-on-fhir/commit/6cbf48763a3bcd03857f8631844fc9bda2c8ba8c))
* including medication form + route ([#638](https://github.com/bzkf/onco-analytics-on-fhir/issues/638)) ([c00dea8](https://github.com/bzkf/onco-analytics-on-fhir/commit/c00dea8c888ffd9434dac4a72a2ce063c6350acf))
* support for extracting codes from lab values without loinc ([#636](https://github.com/bzkf/onco-analytics-on-fhir/issues/636)) ([c4de888](https://github.com/bzkf/onco-analytics-on-fhir/commit/c4de888e9eb6375ca90ea04fc9db8b32bf302363))


### Miscellaneous Chores

* **deps:** bump aiohttp from 3.14.3 to 3.14.4 in /aml_llm_extraction ([#619](https://github.com/bzkf/onco-analytics-on-fhir/issues/619)) ([66c8af9](https://github.com/bzkf/onco-analytics-on-fhir/commit/66c8af9796d16df339457ecc40376ef9508d1ab0))
* **deps:** bump certifi from 2026.7.22 to 2026.10.18 in /aml_llm_extraction ([#622](https://github.com/bzkf/onco-analytics-on-fhir/issues/622)) ([5d9825a](https://github.com/bzkf/onco-analytics-on-fhir/commit/5d9825a7e34f01cb7deebb905cba2a04474b0ef9))
* **deps:** bump certifi from 2026.7.22 to 2026.10.19 ([#618](https://github.com/bzkf/onco-analytics-on-fhir/issues/618)) ([5a08a3e](https://github.com/bzkf/onco-analytics-on-fhir/commit/5a08a3ef431c07ef92fcc26a9fc6cd24a168efbd))
* **deps:** bump certifi in /aml_llm_extraction ([5d9825a](https://github.com/bzkf/onco-analytics-on-fhir/commit/5d9825a7e34f01cb7deebb905cba2a04474b0ef9))
* **deps:** bump gitpython from 3.2.0 to 3.2.1 in /aml_llm_extraction ([#617](https://github.com/bzkf/onco-analytics-on-fhir/issues/617)) ([76adf0d](https://github.com/bzkf/onco-analytics-on-fhir/commit/76adf0db923a24224aa325b43a1b08ce31f5d6f5))
* **deps:** bump opentelemetry-api from 1.45.0 to 1.45.1 in /aml_llm_extraction ([#616](https://github.com/bzkf/onco-analytics-on-fhir/issues/616)) ([bf76b18](https://github.com/bzkf/onco-analytics-on-fhir/commit/bf76b1872f4eff45105367bb0fdb0e4072912bc8))
* **deps:** bump opentelemetry-api in /aml_llm_extraction ([bf76b18](https://github.com/bzkf/onco-analytics-on-fhir/commit/bf76b1872f4eff45105367bb0fdb0e4072912bc8))
* **deps:** update dependency opentelemetry-api to v1.45.2 [security] ([#633](https://github.com/bzkf/onco-analytics-on-fhir/issues/633)) ([3ce4c8b](https://github.com/bzkf/onco-analytics-on-fhir/commit/3ce4c8b005a64d5027c20853529ed5ce9cf1a90c))
* **deps:** update dependency pyasn1 to v0.6.5 [security] ([#626](https://github.com/bzkf/onco-analytics-on-fhir/issues/626)) ([25bce09](https://github.com/bzkf/onco-analytics-on-fhir/commit/25bce094ed460fa343e6ea38f88836fba72c0d05))
* **deps:** update dependency soupsieve to v4 [security] ([#630](https://github.com/bzkf/onco-analytics-on-fhir/issues/630)) ([23d0576](https://github.com/bzkf/onco-analytics-on-fhir/commit/23d0576d35b249c7ca733d786efeee1ebbfea374))
* **deps:** update dependency tornado to v6.6 [security] ([#628](https://github.com/bzkf/onco-analytics-on-fhir/issues/628)) ([8494a01](https://github.com/bzkf/onco-analytics-on-fhir/commit/8494a018c702780fbab0d73fd534393bbaeebed8))
* **deps:** update dependency tornado to v6.6.1 [security] ([#634](https://github.com/bzkf/onco-analytics-on-fhir/issues/634)) ([6f9e1f8](https://github.com/bzkf/onco-analytics-on-fhir/commit/6f9e1f8ddc9e27d8f8dc552021eba7f9fd752863))
* **deps:** update github-actions ([#621](https://github.com/bzkf/onco-analytics-on-fhir/issues/621)) ([7469980](https://github.com/bzkf/onco-analytics-on-fhir/commit/7469980211d4e45ea79cd544cf194e68cb744d87))

## [2.44.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.44.1...v2.44.2) (2026-10-24)


### Bug Fixes

* **deps:** update dependency mlflow to v3.17.2 [security] ([#615](https://github.com/bzkf/onco-analytics-on-fhir/issues/615)) ([90e2d30](https://github.com/bzkf/onco-analytics-on-fhir/commit/90e2d309477be3abdb1ad574de045f13415793f1))


### Miscellaneous Chores

* **deps-dev:** bump nbconvert from 7.17.1 to 7.17.2 ([#610](https://github.com/bzkf/onco-analytics-on-fhir/issues/610)) ([bf360d9](https://github.com/bzkf/onco-analytics-on-fhir/commit/bf360d991cb7bc61ec23f8a5bd18b34d6261467b))
* **deps:** bump aiohttp from 3.14.3 to 3.14.4 ([#608](https://github.com/bzkf/onco-analytics-on-fhir/issues/608)) ([5dd111d](https://github.com/bzkf/onco-analytics-on-fhir/commit/5dd111daabad0fe4f5fa3bc6645cfedd4000abc5))
* **deps:** bump pillow from 12.3.0 to 13.0.0 ([#611](https://github.com/bzkf/onco-analytics-on-fhir/issues/611)) ([0047edb](https://github.com/bzkf/onco-analytics-on-fhir/commit/0047edb3d870e5fc687b2cb9db73e811142a1472))
* **deps:** bump pillow from 12.3.0 to 13.0.0 in /aml_llm_extraction ([#614](https://github.com/bzkf/onco-analytics-on-fhir/issues/614)) ([d35a4a7](https://github.com/bzkf/onco-analytics-on-fhir/commit/d35a4a761959153910eed96e6b7dd218cec42a61))
* **deps:** update dependency nbconvert to v7.17.2 [security] ([#612](https://github.com/bzkf/onco-analytics-on-fhir/issues/612)) ([a432a83](https://github.com/bzkf/onco-analytics-on-fhir/commit/a432a8352491f9d2ebde8c9198813cb72308aceb))

## [2.44.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.44.0...v2.44.1) (2026-10-01)


### Bug Fixes

* **deps:** update all non-major dependencies ([#605](https://github.com/bzkf/onco-analytics-on-fhir/issues/605)) ([6a9ce86](https://github.com/bzkf/onco-analytics-on-fhir/commit/6a9ce868b61b20f921374c6de9545054271793bb))


### Miscellaneous Chores

* **deps:** bump gitpython from 3.1.59 to 3.1.62 in /aml_llm_extraction ([#602](https://github.com/bzkf/onco-analytics-on-fhir/issues/602)) ([821f547](https://github.com/bzkf/onco-analytics-on-fhir/commit/821f5475f0a40b776f535e612774a2d37a9bb170))
* **deps:** bump pyjwt from 2.13.0 to 2.15.0 ([#599](https://github.com/bzkf/onco-analytics-on-fhir/issues/599)) ([636e1ba](https://github.com/bzkf/onco-analytics-on-fhir/commit/636e1baba33a5761f1b7101e50ae7678aa0656c2))
* **deps:** bump tornado from 6.5.8 to 6.5.9 ([#604](https://github.com/bzkf/onco-analytics-on-fhir/issues/604)) ([80ee125](https://github.com/bzkf/onco-analytics-on-fhir/commit/80ee125ab93041ed55df92c21e55a87d809e24ec))
* **deps:** bump urllib3 from 2.7.0 to 2.8.0 ([#600](https://github.com/bzkf/onco-analytics-on-fhir/issues/600)) ([8af6b12](https://github.com/bzkf/onco-analytics-on-fhir/commit/8af6b12a2687532153ea2e05840410c944bf6cf6))
* **deps:** bump urllib3 from 2.7.0 to 2.8.0 in /aml_llm_extraction ([#603](https://github.com/bzkf/onco-analytics-on-fhir/issues/603)) ([343cfbe](https://github.com/bzkf/onco-analytics-on-fhir/commit/343cfbeb6d2ab33e95f74a16b4e8a5ddaf181089))
* **deps:** lock file maintenance ([#606](https://github.com/bzkf/onco-analytics-on-fhir/issues/606)) ([b8fb26b](https://github.com/bzkf/onco-analytics-on-fhir/commit/b8fb26bba79ccc86d92fa866f1af674faa8b29ed))
* **deps:** update github-actions (major) ([#597](https://github.com/bzkf/onco-analytics-on-fhir/issues/597)) ([12709d0](https://github.com/bzkf/onco-analytics-on-fhir/commit/12709d0d947f62eef4f466be51919a22a6765190))
* **deps:** updated and refactored ci ([#601](https://github.com/bzkf/onco-analytics-on-fhir/issues/601)) ([f0bbc22](https://github.com/bzkf/onco-analytics-on-fhir/commit/f0bbc2265e63f9a2bcc9a32fd3adc282e184d852))

## [2.44.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.43.0...v2.44.0) (2026-09-30)


### Features

* include eln risk file into de-identify ([#593](https://github.com/bzkf/onco-analytics-on-fhir/issues/593)) ([7310d17](https://github.com/bzkf/onco-analytics-on-fhir/commit/7310d17159c895138b4e082e38ce744b8d620084))


### Miscellaneous Chores

* **deps:** bump tornado from 6.5.7 to 6.5.8 ([#590](https://github.com/bzkf/onco-analytics-on-fhir/issues/590)) ([696b60c](https://github.com/bzkf/onco-analytics-on-fhir/commit/696b60cff98f17962c40f614169cee514db51739))
* switch to seaweedfs ([#595](https://github.com/bzkf/onco-analytics-on-fhir/issues/595)) ([b33c641](https://github.com/bzkf/onco-analytics-on-fhir/commit/b33c6418b3f4f12aecdb99d83dea487b663cab79))

## [2.43.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.42.0...v2.43.0) (2026-09-16)


### Features

* extract eln classification version ([#592](https://github.com/bzkf/onco-analytics-on-fhir/issues/592)) ([0913543](https://github.com/bzkf/onco-analytics-on-fhir/commit/09135433c6e513295dbd1781481a8ab5146162c2))


### Bug Fixes

* clean mrn ([#588](https://github.com/bzkf/onco-analytics-on-fhir/issues/588)) ([c319078](https://github.com/bzkf/onco-analytics-on-fhir/commit/c31907882c9c8d94a374ba92e6e6672a99b5b655))
* remove fixed ELN classification year from prompt ([#591](https://github.com/bzkf/onco-analytics-on-fhir/issues/591)) ([1657d2b](https://github.com/bzkf/onco-analytics-on-fhir/commit/1657d2b11a258bc7d1c318362ad86b6c4f15e32a))
* seperator in CSV for gene files ([#587](https://github.com/bzkf/onco-analytics-on-fhir/issues/587)) ([6e2d175](https://github.com/bzkf/onco-analytics-on-fhir/commit/6e2d1751f4fdc6a7a42581fd1421da19c963edc6))

## [2.42.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.41.0...v2.42.0) (2026-08-21)


### Features

* added aml genetic extraction via local llm ([#585](https://github.com/bzkf/onco-analytics-on-fhir/issues/585)) ([557171e](https://github.com/bzkf/onco-analytics-on-fhir/commit/557171ed7c365b95adbd58c55b00705a3a9fc745))

## [2.41.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.40.0...v2.41.0) (2026-08-07)


### Features

* integrate genetics data ([#584](https://github.com/bzkf/onco-analytics-on-fhir/issues/584)) ([94dca30](https://github.com/bzkf/onco-analytics-on-fhir/commit/94dca30adeb77cddc8bca217a2cc19821c86b006))


### Miscellaneous Chores

* **deps:** bump soupsieve from 2.8.3 to 2.8.4 ([#557](https://github.com/bzkf/onco-analytics-on-fhir/issues/557)) ([b45ba98](https://github.com/bzkf/onco-analytics-on-fhir/commit/b45ba985943e86fe06225f816b7e231bd72b07a5))
* **deps:** lock file maintenance ([#581](https://github.com/bzkf/onco-analytics-on-fhir/issues/581)) ([9ee31e2](https://github.com/bzkf/onco-analytics-on-fhir/commit/9ee31e20df66627e2106a013c147e211583f2a5d))


### CI/CD

* switch to attest action ([#582](https://github.com/bzkf/onco-analytics-on-fhir/issues/582)) ([d6f9a41](https://github.com/bzkf/onco-analytics-on-fhir/commit/d6f9a4109b6506af926cfb6ea6079d20fd3debaf))

## [2.40.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.39.2...v2.40.0) (2026-07-28)


### Features

* include verificationStatus in FHIR conditions ([#579](https://github.com/bzkf/onco-analytics-on-fhir/issues/579)) ([e02358c](https://github.com/bzkf/onco-analytics-on-fhir/commit/e02358c1c1faf2dc59591a68d70fdf00e6405f66))


### Bug Fixes

* **deps:** update all non-major dependencies ([#577](https://github.com/bzkf/onco-analytics-on-fhir/issues/577)) ([66f7fbe](https://github.com/bzkf/onco-analytics-on-fhir/commit/66f7fbeca82ec355617901785d47bf96e1c0cea4))


### Miscellaneous Chores

* **deps:** update dependency jupyterlab to v4.6.2 [security] ([#575](https://github.com/bzkf/onco-analytics-on-fhir/issues/575)) ([983fe68](https://github.com/bzkf/onco-analytics-on-fhir/commit/983fe686316013effacf8d755ed97b4a5fbce53e))
* **deps:** upgraded pathling ([#578](https://github.com/bzkf/onco-analytics-on-fhir/issues/578)) ([ac7e9dd](https://github.com/bzkf/onco-analytics-on-fhir/commit/ac7e9dd505f0229bfccb8136e4f49153d0d077d3))

## [2.39.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.39.1...v2.39.2) (2026-07-23)


### Bug Fixes

* view bug ([#572](https://github.com/bzkf/onco-analytics-on-fhir/issues/572)) ([4afc552](https://github.com/bzkf/onco-analytics-on-fhir/commit/4afc55205a4010907481d9a8711710ffdd2cb26c))

## [2.39.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.39.0...v2.39.1) (2026-07-22)


### Bug Fixes

* column length mismatch ([#570](https://github.com/bzkf/onco-analytics-on-fhir/issues/570)) ([f6f8732](https://github.com/bzkf/onco-analytics-on-fhir/commit/f6f873204f5c9e2f7665943ba2dd3bc4a4428373))

## [2.39.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.38.0...v2.39.0) (2026-07-22)


### Features

* extract genetic variants ([#566](https://github.com/bzkf/onco-analytics-on-fhir/issues/566)) ([fb82726](https://github.com/bzkf/onco-analytics-on-fhir/commit/fb827266d08ffa7f3d195c976d5435b69f7a5bab))


### Bug Fixes

* convert object and Decimal columns correctly ([#567](https://github.com/bzkf/onco-analytics-on-fhir/issues/567)) ([9d0abd6](https://github.com/bzkf/onco-analytics-on-fhir/commit/9d0abd68ce650faf8bf2fb0f1e7ed3121a233a12))

## [2.38.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.37.0...v2.38.0) (2026-07-20)


### Features

* added cato export preparation script ([#564](https://github.com/bzkf/onco-analytics-on-fhir/issues/564)) ([9138ac3](https://github.com/bzkf/onco-analytics-on-fhir/commit/9138ac39ee4d9871b221a3e31db899b8073a3509))
* include ATC code from MedicationRequest ([#563](https://github.com/bzkf/onco-analytics-on-fhir/issues/563)) ([cb47850](https://github.com/bzkf/onco-analytics-on-fhir/commit/cb478500077a774a04f01e219d0601a8427bedcd))


### Bug Fixes

* filter all oBDS-sourced data by diagnosis, not patient id ([#562](https://github.com/bzkf/onco-analytics-on-fhir/issues/562)) ([15ceb34](https://github.com/bzkf/onco-analytics-on-fhir/commit/15ceb34b658cd75438c808141b03a316ae00f0a9))

## [2.37.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.36.0...v2.37.0) (2026-07-14)


### Features

* include all diagnoses from FHIR + obds ([#561](https://github.com/bzkf/onco-analytics-on-fhir/issues/561)) ([550f77d](https://github.com/bzkf/onco-analytics-on-fhir/commit/550f77d18e672d334f57b4ef83e13201ea3f8bbe))
* write lookup for mrn &lt;-&gt; hash lookup ([#559](https://github.com/bzkf/onco-analytics-on-fhir/issues/559)) ([a28dcf1](https://github.com/bzkf/onco-analytics-on-fhir/commit/a28dcf1eb59a7e4c1281657caad1a8e7fa30ea55))


### Bug Fixes

* obsessively cast and clean potentially numeric identifier.value ([#554](https://github.com/bzkf/onco-analytics-on-fhir/issues/554)) ([c15a7ed](https://github.com/bzkf/onco-analytics-on-fhir/commit/c15a7ed8d337c8600e92ecf1cae4a5207eb790ee))

## [2.36.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.35.3...v2.36.0) (2026-07-06)


### Features

* y and progression in pca1 ([#555](https://github.com/bzkf/onco-analytics-on-fhir/issues/555)) ([1ec3a34](https://github.com/bzkf/onco-analytics-on-fhir/commit/1ec3a34289f4a00b50d1f66319377c0fb17f8f05))

## [2.35.3](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.35.2...v2.35.3) (2026-07-05)


### Miscellaneous Chores

* **deps:** update github-actions ([#551](https://github.com/bzkf/onco-analytics-on-fhir/issues/551)) ([fad9452](https://github.com/bzkf/onco-analytics-on-fhir/commit/fad945236aaeb9ab6d4d59b0ef50a434cbef4021))

## [2.35.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.35.1...v2.35.2) (2026-07-03)


### Bug Fixes

* parse column 'patient_mrn' explicitly as str ([#549](https://github.com/bzkf/onco-analytics-on-fhir/issues/549)) ([d3a58d2](https://github.com/bzkf/onco-analytics-on-fhir/commit/d3a58d295cbe44900ddde6de88e33c48277c828b))

## [2.35.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.35.0...v2.35.1) (2026-07-02)


### Bug Fixes

* include meta.profile in obds export ([#547](https://github.com/bzkf/onco-analytics-on-fhir/issues/547)) ([b00dc6e](https://github.com/bzkf/onco-analytics-on-fhir/commit/b00dc6e02f324c5649e99783f507e84e2ce2a68f))

## [2.35.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.34.1...v2.35.0) (2026-07-01)


### Features

* include obds diagnoses ([#545](https://github.com/bzkf/onco-analytics-on-fhir/issues/545)) ([3d47b14](https://github.com/bzkf/onco-analytics-on-fhir/commit/3d47b14fc2ae19fabc6be8b50f2201a02c5e7dff))

## [2.34.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.34.0...v2.34.1) (2026-06-25)


### Bug Fixes

* only use result for existing keys ([#543](https://github.com/bzkf/onco-analytics-on-fhir/issues/543)) ([5eedb12](https://github.com/bzkf/onco-analytics-on-fhir/commit/5eedb126d96beb12f1b2958794f421770dc2ce59))

## [2.34.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.33.3...v2.34.0) (2026-06-24)


### Features

* adding FHIR encounters ([#541](https://github.com/bzkf/onco-analytics-on-fhir/issues/541)) ([5467f35](https://github.com/bzkf/onco-analytics-on-fhir/commit/5467f3511bbff68de2788026f6dd02d3e93dc1cb))
* load OPS display for medication ([#540](https://github.com/bzkf/onco-analytics-on-fhir/issues/540)) ([c18277c](https://github.com/bzkf/onco-analytics-on-fhir/commit/c18277cac135bd8898183da1d143477766dc8fc4))


### Miscellaneous Chores

* **deps:** bump jupyter-server from 2.18.0 to 2.20.0 ([#537](https://github.com/bzkf/onco-analytics-on-fhir/issues/537)) ([c62dae4](https://github.com/bzkf/onco-analytics-on-fhir/commit/c62dae45adcfa62d4be2b7467457254ce737163c))
* **deps:** update dependency jupyterlab to v4.5.9 [security] ([#539](https://github.com/bzkf/onco-analytics-on-fhir/issues/539)) ([fa156b4](https://github.com/bzkf/onco-analytics-on-fhir/commit/fa156b49fe8453a7969af2a090c8953476f2024f))

## [2.33.3](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.33.2...v2.33.3) (2026-06-17)


### Bug Fixes

* ignore malformed date time ([#535](https://github.com/bzkf/onco-analytics-on-fhir/issues/535)) ([7bb7201](https://github.com/bzkf/onco-analytics-on-fhir/commit/7bb7201f6433a382a1819f7311472de915bc17ea))


### Miscellaneous Chores

* **deps:** bump aiohttp from 3.14.0 to 3.14.1 ([#532](https://github.com/bzkf/onco-analytics-on-fhir/issues/532)) ([c96886d](https://github.com/bzkf/onco-analytics-on-fhir/commit/c96886d899b5cd4e4a9359761dc2a5821124dedf))
* **deps:** bump bleach from 6.3.0 to 6.4.0 ([#530](https://github.com/bzkf/onco-analytics-on-fhir/issues/530)) ([f2f9964](https://github.com/bzkf/onco-analytics-on-fhir/commit/f2f9964f1586854631b9a480e4f91c3aeb2f6818))
* **deps:** bump pyjwt from 2.12.1 to 2.13.0 ([#527](https://github.com/bzkf/onco-analytics-on-fhir/issues/527)) ([be9eb87](https://github.com/bzkf/onco-analytics-on-fhir/commit/be9eb87268928070d119adbd5848f6a4ba3db2e7))
* **deps:** bump tornado from 6.5.6 to 6.5.7 ([#531](https://github.com/bzkf/onco-analytics-on-fhir/issues/531)) ([c07fdb3](https://github.com/bzkf/onco-analytics-on-fhir/commit/c07fdb3d0916f10e18752a3ffb58f4e905f3acf3))

## [2.33.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.33.1...v2.33.2) (2026-06-17)


### Bug Fixes

* return successfully if no labs are found ([#533](https://github.com/bzkf/onco-analytics-on-fhir/issues/533)) ([014d000](https://github.com/bzkf/onco-analytics-on-fhir/commit/014d0009ba0a921c157e6c5474d9a2fbf06047db))

## [2.33.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.33.0...v2.33.1) (2026-06-16)


### Bug Fixes

* transform ops code + version in json if type is dict ([#528](https://github.com/bzkf/onco-analytics-on-fhir/issues/528)) ([5798a52](https://github.com/bzkf/onco-analytics-on-fhir/commit/5798a5206cf87830aeb5f9006e2731d9863f51b5))

## [2.33.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.32.3...v2.33.0) (2026-06-15)


### Features

* include progress, labs and summary stats in de-id output ([#523](https://github.com/bzkf/onco-analytics-on-fhir/issues/523)) ([cf853ac](https://github.com/bzkf/onco-analytics-on-fhir/commit/cf853ac6e2414830ffa74431c089cea07a89ec3c))


### Bug Fixes

* handle mixed timestamps ([#520](https://github.com/bzkf/onco-analytics-on-fhir/issues/520)) ([8835a9b](https://github.com/bzkf/onco-analytics-on-fhir/commit/8835a9b22ba3c08876d046cd58eb182838f394a2))
* include all procedures in aml ([#524](https://github.com/bzkf/onco-analytics-on-fhir/issues/524)) ([f17c132](https://github.com/bzkf/onco-analytics-on-fhir/commit/f17c132a06dcff039b8cce4aa570580857a023c1))


### Miscellaneous Chores

* **deps:** bump tornado from 6.5.5 to 6.5.6 ([#526](https://github.com/bzkf/onco-analytics-on-fhir/issues/526)) ([589c3a1](https://github.com/bzkf/onco-analytics-on-fhir/commit/589c3a1cfae47314cd90fee7609709c54426ac5c))

## [2.32.3](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.32.2...v2.32.3) (2026-06-11)


### Bug Fixes

* cast and log patient..identifier ([#519](https://github.com/bzkf/onco-analytics-on-fhir/issues/519)) ([babad0f](https://github.com/bzkf/onco-analytics-on-fhir/commit/babad0f1d2720fe33943c684819d85c4257981eb))
* Fix pca again ([#522](https://github.com/bzkf/onco-analytics-on-fhir/issues/522)) ([44ab36a](https://github.com/bzkf/onco-analytics-on-fhir/commit/44ab36ab7de7bdd15e2b65a313a22888954e0f70))

## [2.32.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.32.1...v2.32.2) (2026-06-08)


### Bug Fixes

* handle optional columns ([#517](https://github.com/bzkf/onco-analytics-on-fhir/issues/517)) ([2346199](https://github.com/bzkf/onco-analytics-on-fhir/commit/2346199561242109d1fa30097e2c16de16a5fb45))

## [2.32.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.32.0...v2.32.1) (2026-06-05)


### Bug Fixes

* timestamp conversion and read patient_mrn always as a str ([#514](https://github.com/bzkf/onco-analytics-on-fhir/issues/514)) ([31323fc](https://github.com/bzkf/onco-analytics-on-fhir/commit/31323fc17950bafc72f7b85231b5525f3f85fc64))


### Miscellaneous Chores

* **deps:** bump aiohttp from 3.13.5 to 3.14.0 ([#515](https://github.com/bzkf/onco-analytics-on-fhir/issues/515)) ([8020709](https://github.com/bzkf/onco-analytics-on-fhir/commit/802070919eb464f8847c6c2344641cfe6c7bf4c5))

## [2.32.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.31.1...v2.32.0) (2026-06-03)


### Features

* Integrate obds and vitalstatus death data ([#511](https://github.com/bzkf/onco-analytics-on-fhir/issues/511)) ([b93e9ec](https://github.com/bzkf/onco-analytics-on-fhir/commit/b93e9ec9db384e1768f14b9686b7d3122f588249))


### Bug Fixes

* add _elements parameter to medication resource fetches to prevent OOM ([b93e9ec](https://github.com/bzkf/onco-analytics-on-fhir/commit/b93e9ec9db384e1768f14b9686b7d3122f588249))
* disk-spill medication fetching to prevent OOM ([#513](https://github.com/bzkf/onco-analytics-on-fhir/issues/513)) ([6ac9a26](https://github.com/bzkf/onco-analytics-on-fhir/commit/6ac9a26667bae8f6b7ba755bc7312bcc632590f4))
* timestamp parsing and move summary stats to the end ([#507](https://github.com/bzkf/onco-analytics-on-fhir/issues/507)) ([77ab0db](https://github.com/bzkf/onco-analytics-on-fhir/commit/77ab0db499bc97c47bb1260d7c2c37cbe884966b))

## [2.31.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.31.0...v2.31.1) (2026-05-28)


### Bug Fixes

* join from MII references back to oBDS - keep mapping from obds to mii ([#504](https://github.com/bzkf/onco-analytics-on-fhir/issues/504)) ([4086263](https://github.com/bzkf/onco-analytics-on-fhir/commit/408626352a3c3758936d0b058861257984b88562))

## [2.31.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.30.0...v2.31.0) (2026-05-27)


### Features

* simplify medikation text dataframe ([#503](https://github.com/bzkf/onco-analytics-on-fhir/issues/503)) ([ca70bcc](https://github.com/bzkf/onco-analytics-on-fhir/commit/ca70bcca34a041096cb3f91ca7327aaa6ce8b3f3))


### Miscellaneous Chores

* **deps:** updated pseudonymizer image ([#499](https://github.com/bzkf/onco-analytics-on-fhir/issues/499)) ([edd1025](https://github.com/bzkf/onco-analytics-on-fhir/commit/edd1025432faf47b853b522bb75cbb35c540cd97))

## [2.30.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.10...v2.30.0) (2026-05-26)


### Features

* adding procedure query ([#496](https://github.com/bzkf/onco-analytics-on-fhir/issues/496)) ([bf185de](https://github.com/bzkf/onco-analytics-on-fhir/commit/bf185de35f852f1b0e3feb30b97b1c7872e91227))
* de-identify procedures ([#498](https://github.com/bzkf/onco-analytics-on-fhir/issues/498)) ([460c54d](https://github.com/bzkf/onco-analytics-on-fhir/commit/460c54d7909975ef99dcb6944117d7f7e092b0ef))


### Bug Fixes

* remove timestamp from date so it works everywhere ([#494](https://github.com/bzkf/onco-analytics-on-fhir/issues/494)) ([ba2c638](https://github.com/bzkf/onco-analytics-on-fhir/commit/ba2c6385748027acfd4bb2c1abfa8a4f6bbb0022))

## [2.29.10](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.9...v2.29.10) (2026-05-21)


### Bug Fixes

* handle missing 'Retoure' column and conditionally hash 'Herstellungs-ID' ([#492](https://github.com/bzkf/onco-analytics-on-fhir/issues/492)) ([6b5d8a4](https://github.com/bzkf/onco-analytics-on-fhir/commit/6b5d8a4ba18bc58b13ae8a28e9a8dda715424e5a))

## [2.29.9](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.8...v2.29.9) (2026-05-21)


### Bug Fixes

* update medication ID field to match reference column ([#489](https://github.com/bzkf/onco-analytics-on-fhir/issues/489)) ([a68ae17](https://github.com/bzkf/onco-analytics-on-fhir/commit/a68ae17b6dcab22afaec8471b25f77e097ed1dd3))

## [2.29.8](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.7...v2.29.8) (2026-05-21)


### Bug Fixes

* include list of medications in output and fix tmpfs missing exec bit ([#487](https://github.com/bzkf/onco-analytics-on-fhir/issues/487)) ([b89fa70](https://github.com/bzkf/onco-analytics-on-fhir/commit/b89fa701c6c9df0f978c455482bb7e7650650322))

## [2.29.7](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.6...v2.29.7) (2026-05-20)


### Bug Fixes

* derive patient_mrn from Patient resource via join instead of subject.identifier ([#485](https://github.com/bzkf/onco-analytics-on-fhir/issues/485)) ([c7aad94](https://github.com/bzkf/onco-analytics-on-fhir/commit/c7aad947d2e6a6dd705fc8db6ccf7e23d6bc95a7))
* disable errors for Trivy and Grype in MegaLinter configuration ([#478](https://github.com/bzkf/onco-analytics-on-fhir/issues/478)) ([2de9577](https://github.com/bzkf/onco-analytics-on-fhir/commit/2de9577d6a923c6e9109ac633685fe220f0a5092))

## [2.29.6](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.5...v2.29.6) (2026-05-20)


### Bug Fixes

* parse potentially promatic columns explicitly as str ([#483](https://github.com/bzkf/onco-analytics-on-fhir/issues/483)) ([7535980](https://github.com/bzkf/onco-analytics-on-fhir/commit/75359803b140c1b5d548b85b71a00b30a3b05e5f))
* update datetime paths for Medication to default to effective if set. add missing period_end column ([#482](https://github.com/bzkf/onco-analytics-on-fhir/issues/482)) ([2ff07e2](https://github.com/bzkf/onco-analytics-on-fhir/commit/2ff07e2c4f515aefa49f75ba014ae99b3524230d))

## [2.29.5](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.4...v2.29.5) (2026-05-20)


### Miscellaneous Chores

* deploy connector via bash script and include new connector ([#480](https://github.com/bzkf/onco-analytics-on-fhir/issues/480)) ([381ca8e](https://github.com/bzkf/onco-analytics-on-fhir/commit/381ca8e0026ff0a970938c6f782c2a8c17a88f54))

## [2.29.4](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.3...v2.29.4) (2026-05-20)


### Bug Fixes

* add diagnosis_onsetDateTime column if missing ([#477](https://github.com/bzkf/onco-analytics-on-fhir/issues/477)) ([9ef3b06](https://github.com/bzkf/onco-analytics-on-fhir/commit/9ef3b06211e8fca837dc50923ec276e5142226b4))
* AML prefix in CSV filename ([#470](https://github.com/bzkf/onco-analytics-on-fhir/issues/470)) ([71ae4c1](https://github.com/bzkf/onco-analytics-on-fhir/commit/71ae4c1a3b0045625c740447a3f7542c46d6eb8b))


### Miscellaneous Chores

* **deps:** bump idna from 3.11 to 3.15 ([#476](https://github.com/bzkf/onco-analytics-on-fhir/issues/476)) ([fb4a054](https://github.com/bzkf/onco-analytics-on-fhir/commit/fb4a05430c44a5753f38a03ceed7c46adc30bd6e))


### Build

* dropped support for building air-gapped artifacts ([#464](https://github.com/bzkf/onco-analytics-on-fhir/issues/464)) ([935ecba](https://github.com/bzkf/onco-analytics-on-fhir/commit/935ecbad905295f41a4dc0e25e4405a774b33f8c))

## [2.29.3](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.2...v2.29.3) (2026-05-18)


### Bug Fixes

* hash obs id from uicc to allow connecting of related TNM uicc and y ([#474](https://github.com/bzkf/onco-analytics-on-fhir/issues/474)) ([acb7af1](https://github.com/bzkf/onco-analytics-on-fhir/commit/acb7af166e67a09853a7f9d83189bfa1a0f13543))

## [2.29.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.1...v2.29.2) (2026-05-15)


### Bug Fixes

* add colum lab_codeableconcept_code if it's empty ([#471](https://github.com/bzkf/onco-analytics-on-fhir/issues/471)) ([a46ea4f](https://github.com/bzkf/onco-analytics-on-fhir/commit/a46ea4f4c644b269f8295d08a60f7f20fc8a1194))

## [2.29.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.29.0...v2.29.1) (2026-05-13)


### Bug Fixes

* remove file existence check before de-identifying and re-added optional sap medication de-identification ([#468](https://github.com/bzkf/onco-analytics-on-fhir/issues/468)) ([6f36739](https://github.com/bzkf/onco-analytics-on-fhir/commit/6f36739541d0d1c0375bb3bb60abcbb0dc3b9c3b))

## [2.29.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.28.4...v2.29.0) (2026-05-13)


### Features

* adds ops mappings for aml ([#463](https://github.com/bzkf/onco-analytics-on-fhir/issues/463)) ([ed1879e](https://github.com/bzkf/onco-analytics-on-fhir/commit/ed1879e269d3f84467e918fb4a63c90b03426d44))
* integrated aml de-identification code ([#460](https://github.com/bzkf/onco-analytics-on-fhir/issues/460)) ([c661d79](https://github.com/bzkf/onco-analytics-on-fhir/commit/c661d79cb34f02d4149dedf520e2d590f1b3fa11))


### Bug Fixes

* fix d again ([#465](https://github.com/bzkf/onco-analytics-on-fhir/issues/465)) ([13dd6f8](https://github.com/bzkf/onco-analytics-on-fhir/commit/13dd6f833fa47144a006ef48c2b96794e4de5f15))

## [2.28.4](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.28.3...v2.28.4) (2026-05-12)


### Bug Fixes

* fix missing  .columns ([#461](https://github.com/bzkf/onco-analytics-on-fhir/issues/461)) ([762aa8f](https://github.com/bzkf/onco-analytics-on-fhir/commit/762aa8f453111b97b69673bf5044b06881f5fb0b))

## [2.28.3](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.28.2...v2.28.3) (2026-05-11)


### Bug Fixes

* Vitalstatus fix2 ([#458](https://github.com/bzkf/onco-analytics-on-fhir/issues/458)) ([79a4ab4](https://github.com/bzkf/onco-analytics-on-fhir/commit/79a4ab4bea27d039fb70125ff4eddf29e11b5154))


### Miscellaneous Chores

* **deps:** bump urllib3 from 2.6.3 to 2.7.0 ([#457](https://github.com/bzkf/onco-analytics-on-fhir/issues/457)) ([e198792](https://github.com/bzkf/onco-analytics-on-fhir/commit/e198792a0ec529f79f40709e466237132b38a58c))

## [2.28.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.28.1...v2.28.2) (2026-05-11)


### Bug Fixes

* vitalstatus fix ([#455](https://github.com/bzkf/onco-analytics-on-fhir/issues/455)) ([4922ee2](https://github.com/bzkf/onco-analytics-on-fhir/commit/4922ee266c6fbe9944acd0499d340134a78db04b))

## [2.28.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.28.0...v2.28.1) (2026-05-11)


### Bug Fixes

* vitalstatus ([#453](https://github.com/bzkf/onco-analytics-on-fhir/issues/453)) ([f7bbaee](https://github.com/bzkf/onco-analytics-on-fhir/commit/f7bbaeec485a5185180c4356c06ee6a84ffe2cae))

## [2.28.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.27.1...v2.28.0) (2026-05-08)


### Features

* add meds mapping ([#452](https://github.com/bzkf/onco-analytics-on-fhir/issues/452)) ([fb1e990](https://github.com/bzkf/onco-analytics-on-fhir/commit/fb1e990766ae481c3ff160491e3bf5323527f58d))


### Bug Fixes

* **deps:** update all non-major dependencies ([#307](https://github.com/bzkf/onco-analytics-on-fhir/issues/307)) ([299ac94](https://github.com/bzkf/onco-analytics-on-fhir/commit/299ac94e50382c552eb87c84907c808f643e5892))
* return successfully if no medication data is available ([#449](https://github.com/bzkf/onco-analytics-on-fhir/issues/449)) ([ab75b91](https://github.com/bzkf/onco-analytics-on-fhir/commit/ab75b91b15f15d605a659ccfb2d279f394333534))


### Miscellaneous Chores

* **deps:** bump mistune from 3.2.0 to 3.2.1 ([#451](https://github.com/bzkf/onco-analytics-on-fhir/issues/451)) ([d6bd027](https://github.com/bzkf/onco-analytics-on-fhir/commit/d6bd02772a287a5e2160e5c6765d72d21c285090))

## [2.27.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.27.0...v2.27.1) (2026-05-07)


### Bug Fixes

* only convert column if present ([#447](https://github.com/bzkf/onco-analytics-on-fhir/issues/447)) ([856f9be](https://github.com/bzkf/onco-analytics-on-fhir/commit/856f9bef9ad092c17c7e98b0501759430f4d7d88))

## [2.27.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.26.0...v2.27.0) (2026-05-07)


### Features

* added aml summary stats ([#437](https://github.com/bzkf/onco-analytics-on-fhir/issues/437)) ([1b2e8c0](https://github.com/bzkf/onco-analytics-on-fhir/commit/1b2e8c09e8f538d41d3e07d65c18161bfb19bf7a))


### Bug Fixes

* join to kds ([#440](https://github.com/bzkf/onco-analytics-on-fhir/issues/440)) ([8e95d2a](https://github.com/bzkf/onco-analytics-on-fhir/commit/8e95d2af5625dc05d1730f57d53c4fe7d2e7a18b))
* updated dependencies and rewrote docs for latest setup ([#438](https://github.com/bzkf/onco-analytics-on-fhir/issues/438)) ([92196e0](https://github.com/bzkf/onco-analytics-on-fhir/commit/92196e0fc65a39be658ed78516ab6d2668a9167b))


### Miscellaneous Chores

* **deps:** bump jupyter-server from 2.17.0 to 2.18.0 ([#446](https://github.com/bzkf/onco-analytics-on-fhir/issues/446)) ([11b5ca3](https://github.com/bzkf/onco-analytics-on-fhir/commit/11b5ca3de09c5f8316c7b8d0fa8181784490e47c))
* **deps:** bump jupyterlab from 4.5.6 to 4.5.7 ([#442](https://github.com/bzkf/onco-analytics-on-fhir/issues/442)) ([03ebd16](https://github.com/bzkf/onco-analytics-on-fhir/commit/03ebd16017b3c14e5b96748f284ce9d73b2cd769))
* **deps:** bump nbconvert from 7.17.0 to 7.17.1 ([#439](https://github.com/bzkf/onco-analytics-on-fhir/issues/439)) ([6e86f71](https://github.com/bzkf/onco-analytics-on-fhir/commit/6e86f71093d01aa780eaaeb3978703df98a34c7f))
* **deps:** bump notebook from 7.5.5 to 7.5.6 ([#441](https://github.com/bzkf/onco-analytics-on-fhir/issues/441)) ([0838ad0](https://github.com/bzkf/onco-analytics-on-fhir/commit/0838ad0e7094df3fa00f0169c458b2bd6da32d95))

## [2.26.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.25.0...v2.26.0) (2026-04-16)


### Features

* adding medication to aml ([#432](https://github.com/bzkf/onco-analytics-on-fhir/issues/432)) ([764b6f4](https://github.com/bzkf/onco-analytics-on-fhir/commit/764b6f4dca758c04dbf559ad89e5b8048734aa6d))
* extract tnm grading weitere klassifikation verlauf leistungszustand ([#434](https://github.com/bzkf/onco-analytics-on-fhir/issues/434)) ([4467407](https://github.com/bzkf/onco-analytics-on-fhir/commit/4467407617d44dadb9d2d504f44fb5967cd19ea3))
* new study name all obds patients ([#436](https://github.com/bzkf/onco-analytics-on-fhir/issues/436)) ([7874ecb](https://github.com/bzkf/onco-analytics-on-fhir/commit/7874ecbf2d138d36cdc3e0d362c9f82aaf154404))


### Bug Fixes

* pca lab diff ([#435](https://github.com/bzkf/onco-analytics-on-fhir/issues/435)) ([e264903](https://github.com/bzkf/onco-analytics-on-fhir/commit/e264903bfc0db105e9a2fc48d7040fe9b4d4d451))


### Miscellaneous Chores

* **deps-dev:** bump pytest from 9.0.2 to 9.0.3 ([#430](https://github.com/bzkf/onco-analytics-on-fhir/issues/430)) ([a13f882](https://github.com/bzkf/onco-analytics-on-fhir/commit/a13f882b43965e9c9865cd294a1c7615488ed637))
* **deps:** bump pillow from 12.1.1 to 12.2.0 ([#429](https://github.com/bzkf/onco-analytics-on-fhir/issues/429)) ([9f87137](https://github.com/bzkf/onco-analytics-on-fhir/commit/9f87137186f4c0f1ddb6b5c9f57be41ee6c801ad))

## [2.25.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.24.0...v2.25.0) (2026-04-13)


### Features

* pca updated extraction and preprocessing ([#422](https://github.com/bzkf/onco-analytics-on-fhir/issues/422)) ([00b5a10](https://github.com/bzkf/onco-analytics-on-fhir/commit/00b5a1015628e2430db08cfbe72cabadcc4cb958))


### Bug Fixes

* handle all medication statement possibilities ([#427](https://github.com/bzkf/onco-analytics-on-fhir/issues/427)) ([c71a8f4](https://github.com/bzkf/onco-analytics-on-fhir/commit/c71a8f4ebe717634f8398f773ec2e2ce337124be))

## [2.24.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.23.1...v2.24.0) (2026-04-09)


### Features

* deidentify condids and patient resource ids ([#424](https://github.com/bzkf/onco-analytics-on-fhir/issues/424)) ([b6a2049](https://github.com/bzkf/onco-analytics-on-fhir/commit/b6a2049c51735772236babb1af87b58c670544ec))
* extract weitere klassifikation values ([#425](https://github.com/bzkf/onco-analytics-on-fhir/issues/425)) ([7f69482](https://github.com/bzkf/onco-analytics-on-fhir/commit/7f69482d2682902e2bb577a3cdc3062f9a18ea25))

## [2.23.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.23.0...v2.23.1) (2026-04-08)


### Bug Fixes

* update SQL Query ([#423](https://github.com/bzkf/onco-analytics-on-fhir/issues/423)) ([8bb27b7](https://github.com/bzkf/onco-analytics-on-fhir/commit/8bb27b7e7bf24d103f83c477c451325c9ec495e1))


### Miscellaneous Chores

* **deps:** lock file maintenance ([#416](https://github.com/bzkf/onco-analytics-on-fhir/issues/416)) ([c7a7f6e](https://github.com/bzkf/onco-analytics-on-fhir/commit/c7a7f6e28236dd7c0cd8e35a920d860ff703e599))

## [2.23.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.22.1...v2.23.0) (2026-04-01)


### Features

* added oBDS export to aml study ([#403](https://github.com/bzkf/onco-analytics-on-fhir/issues/403)) ([a103566](https://github.com/bzkf/onco-analytics-on-fhir/commit/a10356682429c42d7351cfa4b56836a424269a0a))
* added support for token auth against the FHIR server ([#413](https://github.com/bzkf/onco-analytics-on-fhir/issues/413)) ([8f416fd](https://github.com/bzkf/onco-analytics-on-fhir/commit/8f416fd966642d08444da937aa3ac111746ca2b1))


### Bug Fixes

* deidentify metastasis dfs ([#419](https://github.com/bzkf/onco-analytics-on-fhir/issues/419)) ([f011605](https://github.com/bzkf/onco-analytics-on-fhir/commit/f011605b9fd0c53b6720ab6ae9bedc803bc9400d))

## [2.22.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.22.0...v2.22.1) (2026-03-31)


### Bug Fixes

* updated query and added larger poll interval to onkostar-db-connector config ([#415](https://github.com/bzkf/onco-analytics-on-fhir/issues/415)) ([37427cc](https://github.com/bzkf/onco-analytics-on-fhir/commit/37427cc645170b5a118f2fe8a68bf9df9ded6b2f))


### Miscellaneous Chores

* **deps:** bump requests from 2.32.5 to 2.33.0 ([#414](https://github.com/bzkf/onco-analytics-on-fhir/issues/414)) ([17ce593](https://github.com/bzkf/onco-analytics-on-fhir/commit/17ce5936cb7cc03d4d2e201bbca58fb53e1b0591))

## [2.22.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.21.4...v2.22.0) (2026-03-25)


### Features

* Zweittumor - metastasis, therapies, histo ([#402](https://github.com/bzkf/onco-analytics-on-fhir/issues/402)) ([c3cec01](https://github.com/bzkf/onco-analytics-on-fhir/commit/c3cec01dc3087d91a1d02c981129ad8e50d8ba3f))

## [2.21.4](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.21.3...v2.21.4) (2026-03-24)


### Bug Fixes

* added fhir server retries ([#411](https://github.com/bzkf/onco-analytics-on-fhir/issues/411)) ([a68a58d](https://github.com/bzkf/onco-analytics-on-fhir/commit/a68a58d9c4a8ad0c2557729ff18d1163f70fc89b))


### Miscellaneous Chores

* **deps:** lock file maintenance ([#409](https://github.com/bzkf/onco-analytics-on-fhir/issues/409)) ([886999c](https://github.com/bzkf/onco-analytics-on-fhir/commit/886999c8542c73474035a2556180fc467e9fd270))

## [2.21.3](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.21.2...v2.21.3) (2026-03-20)


### Bug Fixes

* remove default value for identifier system ([#407](https://github.com/bzkf/onco-analytics-on-fhir/issues/407)) ([151682a](https://github.com/bzkf/onco-analytics-on-fhir/commit/151682a9bdd45201163325cdac57eb9895d67a59))

## [2.21.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.21.1...v2.21.2) (2026-03-20)


### Bug Fixes

* use identifier system instead of type.system ([#406](https://github.com/bzkf/onco-analytics-on-fhir/issues/406)) ([8044394](https://github.com/bzkf/onco-analytics-on-fhir/commit/804439404f7cbc83b557c2c74da70bb183623283))


### Miscellaneous Chores

* **deps:** update github-actions ([#404](https://github.com/bzkf/onco-analytics-on-fhir/issues/404)) ([0ebbaba](https://github.com/bzkf/onco-analytics-on-fhir/commit/0ebbabaee47c35519f13b318d39e0c6f489119be))

## [2.21.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.21.0...v2.21.1) (2026-03-16)


### Bug Fixes

* perform lab extraction for all aml patients ([#397](https://github.com/bzkf/onco-analytics-on-fhir/issues/397)) ([9bbf649](https://github.com/bzkf/onco-analytics-on-fhir/commit/9bbf64901824fe3189a66970e1b81e6cec3af469))


### Miscellaneous Chores

* **deps:** bump pyjwt from 2.11.0 to 2.12.0 ([#398](https://github.com/bzkf/onco-analytics-on-fhir/issues/398)) ([f1a7af2](https://github.com/bzkf/onco-analytics-on-fhir/commit/f1a7af2297a2619d16b760d1a4f357b9cb714d12))


### CI/CD

* corrected tag for action ([#401](https://github.com/bzkf/onco-analytics-on-fhir/issues/401)) ([c9d3d9e](https://github.com/bzkf/onco-analytics-on-fhir/commit/c9d3d9e255de579734adeea64df09edfe37be69f))

## [2.21.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.20.0...v2.21.0) (2026-03-12)


### Features

* **dq:** added adverseevent text mappings ([#391](https://github.com/bzkf/onco-analytics-on-fhir/issues/391)) ([18bc665](https://github.com/bzkf/onco-analytics-on-fhir/commit/18bc6659f17e9ba7a83e6ca7d6de4a3d9d014aef))
* read zenzy csv from s3 ([#396](https://github.com/bzkf/onco-analytics-on-fhir/issues/396)) ([814383b](https://github.com/bzkf/onco-analytics-on-fhir/commit/814383b30e12ab75b0af8917bf7696fbb1a28b42))


### Miscellaneous Chores

* **deps:** bump tornado from 6.5.4 to 6.5.5 ([#395](https://github.com/bzkf/onco-analytics-on-fhir/issues/395)) ([064b318](https://github.com/bzkf/onco-analytics-on-fhir/commit/064b3182fd3a861141964224525247196f588ab5))

## [2.20.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.19.2...v2.20.0) (2026-03-11)


### Features

* include pyrate query for mii resources in study protocol d ([#392](https://github.com/bzkf/onco-analytics-on-fhir/issues/392)) ([5ae9356](https://github.com/bzkf/onco-analytics-on-fhir/commit/5ae9356c173cbe3197cd20c0f8d9ae42bfb64875))
* pyrate script for pca study ([#389](https://github.com/bzkf/onco-analytics-on-fhir/issues/389)) ([a0c0cd6](https://github.com/bzkf/onco-analytics-on-fhir/commit/a0c0cd6833a3689de44a5ff7b6907038c1f7beec))


### Bug Fixes

* pca1 - pandas pyrate mix up  ([#393](https://github.com/bzkf/onco-analytics-on-fhir/issues/393)) ([f064b10](https://github.com/bzkf/onco-analytics-on-fhir/commit/f064b102f700ef9e97500a6cf7d41818ee058d08))

## [2.19.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.19.1...v2.19.2) (2026-03-06)


### Bug Fixes

* return successfully if no AML patients were found ([#387](https://github.com/bzkf/onco-analytics-on-fhir/issues/387)) ([439eff1](https://github.com/bzkf/onco-analytics-on-fhir/commit/439eff18a835bf3ea3a189561da1063304e5d429))

## [2.19.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.19.0...v2.19.1) (2026-03-06)


### Bug Fixes

* add FHIR server configuration to analytics-on-fhir compose file ([#386](https://github.com/bzkf/onco-analytics-on-fhir/issues/386)) ([5a72970](https://github.com/bzkf/onco-analytics-on-fhir/commit/5a72970682ac4ef74b0acffd5d3590e45060d502))


### Miscellaneous Chores

* **deps:** lock file maintenance ([#370](https://github.com/bzkf/onco-analytics-on-fhir/issues/370)) ([d52d714](https://github.com/bzkf/onco-analytics-on-fhir/commit/d52d714add89a38107cd26f609e6839defa1fc8c))
* **deps:** update docker.io/datashield/rock-base:6.3.4 docker digest to efe05ac ([#376](https://github.com/bzkf/onco-analytics-on-fhir/issues/376)) ([d7c61ee](https://github.com/bzkf/onco-analytics-on-fhir/commit/d7c61ee7243148c924dd2ba819b60e79a5ddcf36))
* **deps:** update helm release fhir-gateway to v10 ([#380](https://github.com/bzkf/onco-analytics-on-fhir/issues/380)) ([0714982](https://github.com/bzkf/onco-analytics-on-fhir/commit/0714982220841fa5e2761e249e5836359ded6ba4))

## [2.19.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.18.0...v2.19.0) (2026-03-06)


### Features

* pca merged plots ([#383](https://github.com/bzkf/onco-analytics-on-fhir/issues/383)) ([876f2d2](https://github.com/bzkf/onco-analytics-on-fhir/commit/876f2d204b8ec7813d501777493d85eeef1cb5ef))


### Bug Fixes

* adapted aml script ([#384](https://github.com/bzkf/onco-analytics-on-fhir/issues/384)) ([772c40f](https://github.com/bzkf/onco-analytics-on-fhir/commit/772c40f7592cffc1de8f32e7abdbcb08955d3245))


### Miscellaneous Chores

* **deps:** update docker.io/trinodb/trino docker tag to v479 ([#378](https://github.com/bzkf/onco-analytics-on-fhir/issues/378)) ([9b3329c](https://github.com/bzkf/onco-analytics-on-fhir/commit/9b3329c4d33c671cd8fa0f119bc0e87f3260566d))
* **deps:** update github-actions ([84b4339](https://github.com/bzkf/onco-analytics-on-fhir/commit/84b4339c881c6ea998e76292ac3ca4231228af79))
* **deps:** update github-actions (major) ([#379](https://github.com/bzkf/onco-analytics-on-fhir/issues/379)) ([84b4339](https://github.com/bzkf/onco-analytics-on-fhir/commit/84b4339c881c6ea998e76292ac3ca4231228af79))


### CI/CD

* run analytics-on-fhir in ci ([#361](https://github.com/bzkf/onco-analytics-on-fhir/issues/361)) ([9a45c2b](https://github.com/bzkf/onco-analytics-on-fhir/commit/9a45c2b83749b781ae0d6cb950ff436b2035828f))

## [2.18.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.17.0...v2.18.0) (2026-03-03)


### Features

* expanded aml pyrate script ([#373](https://github.com/bzkf/onco-analytics-on-fhir/issues/373)) ([20b1742](https://github.com/bzkf/onco-analytics-on-fhir/commit/20b1742ed4621a0f06a0446131f13383c971c122))


### Miscellaneous Chores

* **deps:** update github-actions ([#377](https://github.com/bzkf/onco-analytics-on-fhir/issues/377)) ([1b89b44](https://github.com/bzkf/onco-analytics-on-fhir/commit/1b89b44d7a10455f2a96a9aaa7a9ca6b039c0e92))


### CI/CD

* set default python style to ruff ([#374](https://github.com/bzkf/onco-analytics-on-fhir/issues/374)) ([bff0180](https://github.com/bzkf/onco-analytics-on-fhir/commit/bff0180aad280cc17395ba61bc03512219d5619f))
* set default pythons tyle to ruff ([bff0180](https://github.com/bzkf/onco-analytics-on-fhir/commit/bff0180aad280cc17395ba61bc03512219d5619f))

## [2.17.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.16.1...v2.17.0) (2026-02-25)


### Features

* added new dq study to create substanz -&gt; ATC and weitere klassifikation CSVs ([#369](https://github.com/bzkf/onco-analytics-on-fhir/issues/369)) ([2d6a223](https://github.com/bzkf/onco-analytics-on-fhir/commit/2d6a2235b38fdf296967a8fe87ce4f8ccc7fdf71))
* Pca firstlinetherapy ([#372](https://github.com/bzkf/onco-analytics-on-fhir/issues/372)) ([cf03cf9](https://github.com/bzkf/onco-analytics-on-fhir/commit/cf03cf95f35b0e779d1ea3bfba3ae68dda643e79))


### Documentation

* updated required permissions ([#355](https://github.com/bzkf/onco-analytics-on-fhir/issues/355)) ([96df7bf](https://github.com/bzkf/onco-analytics-on-fhir/commit/96df7bf895b7fb9d7daadca105efb42fd39d87d4))

## [2.16.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.16.0...v2.16.1) (2026-02-20)


### Bug Fixes

* add gender to c71_iv ([#367](https://github.com/bzkf/onco-analytics-on-fhir/issues/367)) ([38249fe](https://github.com/bzkf/onco-analytics-on-fhir/commit/38249fe40f4ef93d6f330cadcfe0057346d19208))

## [2.16.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.15.3...v2.16.0) (2026-02-20)


### Features

* added AML study script ([#363](https://github.com/bzkf/onco-analytics-on-fhir/issues/363)) ([6f66da0](https://github.com/bzkf/onco-analytics-on-fhir/commit/6f66da00ddfba6c240ac2079428f44fe9a1d6b65))

## [2.15.3](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.15.2...v2.15.3) (2026-02-20)


### Bug Fixes

* pca path, date filter, reacto gender counts ([#364](https://github.com/bzkf/onco-analytics-on-fhir/issues/364)) ([d9244ca](https://github.com/bzkf/onco-analytics-on-fhir/commit/d9244ca5ffababfb2b8fc6ab3f7a1d8d1ad16c62))

## [2.15.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.15.1...v2.15.2) (2026-02-18)


### Bug Fixes

* remove fruehere tumorerkrankung… ([#359](https://github.com/bzkf/onco-analytics-on-fhir/issues/359)) ([f4aae60](https://github.com/bzkf/onco-analytics-on-fhir/commit/f4aae6018ae5ec8caf75b992f23087a85ebf547b))

## [2.15.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.15.0...v2.15.1) (2026-02-18)


### Miscellaneous Chores

* **deps:** lock file maintenance ([#353](https://github.com/bzkf/onco-analytics-on-fhir/issues/353)) ([551db33](https://github.com/bzkf/onco-analytics-on-fhir/commit/551db33f9493856b6a89eebbf3c04e5a5302b549))

## [2.15.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.14.1...v2.15.0) (2026-02-17)


### Features

* Pca therapy sequence ([#343](https://github.com/bzkf/onco-analytics-on-fhir/issues/343)) ([d43efa7](https://github.com/bzkf/onco-analytics-on-fhir/commit/d43efa70a47fa94762a601f25ce0d951966046bf))

## [2.14.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.14.0...v2.14.1) (2026-02-14)


### Bug Fixes

* default to ALL study and don't set a default for location ([#351](https://github.com/bzkf/onco-analytics-on-fhir/issues/351)) ([b36f0d8](https://github.com/bzkf/onco-analytics-on-fhir/commit/b36f0d8d7a4ab555adbda355bebb67872fb4d32b))
* downgraded numpy to support older CPUs ([#352](https://github.com/bzkf/onco-analytics-on-fhir/issues/352)) ([fed6a9d](https://github.com/bzkf/onco-analytics-on-fhir/commit/fed6a9d23259f7a1a043e1667bad1e71de94a5fb))


### Miscellaneous Chores

* **deps:** bump pillow from 12.1.0 to 12.1.1 in /src/analytics_on_fhir ([#348](https://github.com/bzkf/onco-analytics-on-fhir/issues/348)) ([c8c62c1](https://github.com/bzkf/onco-analytics-on-fhir/commit/c8c62c183dbde260b37597e4839aa68ca42c274c))
* **deps:** bump pillow from 12.1.0 to 12.1.1 in /src/obds_fhir_to_opal ([#349](https://github.com/bzkf/onco-analytics-on-fhir/issues/349)) ([f709ba5](https://github.com/bzkf/onco-analytics-on-fhir/commit/f709ba5bc80fa97382d5ae755b032e58753e0695))
* **deps:** upgraded to Python 3.12 ([#346](https://github.com/bzkf/onco-analytics-on-fhir/issues/346)) ([dfb0eae](https://github.com/bzkf/onco-analytics-on-fhir/commit/dfb0eaee8ae6cc416ad63736acaf88b39b83149d))

## [2.14.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.13.1...v2.14.0) (2026-02-10)


### Features

* **embark_rwd:** handle empty results and added option to run all studies at once ([#344](https://github.com/bzkf/onco-analytics-on-fhir/issues/344)) ([2a0a7d0](https://github.com/bzkf/onco-analytics-on-fhir/commit/2a0a7d0fbaaaae843bfa471d4abc31d975738996))

## [2.13.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.13.0...v2.13.1) (2026-02-09)


### Bug Fixes

* correct profile version ([#342](https://github.com/bzkf/onco-analytics-on-fhir/issues/342)) ([93f2cdc](https://github.com/bzkf/onco-analytics-on-fhir/commit/93f2cdc4fb12c374bbbf9e048d08896b7c52fd23))
* revert startsWith ([#340](https://github.com/bzkf/onco-analytics-on-fhir/issues/340)) ([19ea2e9](https://github.com/bzkf/onco-analytics-on-fhir/commit/19ea2e9256c9883bcda2b7c3c80b441c1b64ff59))

## [2.13.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.12.2...v2.13.0) (2026-02-09)


### Features

* add Use Case PCa extraction for therapies on MII profiles ([#334](https://github.com/bzkf/onco-analytics-on-fhir/issues/334)) ([3960084](https://github.com/bzkf/onco-analytics-on-fhir/commit/3960084657a1ada2a4a57234db5a33607f0d7477))


### Miscellaneous Chores

* **deps:** update dependency pillow to v12 ([#316](https://github.com/bzkf/onco-analytics-on-fhir/issues/316)) ([d8687b9](https://github.com/bzkf/onco-analytics-on-fhir/commit/d8687b9419d3042715cde9f735fc82f1fe31b55a))

## [2.12.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.12.1...v2.12.2) (2026-02-02)


### Bug Fixes

* corrected java version in container image and updated deps ([#335](https://github.com/bzkf/onco-analytics-on-fhir/issues/335)) ([1fcb66f](https://github.com/bzkf/onco-analytics-on-fhir/commit/1fcb66f39355abbe7d9a29163315f9be41f17712))

## [2.12.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.12.0...v2.12.1) (2026-01-30)


### Miscellaneous Chores

* **deps:** update dependency pytest to v9 ([#321](https://github.com/bzkf/onco-analytics-on-fhir/issues/321)) ([e6ffcb9](https://github.com/bzkf/onco-analytics-on-fhir/commit/e6ffcb948a9adf58e7472ed65a3e7aeecef66feb))

## [2.12.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.11.0...v2.12.0) (2026-01-27)


### Features

* D and A on MII profiles ([#331](https://github.com/bzkf/onco-analytics-on-fhir/issues/331)) ([747bbc7](https://github.com/bzkf/onco-analytics-on-fhir/commit/747bbc7fcebd367acc643a9078bebcff334c7610))


### Miscellaneous Chores

* **deps:** update all digest updates ([#313](https://github.com/bzkf/onco-analytics-on-fhir/issues/313)) ([704d736](https://github.com/bzkf/onco-analytics-on-fhir/commit/704d736a467817bfc917851d03c2165e51776078))
* **deps:** update github-actions ([#319](https://github.com/bzkf/onco-analytics-on-fhir/issues/319)) ([e1a5c97](https://github.com/bzkf/onco-analytics-on-fhir/commit/e1a5c97f6cbb93d26da5f0a9f663786f8ab5d31f))

## [2.11.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.10.0...v2.11.0) (2026-01-20)


### Features

* studyprotocol D (Zweitkarzinom) ([#327](https://github.com/bzkf/onco-analytics-on-fhir/issues/327)) ([994b7bd](https://github.com/bzkf/onco-analytics-on-fhir/commit/994b7bd6dbf05ae7bc8562d3fe39ede0f8b456d4))

## [2.10.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.9.0...v2.10.0) (2026-01-15)


### Features

* new image for obds mii v3/pathling v9 ([#326](https://github.com/bzkf/onco-analytics-on-fhir/issues/326)) ([4f336a0](https://github.com/bzkf/onco-analytics-on-fhir/commit/4f336a0d942b51527569ba69737a7a5eb3de2c5b))


### Miscellaneous Chores

* **deps:** update dependency fonttools to v4.60.2 [security] ([#322](https://github.com/bzkf/onco-analytics-on-fhir/issues/322)) ([afdf22c](https://github.com/bzkf/onco-analytics-on-fhir/commit/afdf22c875371deb416c00946f2a8d57a7459007))
* **deps:** update docker.io/trinodb/trino docker tag to v478 ([#318](https://github.com/bzkf/onco-analytics-on-fhir/issues/318)) ([34421d8](https://github.com/bzkf/onco-analytics-on-fhir/commit/34421d84c71ec47e299e5d8300770277e6fb48ed))
* **deps:** update github-actions ([#314](https://github.com/bzkf/onco-analytics-on-fhir/issues/314)) ([0b38447](https://github.com/bzkf/onco-analytics-on-fhir/commit/0b3844766251719cd3afa55d8b22df83c08d9346))

## [2.9.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.8.1...v2.9.0) (2025-10-27)


### Features

* added extract script for tso500 classification ([#308](https://github.com/bzkf/onco-analytics-on-fhir/issues/308)) ([b44f29c](https://github.com/bzkf/onco-analytics-on-fhir/commit/b44f29c68fef59f36863f32d1f861f3fd4ef4b17))


### Bug Fixes

* add aws env vars ([#310](https://github.com/bzkf/onco-analytics-on-fhir/issues/310)) ([72f4b44](https://github.com/bzkf/onco-analytics-on-fhir/commit/72f4b4458e2c4bc6cd37d3374eb2ee1b2bb2aea9))
* extract day and month from dates for datashield kaplan meier test ([#312](https://github.com/bzkf/onco-analytics-on-fhir/issues/312)) ([6de9546](https://github.com/bzkf/onco-analytics-on-fhir/commit/6de95468be56373d531073016714366a57541213))
* use credentials from env vars ([#309](https://github.com/bzkf/onco-analytics-on-fhir/issues/309)) ([6a3fed2](https://github.com/bzkf/onco-analytics-on-fhir/commit/6a3fed2b49cf7fc695ab7e206f078a4cce947fa0))


### Miscellaneous Chores

* **deps:** update all non-major dependencies ([#275](https://github.com/bzkf/onco-analytics-on-fhir/issues/275)) ([185497f](https://github.com/bzkf/onco-analytics-on-fhir/commit/185497f95d04647489a83557c4ca3a6d8fbc8b91))
* **deps:** update all non-major dependencies ([#296](https://github.com/bzkf/onco-analytics-on-fhir/issues/296)) ([681fa95](https://github.com/bzkf/onco-analytics-on-fhir/commit/681fa957bd7ad7a6871176645ab1dee22be456fa))
* **deps:** update dependency pytest-cov to v7 ([#300](https://github.com/bzkf/onco-analytics-on-fhir/issues/300)) ([6dca241](https://github.com/bzkf/onco-analytics-on-fhir/commit/6dca241c991c6d250300427eeaccd61aa46088f6))
* **deps:** update dependency syrupy to v5 ([#301](https://github.com/bzkf/onco-analytics-on-fhir/issues/301)) ([144b3da](https://github.com/bzkf/onco-analytics-on-fhir/commit/144b3da39036460ee57224b3e207c8c815b182a5))
* **deps:** update docker.io/library/postgres docker tag to v18 ([#302](https://github.com/bzkf/onco-analytics-on-fhir/issues/302)) ([c750ca9](https://github.com/bzkf/onco-analytics-on-fhir/commit/c750ca9a7fba826f915a8d9e5100105fe5c58e00))
* **deps:** update docker.io/library/postgres:17.6 docker digest to feff5b2 ([#292](https://github.com/bzkf/onco-analytics-on-fhir/issues/292)) ([8ca6509](https://github.com/bzkf/onco-analytics-on-fhir/commit/8ca65093a069581320bf8a770cf782133751b104))
* **deps:** update docker.io/library/postgres:18.0 docker digest to 67a7c38 ([#295](https://github.com/bzkf/onco-analytics-on-fhir/issues/295)) ([94759d8](https://github.com/bzkf/onco-analytics-on-fhir/commit/94759d8f97e41d3e491fc39aa419a649c9a0356b))
* **deps:** update docker.io/library/postgres:18.0 docker digest to 78f1aed ([#306](https://github.com/bzkf/onco-analytics-on-fhir/issues/306)) ([4bdf235](https://github.com/bzkf/onco-analytics-on-fhir/commit/4bdf23575329c635c2dac952a93fd808f43a6073))
* **deps:** update docker.io/trinodb/trino docker tag to v477 ([#303](https://github.com/bzkf/onco-analytics-on-fhir/issues/303)) ([ec8009b](https://github.com/bzkf/onco-analytics-on-fhir/commit/ec8009bd7ac1e5b5cf2cd43e02d01c74b9faa633))
* **deps:** update github-actions ([#293](https://github.com/bzkf/onco-analytics-on-fhir/issues/293)) ([04986a8](https://github.com/bzkf/onco-analytics-on-fhir/commit/04986a80a1622717592121e964adc4c3d4d7bf97))
* **deps:** update github-actions ([#294](https://github.com/bzkf/onco-analytics-on-fhir/issues/294)) ([998f960](https://github.com/bzkf/onco-analytics-on-fhir/commit/998f960147d0448014f8ddf5609723921b9e5534))
* **deps:** update helm release fhir-gateway to v9 ([#304](https://github.com/bzkf/onco-analytics-on-fhir/issues/304)) ([a8bb3ad](https://github.com/bzkf/onco-analytics-on-fhir/commit/a8bb3ad983a447e7223e8b92ad93114132925a88))
* streamline deployment ([#284](https://github.com/bzkf/onco-analytics-on-fhir/issues/284)) ([ba89777](https://github.com/bzkf/onco-analytics-on-fhir/commit/ba89777562865e409d8cb3a769420965452566dd))
* update compose.fhir-to-delta.yaml with image registry env vars ([#291](https://github.com/bzkf/onco-analytics-on-fhir/issues/291)) ([44705f9](https://github.com/bzkf/onco-analytics-on-fhir/commit/44705f94b8740cff785c6ef6297b793e2b218bc4))

## [2.8.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.8.0...v2.8.1) (2025-09-02)


### Bug Fixes

* possible lint fixes ([#287](https://github.com/bzkf/onco-analytics-on-fhir/issues/287)) ([b8cd490](https://github.com/bzkf/onco-analytics-on-fhir/commit/b8cd490281d8f5f62c2fdd6e36000e8caa0cc342))


### Miscellaneous Chores

* **renovate:** ignore py4j ([#279](https://github.com/bzkf/onco-analytics-on-fhir/issues/279)) ([2a12bb9](https://github.com/bzkf/onco-analytics-on-fhir/commit/2a12bb967ca8ebd0a6729fedf900d00fb9a1bfed))

## [2.8.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.7.2...v2.8.0) (2025-09-01)


### Features

* p-ca therapies first steps ([#286](https://github.com/bzkf/onco-analytics-on-fhir/issues/286)) ([ef07bdd](https://github.com/bzkf/onco-analytics-on-fhir/commit/ef07bdd0135d93cd21f055485441b7a708c52d58))


### Miscellaneous Chores

* **deps:** update dependency regex to v2025 ([#282](https://github.com/bzkf/onco-analytics-on-fhir/issues/282)) ([18436de](https://github.com/bzkf/onco-analytics-on-fhir/commit/18436de5e1518ee6ed151e58ae7bdf8fb701c2ea))
* **deps:** update docker.io/bitnami/kafka docker tag to v4 ([#238](https://github.com/bzkf/onco-analytics-on-fhir/issues/238)) ([29d915f](https://github.com/bzkf/onco-analytics-on-fhir/commit/29d915f0ec54eefe75b94b928b6a3bff7c48ab26))
* **deps:** update docker.io/bitnami/postgresql:17.5.0 docker digest to 42a8200 ([#280](https://github.com/bzkf/onco-analytics-on-fhir/issues/280)) ([7a8ec9a](https://github.com/bzkf/onco-analytics-on-fhir/commit/7a8ec9a27a2a4828f98fb6eecbffc8455fdd8c4e))
* **deps:** update github-actions ([#281](https://github.com/bzkf/onco-analytics-on-fhir/issues/281)) ([0619429](https://github.com/bzkf/onco-analytics-on-fhir/commit/0619429cf18372f751fe92739f8b384761e301ee))
* migrate away from bitnami images ([#285](https://github.com/bzkf/onco-analytics-on-fhir/issues/285)) ([6fc727d](https://github.com/bzkf/onco-analytics-on-fhir/commit/6fc727db13267483e9f06b16f1b49794151f5fbe))

## [2.7.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.7.1...v2.7.2) (2025-07-16)


### Miscellaneous Chores

* **deps:** bumped Kafka connect ([#276](https://github.com/bzkf/onco-analytics-on-fhir/issues/276)) ([bcaf6f3](https://github.com/bzkf/onco-analytics-on-fhir/commit/bcaf6f3171f69b58f958ad5b6e8599a5c624bb02))

## [2.7.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.7.0...v2.7.1) (2025-07-14)


### Miscellaneous Chores

* **deps:** update github-actions ([#267](https://github.com/bzkf/onco-analytics-on-fhir/issues/267)) ([001e6f0](https://github.com/bzkf/onco-analytics-on-fhir/commit/001e6f062bf5e65b662bb598453b05905e2c9b6b))
* maintenance to improve scorecard score ([#273](https://github.com/bzkf/onco-analytics-on-fhir/issues/273)) ([8ddcd0a](https://github.com/bzkf/onco-analytics-on-fhir/commit/8ddcd0a1b45e37c931240f1ead660c54d188179e))

## [2.7.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.6.2...v2.7.0) (2025-07-14)


### Features

* C adaptions and D preparations ([#269](https://github.com/bzkf/onco-analytics-on-fhir/issues/269)) ([88d5d86](https://github.com/bzkf/onco-analytics-on-fhir/commit/88d5d868ddc502726c60a457b40330822b1a0134))


### Bug Fixes

* change relative path to input/output folder ([#261](https://github.com/bzkf/onco-analytics-on-fhir/issues/261)) ([aecf2f8](https://github.com/bzkf/onco-analytics-on-fhir/commit/aecf2f87c20eb8d0718162660912ade054d9ad65))
* kafka kraft cluster-id environment var name ([#260](https://github.com/bzkf/onco-analytics-on-fhir/issues/260)) ([c76d216](https://github.com/bzkf/onco-analytics-on-fhir/commit/c76d216fe7a28e892b457279adb3e96006c111be))


### Documentation

* updated scorecard link and cleaned up ci based on scorecard complaints ([#259](https://github.com/bzkf/onco-analytics-on-fhir/issues/259)) ([76f0bb8](https://github.com/bzkf/onco-analytics-on-fhir/commit/76f0bb8e80a2c2370a21fc1124b4fa7d06d9ea39))


### Miscellaneous Chores

* Add paper citation to readme ([#264](https://github.com/bzkf/onco-analytics-on-fhir/issues/264)) ([1a06708](https://github.com/bzkf/onco-analytics-on-fhir/commit/1a067083fcef11461f78c17c82f7e2bd73eefe76))
* **deps:** update all digest updates ([#270](https://github.com/bzkf/onco-analytics-on-fhir/issues/270)) ([9e1b135](https://github.com/bzkf/onco-analytics-on-fhir/commit/9e1b1354819bddcb29dd8eed17d75f3c4aaef240))
* **deps:** update all non-major dependencies ([#162](https://github.com/bzkf/onco-analytics-on-fhir/issues/162)) ([7df77ee](https://github.com/bzkf/onco-analytics-on-fhir/commit/7df77ee7a4f7d9bd01ce628f1c70c2f20e13ef13))
* **deps:** update all non-major dependencies ([#266](https://github.com/bzkf/onco-analytics-on-fhir/issues/266)) ([605346d](https://github.com/bzkf/onco-analytics-on-fhir/commit/605346d3a90b81b7bb05d498c124635a0e37bd24))
* **deps:** update all non-major dependencies ([#271](https://github.com/bzkf/onco-analytics-on-fhir/issues/271)) ([1dfdd1b](https://github.com/bzkf/onco-analytics-on-fhir/commit/1dfdd1b24ffd8457e08f252c327b3912d11e6807))
* **deps:** update docker.io/bitnami/postgresql:17.5.0 docker digest to 85198aa ([#265](https://github.com/bzkf/onco-analytics-on-fhir/issues/265)) ([5e2052e](https://github.com/bzkf/onco-analytics-on-fhir/commit/5e2052e29ef2dbafaa22aaaf2a2658758131d862))
* **deps:** update docker.io/trinodb/trino docker tag to v476 ([#268](https://github.com/bzkf/onco-analytics-on-fhir/issues/268)) ([929d25a](https://github.com/bzkf/onco-analytics-on-fhir/commit/929d25a447383968fcf1b823b6ee14f78747d314))
* **deps:** updated obds to fhir ([#272](https://github.com/bzkf/onco-analytics-on-fhir/issues/272)) ([6756733](https://github.com/bzkf/onco-analytics-on-fhir/commit/6756733d145995b5f2058957a564c7d99287340c))


### CI/CD

* fix merge queue ([#263](https://github.com/bzkf/onco-analytics-on-fhir/issues/263)) ([4558ba5](https://github.com/bzkf/onco-analytics-on-fhir/commit/4558ba5f3e309d1fac1128b28c75cbe52eda91c3))

## [2.6.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.6.1...v2.6.2) (2025-06-04)


### Miscellaneous Chores

* **deps:** update ghcr.io/miracum/kafka-fhir-to-server docker tag to v3 ([#241](https://github.com/bzkf/onco-analytics-on-fhir/issues/241)) ([eaf7b8d](https://github.com/bzkf/onco-analytics-on-fhir/commit/eaf7b8d06f2e8ea8a1f248f81056301ed99b3f99))

## [2.6.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.6.0...v2.6.1) (2025-06-04)


### Bug Fixes

* made checkpoint dir configurable ([#255](https://github.com/bzkf/onco-analytics-on-fhir/issues/255)) ([70e2d5a](https://github.com/bzkf/onco-analytics-on-fhir/commit/70e2d5ab1a11856cef2d172073e79a12806b52aa))


### Miscellaneous Chores

* **deps:** update ghcr.io/samply/blaze docker tag to v1 ([#253](https://github.com/bzkf/onco-analytics-on-fhir/issues/253)) ([cc379d7](https://github.com/bzkf/onco-analytics-on-fhir/commit/cc379d762c06b7684dd66aaf35c22c581a4d3b64))
* **deps:** update github-actions ([#252](https://github.com/bzkf/onco-analytics-on-fhir/issues/252)) ([04a321f](https://github.com/bzkf/onco-analytics-on-fhir/commit/04a321f5fe7552558b359c95eca0f617fc9cbd33))

## [2.6.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.5.2...v2.6.0) (2025-06-03)


### Features

* added fhir-to-delta ([#246](https://github.com/bzkf/onco-analytics-on-fhir/issues/246)) ([8581d3d](https://github.com/bzkf/onco-analytics-on-fhir/commit/8581d3dc0e9cc20c61f945a1b67a9003f5b067b0))


### Bug Fixes

* optimize extract a ([#245](https://github.com/bzkf/onco-analytics-on-fhir/issues/245)) ([ad4b269](https://github.com/bzkf/onco-analytics-on-fhir/commit/ad4b26963e2c97837a8d0c861017d21451b022cd))
* rm hard-coded spark settings ([#243](https://github.com/bzkf/onco-analytics-on-fhir/issues/243)) ([6ab5fcc](https://github.com/bzkf/onco-analytics-on-fhir/commit/6ab5fcc76575fb34f52aebc69d7e60734600cf23))
* tag name ([#254](https://github.com/bzkf/onco-analytics-on-fhir/issues/254)) ([1edce98](https://github.com/bzkf/onco-analytics-on-fhir/commit/1edce98d24f8b30048e92c910d96df5439704606))


### Miscellaneous Chores

* **deps:** update actions/create-github-app-token action to v2 ([#251](https://github.com/bzkf/onco-analytics-on-fhir/issues/251)) ([5081970](https://github.com/bzkf/onco-analytics-on-fhir/commit/508197068d53d979f09aa434ed34f74accdb4448))
* **deps:** update all digest updates ([#248](https://github.com/bzkf/onco-analytics-on-fhir/issues/248)) ([a488eea](https://github.com/bzkf/onco-analytics-on-fhir/commit/a488eeaa18391c4a4543583cdf4dbc4ab5e56268))
* **deps:** update docker.io/bitnami/minio docker tag to v2025 ([#239](https://github.com/bzkf/onco-analytics-on-fhir/issues/239)) ([73a4c6b](https://github.com/bzkf/onco-analytics-on-fhir/commit/73a4c6b7a78b9482e434facd8a45d40067c06f54))
* **deps:** update docker.io/trinodb/trino docker tag to v475 ([#249](https://github.com/bzkf/onco-analytics-on-fhir/issues/249)) ([cda2f6a](https://github.com/bzkf/onco-analytics-on-fhir/commit/cda2f6a349af8d1a6520946147289b6f1adac909))
* **deps:** update github-actions ([#237](https://github.com/bzkf/onco-analytics-on-fhir/issues/237)) ([2369d1d](https://github.com/bzkf/onco-analytics-on-fhir/commit/2369d1d35dd10bd6d912529da81937f705a468f3))
* **deps:** update github-actions ([#250](https://github.com/bzkf/onco-analytics-on-fhir/issues/250)) ([abd8d67](https://github.com/bzkf/onco-analytics-on-fhir/commit/abd8d679127bc3b36f7fb655bf8d6deae138f3e2))


### CI/CD

* use releaser app instead of pat ([#247](https://github.com/bzkf/onco-analytics-on-fhir/issues/247)) ([11e41fb](https://github.com/bzkf/onco-analytics-on-fhir/commit/11e41fb5fafd0ba029432d7f498f78b2ea8c188c))

## [2.5.2](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.5.1...v2.5.2) (2025-03-17)


### Bug Fixes

* add option to install Spark packages and exit ([#235](https://github.com/bzkf/onco-analytics-on-fhir/issues/235)) ([660ce90](https://github.com/bzkf/onco-analytics-on-fhir/commit/660ce902a42ef1d3554da5c359bbfb6514e1c6dc))
* load image only on PRs and corrected dependency names ([#233](https://github.com/bzkf/onco-analytics-on-fhir/issues/233)) ([b3a5ff9](https://github.com/bzkf/onco-analytics-on-fhir/commit/b3a5ff94dc80a457f7ce273552b97fd64dd26f99))

## [2.5.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.5.0...v2.5.1) (2025-03-17)


### Bug Fixes

* set spark ivy dir back to default ([#231](https://github.com/bzkf/onco-analytics-on-fhir/issues/231)) ([0bca509](https://github.com/bzkf/onco-analytics-on-fhir/commit/0bca50935d97190ccb388af191ac0c05e477e4bb))

## [2.5.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.4.1...v2.5.0) (2025-03-17)


### Features

* added study Protocol A with C61 ([#226](https://github.com/bzkf/onco-analytics-on-fhir/issues/226)) ([571fee6](https://github.com/bzkf/onco-analytics-on-fhir/commit/571fee6cf1be91f4580b90d48653fb6f63a9db94))

## [2.4.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.4.0...v2.4.1) (2025-03-16)


### Bug Fixes

* release please token ([a6d8f00](https://github.com/bzkf/onco-analytics-on-fhir/commit/a6d8f00b364478b85f6cf59d7aeec0b45fa6013c))
* release-please config ([#227](https://github.com/bzkf/onco-analytics-on-fhir/issues/227)) ([5564c0a](https://github.com/bzkf/onco-analytics-on-fhir/commit/5564c0a0042a2932b497390c2c467da23d8b9311))


### Miscellaneous Chores

* **deps:** update dependency ipython to v9 ([#224](https://github.com/bzkf/onco-analytics-on-fhir/issues/224)) ([ac56581](https://github.com/bzkf/onco-analytics-on-fhir/commit/ac5658129d897d26407f9b15628661995fc3e2de))
* **deps:** update dependency numpy to v2 ([#217](https://github.com/bzkf/onco-analytics-on-fhir/issues/217)) ([ca276c4](https://github.com/bzkf/onco-analytics-on-fhir/commit/ca276c47186591665b3079d069038a82b56b4f78))
* **deps:** update dependency pytest to v8 ([#152](https://github.com/bzkf/onco-analytics-on-fhir/issues/152)) ([d974808](https://github.com/bzkf/onco-analytics-on-fhir/commit/d974808afa02478f8910651f0b81a3f2291a9062))
* **deps:** update dependency pytest-cov to v6 ([#211](https://github.com/bzkf/onco-analytics-on-fhir/issues/211)) ([93bc683](https://github.com/bzkf/onco-analytics-on-fhir/commit/93bc683f9fbe577c7a939ac35a7c16430a472d41))
* **deps:** update docker.io/bitnami/kafka:3.6.1 docker digest to 9f05290 ([#159](https://github.com/bzkf/onco-analytics-on-fhir/issues/159)) ([78d5036](https://github.com/bzkf/onco-analytics-on-fhir/commit/78d5036bbf3ec38634777e0edc0717c1a1faf3ef))

## [2.4.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.3.1...v2.4.0) (2025-03-16)


### Features

* added trino-pathling setup ([#209](https://github.com/bzkf/onco-analytics-on-fhir/issues/209)) ([b4833d9](https://github.com/bzkf/onco-analytics-on-fhir/commit/b4833d9fcc90a623b990204610e05ceeb93256ab))
* enable modul prostata mapping by default ([2dbf0d2](https://github.com/bzkf/onco-analytics-on-fhir/commit/2dbf0d21a44099532dbb1b063c1216384b8e26a2))
* Study protocol c data extraction for c2 + c3 ([#220](https://github.com/bzkf/onco-analytics-on-fhir/issues/220)) ([641a635](https://github.com/bzkf/onco-analytics-on-fhir/commit/641a635a827b9fdab09118de89bba083d6cf1913))

## [2.3.1](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.3.0...v2.3.1) (2024-10-08)


### Bug Fixes

* downgrade for python &lt; 3.11 compatibility ([#208](https://github.com/bzkf/onco-analytics-on-fhir/issues/208)) ([97073f6](https://github.com/bzkf/onco-analytics-on-fhir/commit/97073f67bb06277146ffc1e4fb3f1da8cba269d3))
* minor fixes to e2e runability ([#203](https://github.com/bzkf/onco-analytics-on-fhir/issues/203)) ([354c0b0](https://github.com/bzkf/onco-analytics-on-fhir/commit/354c0b062be01cfb32f2faf2042aa038de1f0ed0))


### Miscellaneous Chores

* **deps:** update github-actions ([#143](https://github.com/bzkf/onco-analytics-on-fhir/issues/143)) ([ad31a0e](https://github.com/bzkf/onco-analytics-on-fhir/commit/ad31a0e379f4760c6c78db371c6168cf861a4289))
* **deps:** update github-actions ([#205](https://github.com/bzkf/onco-analytics-on-fhir/issues/205)) ([6fc600e](https://github.com/bzkf/onco-analytics-on-fhir/commit/6fc600ebc469ffc6856bf81b0dc330e06792b549))
* remove black and white from entity plot ([#199](https://github.com/bzkf/onco-analytics-on-fhir/issues/199)) ([2a4e5a3](https://github.com/bzkf/onco-analytics-on-fhir/commit/2a4e5a343018d1af03e9ef65e40150f475fb2408))

## [2.3.0](https://github.com/bzkf/onco-analytics-on-fhir/compare/v2.2.2...v2.3.0) (2024-07-31)


### Features

* only use entries with ADT_GEKID version 2.x ([#186](https://github.com/bzkf/onco-analytics-on-fhir/issues/186)) ([09409df](https://github.com/bzkf/onco-analytics-on-fhir/commit/09409dfbff944264fd69663a19bbce9ff7e4d6ed))
* remove leading zeros from patient id ([#190](https://github.com/bzkf/onco-analytics-on-fhir/issues/190)) ([6e8c835](https://github.com/bzkf/onco-analytics-on-fhir/commit/6e8c835f8d6d088a0d5f8d6a2e543508b94d80f0))


### Bug Fixes

* calculate correct age on diagnosis on birthday ([#195](https://github.com/bzkf/onco-analytics-on-fhir/issues/195)) ([f632bff](https://github.com/bzkf/onco-analytics-on-fhir/commit/f632bffa19a9a17225195bfaf17f0bbb04649f79))


### Documentation

* extract diagnosis date from XML data ([#185](https://github.com/bzkf/onco-analytics-on-fhir/issues/185)) ([1480267](https://github.com/bzkf/onco-analytics-on-fhir/commit/14802672e68831dec03bab83a6e8f5e4508bec2c))
* zeros be gone -  add information on how to sanitize Patient_ID ([#189](https://github.com/bzkf/onco-analytics-on-fhir/issues/189)) ([bc71206](https://github.com/bzkf/onco-analytics-on-fhir/commit/bc71206983bea50459c7f678b0bd0bfaa35fca5e))


### Miscellaneous Chores

* readme cleanup ([#179](https://github.com/bzkf/onco-analytics-on-fhir/issues/179)) ([d6c1fea](https://github.com/bzkf/onco-analytics-on-fhir/commit/d6c1fea99aee0442635f818c4a7617644205a9e2))
* rename diz-in-a-box to onco-analytics-on-fhir ([#184](https://github.com/bzkf/onco-analytics-on-fhir/issues/184)) ([bab3d27](https://github.com/bzkf/onco-analytics-on-fhir/commit/bab3d2771b7f95f975f07084d2cc73e21b7f0458))

## [2.2.2](https://github.com/bzkf/diz-in-a-box/compare/v2.2.1...v2.2.2) (2024-05-07)


### Bug Fixes

* create output xml folder if not exists and update snapshots ([#176](https://github.com/bzkf/diz-in-a-box/issues/176)) ([23192fa](https://github.com/bzkf/diz-in-a-box/commit/23192facb5a3c42a1ac8043e8013e0b243cc8bb0))

## [2.2.1](https://github.com/bzkf/diz-in-a-box/compare/v2.2.0...v2.2.1) (2024-05-06)


### Bug Fixes

* cryptoHash all references by default ([#174](https://github.com/bzkf/diz-in-a-box/issues/174)) ([12fccb8](https://github.com/bzkf/diz-in-a-box/commit/12fccb828b429a1c5b41490c613ed3364610b94d))
* Decompose refactoring ([#173](https://github.com/bzkf/diz-in-a-box/issues/173)) ([9e3aea1](https://github.com/bzkf/diz-in-a-box/commit/9e3aea112b37db4489f412a9ffb5ace72e2bac22))

## [2.2.0](https://github.com/bzkf/diz-in-a-box/compare/v2.1.5...v2.2.0) (2024-04-08)


### Features

* add column condition_date year for filtering in data shield ([#169](https://github.com/bzkf/diz-in-a-box/issues/169)) ([a3cc155](https://github.com/bzkf/diz-in-a-box/commit/a3cc15550736f884ec7db7b66316fd5d04c46d3e))

## [2.1.5](https://github.com/bzkf/diz-in-a-box/compare/v2.1.4...v2.1.5) (2024-03-27)


### Bug Fixes

* additional column for patid to keep pat identifier for joins, include new data_dictionary ([#165](https://github.com/bzkf/diz-in-a-box/issues/165)) ([49ec635](https://github.com/bzkf/diz-in-a-box/commit/49ec6351ca2017439858dfe4f31021848dedec0e))

## [2.1.4](https://github.com/bzkf/diz-in-a-box/compare/v2.1.3...v2.1.4) (2024-03-26)


### Bug Fixes

* do not use semicolon at the end of SQL query ([#157](https://github.com/bzkf/diz-in-a-box/issues/157)) ([b3805f3](https://github.com/bzkf/diz-in-a-box/commit/b3805f393e39bd8655653ad290cfee050b5f0b89))
* exchange pat identifier with actual id, handle empty condition_date ([#164](https://github.com/bzkf/diz-in-a-box/issues/164)) ([08c6273](https://github.com/bzkf/diz-in-a-box/commit/08c6273c49f67d3e820709c878fd1f95f3926f4d))


### Miscellaneous Chores

* **deps:** update all non-major dependencies ([#142](https://github.com/bzkf/diz-in-a-box/issues/142)) ([77e9e83](https://github.com/bzkf/diz-in-a-box/commit/77e9e83d2a8d4a591db3baf04ba4c3b74fcdf2d2))
* **deps:** update all non-major dependencies ([#147](https://github.com/bzkf/diz-in-a-box/issues/147)) ([833a09e](https://github.com/bzkf/diz-in-a-box/commit/833a09e568ce07d9776bf5dff02cc42fae9670e7))
* **deps:** update all non-major dependencies ([#149](https://github.com/bzkf/diz-in-a-box/issues/149)) ([9242de3](https://github.com/bzkf/diz-in-a-box/commit/9242de3b0bde58d30fc112bedf82ced1d2337248))
* **deps:** update all non-major dependencies ([#153](https://github.com/bzkf/diz-in-a-box/issues/153)) ([03c1f4b](https://github.com/bzkf/diz-in-a-box/commit/03c1f4bb9839e181b86c2b7712f4f0b806f73697))
* **deps:** update docker.io/bitnami/kafka:3.6.0 docker digest to cff659c ([#133](https://github.com/bzkf/diz-in-a-box/issues/133)) ([35016c0](https://github.com/bzkf/diz-in-a-box/commit/35016c06fa52746aa38abdab0fde74e484fd0edd))
* **deps:** update docker.io/bitnami/kafka:3.6.1 docker digest to 80dfb40 ([#151](https://github.com/bzkf/diz-in-a-box/issues/151)) ([7693f07](https://github.com/bzkf/diz-in-a-box/commit/7693f07e4e89c648f9bbcb7e0977f93b576d6591))
* **deps:** update docker.io/bitnami/kafka:3.6.1 docker digest to b525405 ([#156](https://github.com/bzkf/diz-in-a-box/issues/156)) ([c96934d](https://github.com/bzkf/diz-in-a-box/commit/c96934dfee6ae02ae95a4c9af8647baf24bc6ab5))
* **deps:** update docker.io/library/postgres:15.5 docker digest to 15b7f8d ([#154](https://github.com/bzkf/diz-in-a-box/issues/154)) ([936b0b0](https://github.com/bzkf/diz-in-a-box/commit/936b0b0cdc0256e8dfc57b0c0dfd5d38413d83cc))
* **deps:** update docker.io/library/postgres:15.5 docker digest to 7415b9c ([#134](https://github.com/bzkf/diz-in-a-box/issues/134)) ([be76059](https://github.com/bzkf/diz-in-a-box/commit/be760591d6e608e5a2b1efbf637202b46ddd906a))
* **deps:** update docker.io/library/postgres:15.5 docker digest to 89d430f ([#139](https://github.com/bzkf/diz-in-a-box/issues/139)) ([92e7f35](https://github.com/bzkf/diz-in-a-box/commit/92e7f35faa732bc0305b9336d0ff983f3c2f5bfb))
* **deps:** update docker.io/library/postgres:16.1 docker digest to 09f23e0 ([#155](https://github.com/bzkf/diz-in-a-box/issues/155)) ([04d73fb](https://github.com/bzkf/diz-in-a-box/commit/04d73fb6a6fdbdeb4f4c1e9fa0580ef5442877e5))
* **deps:** update docker.io/library/postgres:16.1 docker digest to 49c276f ([#140](https://github.com/bzkf/diz-in-a-box/issues/140)) ([f9ea488](https://github.com/bzkf/diz-in-a-box/commit/f9ea488c9f82ce3968ba909196300698ee6e51a1))
* **deps:** update docker.io/obiba/opal:4.6 docker digest to 50abaa4 ([#141](https://github.com/bzkf/diz-in-a-box/issues/141)) ([db11236](https://github.com/bzkf/diz-in-a-box/commit/db1123648da2cd928c5e9b7637d4b35f2308a88d))
* expose obds-to-fhir env vars ([#148](https://github.com/bzkf/diz-in-a-box/issues/148)) ([4f40596](https://github.com/bzkf/diz-in-a-box/commit/4f40596ee92823efa2358d907151b55e4b49d583))


### CI/CD

* updated standard schedule to scan both build imges ([#138](https://github.com/bzkf/diz-in-a-box/issues/138)) ([8c5f067](https://github.com/bzkf/diz-in-a-box/commit/8c5f067d9285faa1b809c038b0c98eafdf384748))

## [2.1.3](https://github.com/bzkf/diz-in-a-box/compare/v2.1.2...v2.1.3) (2024-01-04)


### Documentation

* create SECURITY.md ([ca09f85](https://github.com/bzkf/diz-in-a-box/commit/ca09f85fae789f7459a69a0b3856006a6288ff79))


### Miscellaneous Chores

* bumps obds-to-fhir image ([#136](https://github.com/bzkf/diz-in-a-box/issues/136)) ([73b03ce](https://github.com/bzkf/diz-in-a-box/commit/73b03ce71167c55b61959b84eed4ed5cf5e8ca14))
* **deps:** update docker.io/hapiproject/hapi docker tag to v6.10.1 ([#132](https://github.com/bzkf/diz-in-a-box/issues/132)) ([8cab8b8](https://github.com/bzkf/diz-in-a-box/commit/8cab8b8dec7a7e1361551f406c0bc9ac9940e4c6))
* **deps:** update docker.io/obiba/opal:4.6 docker digest to 79782ac ([#131](https://github.com/bzkf/diz-in-a-box/issues/131)) ([ad52b39](https://github.com/bzkf/diz-in-a-box/commit/ad52b39c4168d972b75629eb1567c8ff0e6dd272))
* remove image digest since it seems to interfere with docker save and docker load ([f6fdb59](https://github.com/bzkf/diz-in-a-box/commit/f6fdb5988f6eb3615e3f9b0845bf885f8b98c132))

## [2.1.2](https://github.com/bzkf/diz-in-a-box/compare/v2.1.1...v2.1.2) (2023-11-28)


### Miscellaneous Chores

* **deps:** update all non-major dependencies ([#94](https://github.com/bzkf/diz-in-a-box/issues/94)) ([3739ba2](https://github.com/bzkf/diz-in-a-box/commit/3739ba2b2a9e136220f220be43440c9dfad2991a))

## [2.1.1](https://github.com/bzkf/diz-in-a-box/compare/v2.1.0...v2.1.1) (2023-11-24)


### Bug Fixes

* update connector SQL query and related part in README.md ([#126](https://github.com/bzkf/diz-in-a-box/issues/126)) ([4332970](https://github.com/bzkf/diz-in-a-box/commit/4332970d278c274267871c7199f6f95f93f64c76))


### Miscellaneous Chores

* **deps:** updated pseudonymizer to v2.21.3 ([#128](https://github.com/bzkf/diz-in-a-box/issues/128)) ([41dbbc2](https://github.com/bzkf/diz-in-a-box/commit/41dbbc25d4c06ed14e7b4774334b8290892050c0))

## [2.1.0](https://github.com/bzkf/diz-in-a-box/compare/v2.0.0...v2.1.0) (2023-11-21)


### Features

* age and entity groupings for datashield ([#124](https://github.com/bzkf/diz-in-a-box/issues/124)) ([c03d2d3](https://github.com/bzkf/diz-in-a-box/commit/c03d2d318c18ad2e59003fe792e61d39751c0528))


### Miscellaneous Chores

* bumps obds-to-fhir ([#120](https://github.com/bzkf/diz-in-a-box/issues/120)) ([e3035dd](https://github.com/bzkf/diz-in-a-box/commit/e3035dd4b0104946970d50c57f6e901638ca2c01))
* **deps:** update github/codeql-action action to v2.22.6 ([#122](https://github.com/bzkf/diz-in-a-box/issues/122)) ([e1fef29](https://github.com/bzkf/diz-in-a-box/commit/e1fef29fb0d5b3a13387458fd7e480155d137a31))


### CI/CD

* use reusable miracum workflows for ci ([#123](https://github.com/bzkf/diz-in-a-box/issues/123)) ([ff86902](https://github.com/bzkf/diz-in-a-box/commit/ff869028c41ef5c2cb85b2fd2a52896b6de087d3))

## [2.0.0](https://github.com/bzkf/diz-in-a-box/compare/v1.6.2...v2.0.0) (2023-11-08)


### ⚠ BREAKING CHANGES

* affects (default) names of all created and used Kafka topics

### Features

* renamed `adt` to `obds` ([581311b](https://github.com/bzkf/diz-in-a-box/commit/581311b27644c6e41e09e5879fb2c82b153eea9a))
* renamed adt to obds - BREAKING CHANGE - renames all container images ([9300032](https://github.com/bzkf/diz-in-a-box/commit/9300032f28f92b24e4e6acc9fb31a3c50b8a1468))


### Miscellaneous Chores

* bumps obds-to-fhir ([7be7d17](https://github.com/bzkf/diz-in-a-box/commit/7be7d174037719742adf9ee47f4cad48adea0b50))
* bumps obds-to-fhir images ([a1a98ac](https://github.com/bzkf/diz-in-a-box/commit/a1a98accddc7f3d4a8470e6d0ba4e97d79350957))
* make megalinter black happy ([3c6946c](https://github.com/bzkf/diz-in-a-box/commit/3c6946ceace2065984d3f1329e09f6a0cbb2a6f8))
* markdownlint ([8a59ef7](https://github.com/bzkf/diz-in-a-box/commit/8a59ef73eba16518183ee18bb37da1a6da98fd9e))
* updates obds-to-fhir image registry ([#118](https://github.com/bzkf/diz-in-a-box/issues/118)) ([ed3398e](https://github.com/bzkf/diz-in-a-box/commit/ed3398ee37744e91c6de541b17490275df68bc6d))

## [1.6.2](https://github.com/bzkf/diz-in-a-box/compare/v1.6.1...v1.6.2) (2023-10-12)


### Miscellaneous Chores

* **deps:** downgraded helm to create release ([#113](https://github.com/bzkf/diz-in-a-box/issues/113)) ([657bd67](https://github.com/bzkf/diz-in-a-box/commit/657bd678d925d941de0867706b68b2f88751d574))

## [1.6.1](https://github.com/bzkf/diz-in-a-box/compare/v1.6.0...v1.6.1) (2023-10-12)


### Miscellaneous Chores

* **deps:** updated fhir pseudonymizer and gateway to latest ([#111](https://github.com/bzkf/diz-in-a-box/issues/111)) ([3925bcc](https://github.com/bzkf/diz-in-a-box/commit/3925bcccf3a556e15dbb04f9a835f44472476986))

## [1.6.0](https://github.com/bzkf/diz-in-a-box/compare/v1.5.11...v1.6.0) (2023-10-04)


### Features

* added a sample deployment for datashield/opal ([#105](https://github.com/bzkf/diz-in-a-box/issues/105)) ([d18fa12](https://github.com/bzkf/diz-in-a-box/commit/d18fa120a7cf2a68bca6ba25c0900ee2ab2f9087))
* updated adtfhir-to-opal to produce uicc mapping, grouped uicc, age at diagnosis ([#107](https://github.com/bzkf/diz-in-a-box/issues/107)) ([3d223e8](https://github.com/bzkf/diz-in-a-box/commit/3d223e81003a38e51d821a8eee5d8ac38ba4e558))


### Miscellaneous Chores

* added incomplete taskfile for demoing ([0764e7a](https://github.com/bzkf/diz-in-a-box/commit/0764e7af4c2ad56820aa21c4075ba2c0f711f4f7))
* **deps:** update actions/checkout action to v4 ([#106](https://github.com/bzkf/diz-in-a-box/issues/106)) ([09a8064](https://github.com/bzkf/diz-in-a-box/commit/09a806430b0c2d7b2163b6adf94433b3e94c276e))
* **deps:** update compose.onkoadt-to-fhir.yaml to use harbor image variant ([#109](https://github.com/bzkf/diz-in-a-box/issues/109)) ([9b546c0](https://github.com/bzkf/diz-in-a-box/commit/9b546c0ccf5fdb58626feacbfd291896ba82ea92))
* **deps:** update ghcr.io/miracum/kafka-fhir-to-server docker tag to v2 ([#96](https://github.com/bzkf/diz-in-a-box/issues/96)) ([032906b](https://github.com/bzkf/diz-in-a-box/commit/032906bf15e15bc7b095b969a3664a4c3c6c4e75))
* **deps:** update github-actions ([#31](https://github.com/bzkf/diz-in-a-box/issues/31)) ([51782af](https://github.com/bzkf/diz-in-a-box/commit/51782afc4b69d5a25ce2fb7a3053e9c35235a892))
* **deps:** update github-actions (major) ([#60](https://github.com/bzkf/diz-in-a-box/issues/60)) ([26c1666](https://github.com/bzkf/diz-in-a-box/commit/26c166642194aa11eeea5809e80c7e9830937f12))
* **deps:** update google-github-actions/release-please-action action to v3.7.12 ([#108](https://github.com/bzkf/diz-in-a-box/issues/108)) ([edeabf6](https://github.com/bzkf/diz-in-a-box/commit/edeabf65441aa70abd2a1e37ac9abc18f574d269))
* fixed KRaft config for newest Kafka ([#101](https://github.com/bzkf/diz-in-a-box/issues/101)) ([84df54e](https://github.com/bzkf/diz-in-a-box/commit/84df54e4d8b31256781d948fc6e71721d8d44c94))
* unpin strimzi Operator Image for easier updates ([f13faa8](https://github.com/bzkf/diz-in-a-box/commit/f13faa8bf20aa3d5a9ceebdbfa59cbb37ef8d572))
* updated FHIR Pseudonymizer to v2.20.0 ([#104](https://github.com/bzkf/diz-in-a-box/issues/104)) ([66897d4](https://github.com/bzkf/diz-in-a-box/commit/66897d40e910c7b7963c86e18d1c984ea3898a66))
* use a smaller spark base image ([#103](https://github.com/bzkf/diz-in-a-box/issues/103)) ([862e124](https://github.com/bzkf/diz-in-a-box/commit/862e12457c17a7ebd6e09015661b16b16a6db177))

## [1.5.11](https://github.com/bzkf/diz-in-a-box/compare/v1.5.10...v1.5.11) (2023-08-03)


### Miscellaneous Chores

* **deps:** update container-images ([#98](https://github.com/bzkf/diz-in-a-box/issues/98)) ([e2628f1](https://github.com/bzkf/diz-in-a-box/commit/e2628f143d25a05d762d97218659d04fc93eb74b))

## [1.5.10](https://github.com/bzkf/diz-in-a-box/compare/v1.5.9...v1.5.10) (2023-07-10)


### Bug Fixes

* set kafka cleanup policy to compact ([#92](https://github.com/bzkf/diz-in-a-box/issues/92)) ([531ff40](https://github.com/bzkf/diz-in-a-box/commit/531ff40d0cb8a56417806fb66d1055a9eadaca86))

## [1.5.9](https://github.com/bzkf/diz-in-a-box/compare/v1.5.8...v1.5.9) (2023-07-09)


### Bug Fixes

* restart policy and output volume ([16bd28d](https://github.com/bzkf/diz-in-a-box/commit/16bd28de1d2591f28314efd09913ab38c3fc8a0f))


### Miscellaneous Chores

* **deps:** update all non-major dependencies ([#89](https://github.com/bzkf/diz-in-a-box/issues/89)) ([648b6f5](https://github.com/bzkf/diz-in-a-box/commit/648b6f50dce4852079ec830466c672db04725190))
* **deps:** update ghcr.io/miracum/kafka-fhir-to-server docker tag to v1.2.7 ([#90](https://github.com/bzkf/diz-in-a-box/issues/90)) ([6d3a476](https://github.com/bzkf/diz-in-a-box/commit/6d3a47680343a8e7e985804f77fcaecabfc82ac8))

## [1.5.8](https://github.com/bzkf/diz-in-a-box/compare/v1.5.7...v1.5.8) (2023-07-06)


### Miscellaneous Chores

* **deps:** update all non-major dependencies ([#85](https://github.com/bzkf/diz-in-a-box/issues/85)) ([8c22423](https://github.com/bzkf/diz-in-a-box/commit/8c2242357ed54e940996e46d9c186a655f43a45a))
* **deps:** update docker.io/library/python:3.11.4-slim docker digest to 364ee1a ([#87](https://github.com/bzkf/diz-in-a-box/issues/87)) ([f9b6946](https://github.com/bzkf/diz-in-a-box/commit/f9b6946820cf628ef6f801687b4ebe8879c93ae1))
* **deps:** update kafka-connect-image to v1.1.0 ([af0a423](https://github.com/bzkf/diz-in-a-box/commit/af0a42392a9d0525f46671331af890b2e68b057d))


### CI/CD

* release-please extra file fix ([6f6e611](https://github.com/bzkf/diz-in-a-box/commit/6f6e611a52677204d2a76c656012b80d7d01979b))

## [1.5.7](https://github.com/bzkf/diz-in-a-box/compare/v1.5.6...v1.5.7) (2023-06-27)


### Miscellaneous Chores

* **deps:** update all non-major dependencies ([#81](https://github.com/bzkf/diz-in-a-box/issues/81)) ([1b56665](https://github.com/bzkf/diz-in-a-box/commit/1b56665e5e72ce86351c53c884891786401e0e46))
* **deps:** update container-images ([#82](https://github.com/bzkf/diz-in-a-box/issues/82)) ([16dc67c](https://github.com/bzkf/diz-in-a-box/commit/16dc67c1450ef45ce1364a954016915a19ab6a11))

## [1.5.6](https://github.com/bzkf/diz-in-a-box/compare/v1.5.5...v1.5.6) (2023-06-20)


### Bug Fixes

* depend only on build for releases ([1252348](https://github.com/bzkf/diz-in-a-box/commit/1252348a380bc76a27f5d44451ad82c629f63882))

## [1.5.5](https://github.com/bzkf/diz-in-a-box/compare/v1.5.4...v1.5.5) (2023-06-20)


### Bug Fixes

* re-structured compose files ([1f9f591](https://github.com/bzkf/diz-in-a-box/commit/1f9f591e39cb01a32a6f2f4a0e9fc865f3b522a9))


### CI/CD

* run tests only on PRs to keep the pipeline fast ([a84d656](https://github.com/bzkf/diz-in-a-box/commit/a84d656884d40e5633a5a1a2a544a749a35d31ea))

## [1.5.4](https://github.com/bzkf/diz-in-a-box/compare/v1.5.3...v1.5.4) (2023-06-20)


### Miscellaneous Chores

* **deps:** update all non-major dependencies ([#73](https://github.com/bzkf/diz-in-a-box/issues/73)) ([f070ed9](https://github.com/bzkf/diz-in-a-box/commit/f070ed9cc27bac3be5d8fa0745a9caec170b999a))
* **deps:** update ghcr.io/miracum/kafka-fhir-to-server docker tag to v1.2.6 ([#78](https://github.com/bzkf/diz-in-a-box/issues/78)) ([1a9c7bd](https://github.com/bzkf/diz-in-a-box/commit/1a9c7bda1123de276f1dab4cd9515aa7109f4ef2))

## [1.5.3](https://github.com/bzkf/diz-in-a-box/compare/v1.5.2...v1.5.3) (2023-06-13)


### Miscellaneous Chores

* **deps:** update container-images ([#71](https://github.com/bzkf/diz-in-a-box/issues/71)) ([b1a7f81](https://github.com/bzkf/diz-in-a-box/commit/b1a7f81c106470c26d43d2cdc27b7751aa5378b2))
* **deps:** update docker.io/library/python:3.11.4-slim docker digest to 0f0fca2 ([#75](https://github.com/bzkf/diz-in-a-box/issues/75)) ([30b086b](https://github.com/bzkf/diz-in-a-box/commit/30b086b37ea993652a4579293863c6de83d48247))

## [1.5.2](https://github.com/bzkf/diz-in-a-box/compare/v1.5.1...v1.5.2) (2023-06-07)


### Bug Fixes

* add missing payload ([#70](https://github.com/bzkf/diz-in-a-box/issues/70)) ([de0c7fd](https://github.com/bzkf/diz-in-a-box/commit/de0c7fd63310e86b2a89194292cc9311c1ce9fdb))

## [1.5.1](https://github.com/bzkf/diz-in-a-box/compare/v1.5.0...v1.5.1) (2023-06-05)


### CI/CD

* use custom cricketeer image and only build compose installer ([#67](https://github.com/bzkf/diz-in-a-box/issues/67)) ([cbe90d9](https://github.com/bzkf/diz-in-a-box/commit/cbe90d9cda282e70988f5f3c1dcaaa348194e51e))

## [1.5.0](https://github.com/bzkf/diz-in-a-box/compare/v1.4.2...v1.5.0) (2023-06-04)


### Features

* added input data preprocessor to decompose sammelmeldung xmls ([#38](https://github.com/bzkf/diz-in-a-box/issues/38)) ([ef3a73e](https://github.com/bzkf/diz-in-a-box/commit/ef3a73e8ec0296ced92d710efa5e13c5679ddeff))
* include decompose xml in compose installation ([#66](https://github.com/bzkf/diz-in-a-box/issues/66)) ([52c53b2](https://github.com/bzkf/diz-in-a-box/commit/52c53b2281d5c36c74964d5039bf312a7a905256))


### Miscellaneous Chores

* **deps:** update container-images ([#61](https://github.com/bzkf/diz-in-a-box/issues/61)) ([f125e2f](https://github.com/bzkf/diz-in-a-box/commit/f125e2fd594765fb497f8b25a394edda234af252))
* **deps:** update ghcr.io/miracum/kafka-fhir-to-server docker tag to v1.2.4 ([#63](https://github.com/bzkf/diz-in-a-box/issues/63)) ([81047f7](https://github.com/bzkf/diz-in-a-box/commit/81047f7996acfb9238d244414ef6bfbb6511b3b6))
* **deps:** update ghcr.io/miracum/kafka-fhir-to-server docker tag to v1.2.5 ([#64](https://github.com/bzkf/diz-in-a-box/issues/64)) ([1d34c23](https://github.com/bzkf/diz-in-a-box/commit/1d34c23b96875ce29d10c67526d5e1d05f2f820f))

## [1.4.2](https://github.com/bzkf/diz-in-a-box/compare/v1.4.1...v1.4.2) (2023-05-24)


### Bug Fixes

* use ghcr.io registry for onkoadt-to-fhir ([#58](https://github.com/bzkf/diz-in-a-box/issues/58)) ([a628a62](https://github.com/bzkf/diz-in-a-box/commit/a628a62cd294c64d3feb8407c0d9f56277ed8c63))

## [1.4.1](https://github.com/bzkf/diz-in-a-box/compare/v1.4.0...v1.4.1) (2023-05-23)


### Miscellaneous Chores

* **deps:** update all non-major dependencies ([#55](https://github.com/bzkf/diz-in-a-box/issues/55)) ([bb157b4](https://github.com/bzkf/diz-in-a-box/commit/bb157b4ce5937cd7944fb8651ef0579ebf836ab2))
* **deps:** update container-images ([#54](https://github.com/bzkf/diz-in-a-box/issues/54)) ([f0d70a4](https://github.com/bzkf/diz-in-a-box/commit/f0d70a419c13bf132cd57311be8213de6ff747e3))
* **deps:** update harbor.miracum.org/streams-ume/onkoadt-to-fhir docker tag to v1.10.4 ([#57](https://github.com/bzkf/diz-in-a-box/issues/57)) ([e4f4e0f](https://github.com/bzkf/diz-in-a-box/commit/e4f4e0f9919666b3dbd29b8edeef102cd78f1ca5))

## [1.4.0](https://github.com/bzkf/diz-in-a-box/compare/v1.3.1...v1.4.0) (2023-05-08)


### Features

* added onkostar db connector ([787b21e](https://github.com/bzkf/diz-in-a-box/commit/787b21ef6f7481d8797f50c61fe5d928501e96e5))


### Bug Fixes

* anonymization to work with multiple identifier coding types ([787b21e](https://github.com/bzkf/diz-in-a-box/commit/787b21ef6f7481d8797f50c61fe5d928501e96e5))
* don't pin compose digests ([#53](https://github.com/bzkf/diz-in-a-box/issues/53)) ([787b21e](https://github.com/bzkf/diz-in-a-box/commit/787b21ef6f7481d8797f50c61fe5d928501e96e5))
* un-pin compose images due to missing repo names when docker-saving ([787b21e](https://github.com/bzkf/diz-in-a-box/commit/787b21ef6f7481d8797f50c61fe5d928501e96e5))


### Miscellaneous Chores

* adds patient topic ([#51](https://github.com/bzkf/diz-in-a-box/issues/51)) ([c3c4328](https://github.com/bzkf/diz-in-a-box/commit/c3c43286ab1ffe47c1ca9ce30ce8bcbede0a0447))

## [1.3.1](https://github.com/bzkf/diz-in-a-box/compare/v1.3.0...v1.3.1) (2023-05-08)


### Bug Fixes

* split artifacts into multiple to deal with file sizes ([0edbcf2](https://github.com/bzkf/diz-in-a-box/commit/0edbcf29e17427f34b1e6e6e4b5f08dfd8e04952))

## [1.3.0](https://github.com/bzkf/diz-in-a-box/compare/v1.2.0...v1.3.0) (2023-05-07)


### Features

* added compose-based deployment and k3s image import script ([#47](https://github.com/bzkf/diz-in-a-box/issues/47)) ([1b69d27](https://github.com/bzkf/diz-in-a-box/commit/1b69d27f859b6e1606e5e2fe1c23ef55cb9ad990))


### Bug Fixes

* not iterating over all images to download the air-gapped images ([#45](https://github.com/bzkf/diz-in-a-box/issues/45)) ([35f46c1](https://github.com/bzkf/diz-in-a-box/commit/35f46c17543096c701e687cabb5f1799ee352bb5))
* use digests consistently ([#48](https://github.com/bzkf/diz-in-a-box/issues/48)) ([6ceee8d](https://github.com/bzkf/diz-in-a-box/commit/6ceee8d7bf950bdd03b572a99b875623777cc0a4))


### Miscellaneous Chores

* **deps:** update container-images ([#42](https://github.com/bzkf/diz-in-a-box/issues/42)) ([6a88ad6](https://github.com/bzkf/diz-in-a-box/commit/6a88ad6d472c8795db67617dd2708b5c55a6d5df))
* **deps:** update container-images ([#49](https://github.com/bzkf/diz-in-a-box/issues/49)) ([74c02fd](https://github.com/bzkf/diz-in-a-box/commit/74c02fdcf5cefe5daacb78ac06862241eef0a893))
* **deps:** update harbor.miracum.org/streams-ume/onkoadt-to-fhir docker tag to v1.10.0 ([#46](https://github.com/bzkf/diz-in-a-box/issues/46)) ([2fc9707](https://github.com/bzkf/diz-in-a-box/commit/2fc9707283ee015d6b94a672398b71416b4cbc52))
* **deps:** update harbor.miracum.org/streams-ume/onkoadt-to-fhir docker tag to v1.9.0 ([#43](https://github.com/bzkf/diz-in-a-box/issues/43)) ([dc1f1c8](https://github.com/bzkf/diz-in-a-box/commit/dc1f1c8822b3d3165eae910db3d631b9e9224a6f))

## [1.2.0](https://github.com/bzkf/diz-in-a-box/compare/v1.1.2...v1.2.0) (2023-05-04)


### Features

* added docker-compose based installation method ([#39](https://github.com/bzkf/diz-in-a-box/issues/39)) ([1227a45](https://github.com/bzkf/diz-in-a-box/commit/1227a453f6c297461ae6826a76f6353f4e520f2e))


### Miscellaneous Chores

* updated fhir gw to update pseudonymizer ([#41](https://github.com/bzkf/diz-in-a-box/issues/41)) ([c5c22d5](https://github.com/bzkf/diz-in-a-box/commit/c5c22d555f524c320361e3a55beff098bc54e82f))

## [1.1.2](https://github.com/bzkf/diz-in-a-box/compare/v1.1.1...v1.1.2) (2023-05-02)


### Bug Fixes

* default to partition count of 1 and gzip compression ([#35](https://github.com/bzkf/diz-in-a-box/issues/35)) ([4574d7a](https://github.com/bzkf/diz-in-a-box/commit/4574d7abae4051b8eb379525baf07edf6829ec7b))


### Miscellaneous Chores

* **deps:** update harbor.miracum.org/streams-ume/onkoadt-to-fhir docker tag to v1.8.1 ([#37](https://github.com/bzkf/diz-in-a-box/issues/37)) ([c9aa56b](https://github.com/bzkf/diz-in-a-box/commit/c9aa56be204750d6cffbf78d46311eae1cf98748))

## [1.1.1](https://github.com/bzkf/diz-in-a-box/compare/v1.1.0...v1.1.1) (2023-04-19)


### Bug Fixes

* added prerequisites chart to release-please extra-files ([bdf2146](https://github.com/bzkf/diz-in-a-box/commit/bdf2146c463d89effbf67c9acfd3944ba6a423e5))

## [1.1.0](https://github.com/bzkf/diz-in-a-box/compare/v1.0.0...v1.1.0) (2023-04-19)


### Features

* added air-gapped installer workflow ([#33](https://github.com/bzkf/diz-in-a-box/issues/33)) ([32aaaf2](https://github.com/bzkf/diz-in-a-box/commit/32aaaf26653f0b710ccc69397ac46983950f7e04))
* added kafka bridge deployment ([#29](https://github.com/bzkf/diz-in-a-box/issues/29)) ([6bb2feb](https://github.com/bzkf/diz-in-a-box/commit/6bb2feb2979e11735e5ec6149d9a6f49d47a073e))
* added support for deploying KafkaBridge ([6bb2feb](https://github.com/bzkf/diz-in-a-box/commit/6bb2feb2979e11735e5ec6149d9a6f49d47a073e))
* include fhir-gateway sub-chart and config to provide pseudonymization ([#16](https://github.com/bzkf/diz-in-a-box/issues/16)) ([8e9a503](https://github.com/bzkf/diz-in-a-box/commit/8e9a503514420929528e925286fd0158a6f04d8f))


### Documentation

* use OCI chart in README and update version via release please ([385708f](https://github.com/bzkf/diz-in-a-box/commit/385708fa08aa153173cddd5850b6dac9f4404893))


### CI/CD

* fix megalinter complaints and added scorecards workflow ([#10](https://github.com/bzkf/diz-in-a-box/issues/10)) ([1be905e](https://github.com/bzkf/diz-in-a-box/commit/1be905e1d02e04940cb00628fdcb6249af1ae133))
* fixed cosign ([#12](https://github.com/bzkf/diz-in-a-box/issues/12)) ([2774c4f](https://github.com/bzkf/diz-in-a-box/commit/2774c4fd81c3a1f80b5e91d690b523c295dae815))


### Miscellaneous Chores

* add renovate.json ([#4](https://github.com/bzkf/diz-in-a-box/issues/4)) ([410f49b](https://github.com/bzkf/diz-in-a-box/commit/410f49b67ac3542900c29e93785ff0d5134c25b1))
* **deps:** update actions/checkout action to v3.4.0 ([#9](https://github.com/bzkf/diz-in-a-box/issues/9)) ([0ab830d](https://github.com/bzkf/diz-in-a-box/commit/0ab830d9bc212e07595d3200ee95128e3bab7837))
* **deps:** update actions/checkout action to v3.5.0 ([#14](https://github.com/bzkf/diz-in-a-box/issues/14)) ([04d8413](https://github.com/bzkf/diz-in-a-box/commit/04d8413a55dc1e91c4d722acf50dc70f35e3b92e))
* **deps:** update actions/checkout action to v3.5.2 ([#27](https://github.com/bzkf/diz-in-a-box/issues/27)) ([86972d5](https://github.com/bzkf/diz-in-a-box/commit/86972d5ff7694d2ef5d87a2c128e846e4d361f50))
* **deps:** update github/codeql-action action to v2.2.7 ([#11](https://github.com/bzkf/diz-in-a-box/issues/11)) ([e920199](https://github.com/bzkf/diz-in-a-box/commit/e920199a6d2f41184b6e6046bbd548d14a646639))
* **deps:** update github/codeql-action action to v2.2.8 ([#13](https://github.com/bzkf/diz-in-a-box/issues/13)) ([319b2e8](https://github.com/bzkf/diz-in-a-box/commit/319b2e8d4f51714ad9d674809e9f7ac1dcd81e9c))
* **deps:** update github/codeql-action action to v2.2.9 ([#17](https://github.com/bzkf/diz-in-a-box/issues/17)) ([a11a505](https://github.com/bzkf/diz-in-a-box/commit/a11a505aee6fdab65567eaf2a7ddb727ed7497d5))
* **deps:** update google-github-actions/release-please-action action to v3.7.6 ([#19](https://github.com/bzkf/diz-in-a-box/issues/19)) ([673372e](https://github.com/bzkf/diz-in-a-box/commit/673372e1a4a4d9bd1f49fa9a7ed2f676ad36dacd))
* **deps:** update google-github-actions/release-please-action action to v3.7.7 ([#25](https://github.com/bzkf/diz-in-a-box/issues/25)) ([8bd5be7](https://github.com/bzkf/diz-in-a-box/commit/8bd5be70cd5fd55b8e878db19786d3df180cf59b))
* **deps:** update harbor.miracum.org/streams-ume/onkoadt-to-fhir docker tag to v1.7.0 ([#32](https://github.com/bzkf/diz-in-a-box/issues/32)) ([0722f52](https://github.com/bzkf/diz-in-a-box/commit/0722f52062779f484ffee8407c35e0a08db50240))
* **deps:** update helm release akhq to v0.24.0 ([#21](https://github.com/bzkf/diz-in-a-box/issues/21)) ([bf25c89](https://github.com/bzkf/diz-in-a-box/commit/bf25c893307619dc191079b4334f2d8854c0edff))
* **deps:** update helm release fhir-gateway to v6.0.5 ([#23](https://github.com/bzkf/diz-in-a-box/issues/23)) ([6885339](https://github.com/bzkf/diz-in-a-box/commit/688533936e3763c58f599c2ff90229f0350f70b9))
* **deps:** update helm release hapi-fhir-jpaserver to v0.11.1 ([#5](https://github.com/bzkf/diz-in-a-box/issues/5)) ([3c18bcc](https://github.com/bzkf/diz-in-a-box/commit/3c18bcc801597e418cd6f697c7dff454b93b0ff2))
* **deps:** update ossf/scorecard-action action to v2.1.3 ([#20](https://github.com/bzkf/diz-in-a-box/issues/20)) ([a8bac91](https://github.com/bzkf/diz-in-a-box/commit/a8bac913502cdb4c2e8c50845324ff80dc7255c1))
* **deps:** update oxsecurity/megalinter action to v6.20.1 ([#6](https://github.com/bzkf/diz-in-a-box/issues/6)) ([c3afbf4](https://github.com/bzkf/diz-in-a-box/commit/c3afbf4b2d7813808c50a855a6387074080db2cd))
* **deps:** update sigstore/cosign-installer action to v3.0.2 ([#24](https://github.com/bzkf/diz-in-a-box/issues/24)) ([d7f882b](https://github.com/bzkf/diz-in-a-box/commit/d7f882b7741c42c81cbf92069b0cd54b2734ec2c))
* moved prerequisites in dedicated prerequsites chart ([6bb2feb](https://github.com/bzkf/diz-in-a-box/commit/6bb2feb2979e11735e5ec6149d9a6f49d47a073e))
* **renovate:** group dependency updates ([6bb2feb](https://github.com/bzkf/diz-in-a-box/commit/6bb2feb2979e11735e5ec6149d9a6f49d47a073e))

## 1.0.0 (2023-03-09)


### Features

* first version of the diz-in-a-box package and test workflow ([#1](https://github.com/bzkf/diz-in-a-box/issues/1)) ([fd6d6bc](https://github.com/bzkf/diz-in-a-box/commit/fd6d6bcf8b66025b2c4d6c121ada02c174517204))


### Miscellaneous Chores

* added LICENSE file ([623a449](https://github.com/bzkf/diz-in-a-box/commit/623a449dfc39477c97951428f2ae4ede818a7890))
* added version.txt to trigger release please ([f68b7d8](https://github.com/bzkf/diz-in-a-box/commit/f68b7d8852398e8032546458723d13b3de3170a0))


### CI/CD

* downgrade cosign version ([ba3eba2](https://github.com/bzkf/diz-in-a-box/commit/ba3eba29935b8ad42bab03c8bcdcdab21ad21fca))
* set release please token ([dcd913e](https://github.com/bzkf/diz-in-a-box/commit/dcd913e33acc6e40956368fafdcac2c961838158))
