# [5.12.0](https://github.com/db-migrate/cockroachdb/compare/v5.11.0...v5.12.0) (2026-12-04)


### Features

* setTableOptions, row TTL on an existing table ([a1567ca](https://github.com/db-migrate/cockroachdb/commit/a1567cad3595f95c8f2083dc51a25249cb45dab0))



# [5.11.0](https://github.com/db-migrate/cockroachdb/compare/v5.10.0...v5.11.0) (2026-11-12)


### Features

* covering indexes, addIndex with { storing } ([c6592f2](https://github.com/db-migrate/cockroachdb/commit/c6592f268d1884d7e5cfd1c4ee3140e7b093eae2))



# [5.10.0](https://github.com/db-migrate/cockroachdb/compare/v5.9.0...v5.10.0) (2026-11-12)


### Features

* partial indexes, addIndex with { where } ([3c148fe](https://github.com/db-migrate/cockroachdb/commit/3c148fe3ba354e31d1007ad54d1eb52b474e8e5b))



# [5.9.0](https://github.com/db-migrate/cockroachdb/compare/v5.8.2...v5.9.0) (2026-10-09)


### Bug Fixes

* escape column comments ([24a2f9c](https://github.com/db-migrate/cockroachdb/commit/24a2f9cfcdacfdfec8494e05c9222ef1abf71732))


### Features

* insert objects and several rows, with db-migrate-pg 1.7.0 ([7104c4b](https://github.com/db-migrate/cockroachdb/commit/7104c4b2e666f83f09e4ed053ed975a9f2246bfc))



## [5.8.2](https://github.com/db-migrate/cockroachdb/compare/v5.8.1...v5.8.2) (2026-10-09)


### Bug Fixes

* call back once on a connection error ([9206e5e](https://github.com/db-migrate/cockroachdb/commit/9206e5ee2c6062f93b4b973d54faef99964aba7a))
* unsupported special default values failed calling this.super ([568c496](https://github.com/db-migrate/cockroachdb/commit/568c49601ff3734fa8910528f1e25fdffac15fb9))



## [5.8.1](https://github.com/db-migrate/cockroachdb/compare/v5.8.0...v5.8.1) (2026-10-08)


### Bug Fixes

* **enum:** revert dropEnum with its values ([67f32f3](https://github.com/db-migrate/cockroachdb/commit/67f32f3a06da6a6bcbcb17a764d5b955698ceed6))

  The reverse operation of dropEnum recreated the ENUM without values, failing
  with '"undefined" is not valid JSON' on rollback and down, and the ENUM stayed in
  the learned schema. Dropping an ENUM unknown to the schema now warns that it can
  not be reverted.



# [5.8.0](https://github.com/db-migrate/cockroachdb/compare/v5.7.6...v5.8.0) (2026-10-08)


### Features

* declare support for the migration lock ([0e01382](https://github.com/db-migrate/cockroachdb/commit/0e013822a5be7141adc989080bd2fa9de8ab8dcf))


### Upgrade notes

* Requires db-migrate-pg 1.6.0 and with it db-migrate-base 2.4.0, migration and seed
  records are now written with `run_on` set by the database clock instead of the
  clock of the migrating process. If that process ran in a different time zone than
  the database session, records written shortly after the upgrade can sort before
  the last records written before it. This window is as long as the time zone offset.



# [5.3.0](https://github.com/db-migrate/cockroachdb/compare/v5.2.2...v5.3.0) (2021-11-23)


### Features

* add onUpdate ([0799c26](https://github.com/db-migrate/cockroachdb/commit/0799c26e3171fa9298b42035c5b94235ae8f3480))



<a name="3.3.1"></a>
## [3.3.1](https://github.com/db-migrate/cockroachdb/compare/v3.3.0...v3.3.1) (2019-02-11)


### Bug Fixes

* **bug:** update pg to make translation of special keys available ([1d88cf5](https://github.com/db-migrate/cockroachdb/commit/1d88cf5))



<a name="3.3.0"></a>
# [3.3.0](https://github.com/db-migrate/cockroachdb/compare/v3.2.0...v3.3.0) (2019-02-11)


### Features

* **defaultValue:** add support for timestamps and add internal handling ([c9533e2](https://github.com/db-migrate/cockroachdb/commit/c9533e2))



<a name="3.2.0"></a>
# [3.2.0](https://github.com/db-migrate/cockroachdb/compare/v3.1.2...v3.2.0) (2018-07-25)


### Features

* add unique dropping ([c1e50c4](https://github.com/db-migrate/cockroachdb/commit/c1e50c4))



<a name="3.1.2"></a>
## [3.1.2](https://github.com/db-migrate/cockroachdb/compare/v3.1.1...v3.1.2) (2018-04-22)


### Bug Fixes

* **types:** fix regression due to upper casing ([ea63ee7](https://github.com/db-migrate/cockroachdb/commit/ea63ee7))



<a name="3.1.1"></a>
## [3.1.1](https://github.com/db-migrate/cockroachdb/compare/v3.1.0...v3.1.1) (2018-04-21)


### Bug Fixes

* **typo:** missed out for options ([fb740bb](https://github.com/db-migrate/cockroachdb/commit/fb740bb))



<a name="3.1.0"></a>
# [3.1.0](https://github.com/db-migrate/cockroachdb/compare/v3.0.0...v3.1.0) (2018-04-21)


### Features

* **index:** add support for inverted indexes ([637680a](https://github.com/db-migrate/cockroachdb/commit/637680a))



<a name="3.0.0"></a>
# [3.0.0](https://github.com/db-migrate/cockroachdb/compare/v2.0.2...v3.0.0) (2018-04-04)


### Features

* **crdb20:** added support for crdb2 ([ce29dca](https://github.com/db-migrate/cockroachdb/commit/ce29dca))



<a name="2.0.2"></a>
## [2.0.2](https://github.com/db-migrate/cockroachdb/compare/v2.0.1...v2.0.2) (2018-03-31)


### Bug Fixes

* **index:** fix wrong concatenation on advanced indexes ([362c859](https://github.com/db-migrate/cockroachdb/commit/362c859))



<a name="2.0.1"></a>
## [2.0.1](https://github.com/db-migrate/cockroachdb/compare/v2.0.0...v2.0.1) (2018-03-31)


### Bug Fixes

* **index:** fix missing quotes ([ad3ccd9](https://github.com/db-migrate/cockroachdb/commit/ad3ccd9))



<a name="2.0.0"></a>
# [2.0.0](https://github.com/db-migrate/cockroachdb/compare/v1.4.3...v2.0.0) (2018-03-31)


### Features

* **index:** add support for sorted indexes ([a2b1204](https://github.com/db-migrate/cockroachdb/commit/a2b1204))



<a name="1.4.3"></a>
## [1.4.3](https://github.com/db-migrate/cockroachdb/compare/v1.4.2...v1.4.3) (2018-02-19)


### Bug Fixes

* **index:** switch drop into right order ([0fd7d0e](https://github.com/db-migrate/cockroachdb/commit/0fd7d0e))



<a name="1.4.2"></a>
## [1.4.2](https://github.com/db-migrate/cockroachdb/compare/v1.4.1...v1.4.2) (2018-02-19)


### Bug Fixes

* **index:** make use of tableName when dropping index ([6278d6d](https://github.com/db-migrate/cockroachdb/commit/6278d6d))



<a name="1.4.1"></a>
## [1.4.1](https://github.com/db-migrate/cockroachdb/compare/v1.4.0...v1.4.1) (2018-02-14)


### Bug Fixes

* **type:** enforce lowercased data type ([717e476](https://github.com/db-migrate/cockroachdb/commit/717e476))



<a name="1.4.0"></a>
# [1.4.0](https://github.com/db-migrate/cockroachdb/compare/v1.3.9...v1.4.0) (2018-02-14)


### Features

* **uuid:** enable autoIncrement alias for uuid ([7024f1e](https://github.com/db-migrate/cockroachdb/commit/7024f1e))



<a name="1.3.9"></a>
## [1.3.9](https://github.com/db-migrate/cockroachdb/compare/v1.3.8...v1.3.9) (2018-02-12)


### Bug Fixes

* **connect:** early connect due to changes on PG ([d065d13](https://github.com/db-migrate/cockroachdb/commit/d065d13))



<a name="1.3.8"></a>
## [1.3.8](https://github.com/db-migrate/cockroachdb/compare/v1.3.7...v1.3.8) (2018-02-12)



<a name="1.3.8"></a>
## [1.3.8](https://github.com/db-migrate/cockroachdb/compare/v1.3.7...v1.3.8) (2018-02-12)



<a name="1.3.7"></a>
## [1.3.7](https://github.com/db-migrate/cockroachdb/compare/v1.3.6...v1.3.7) (2017-08-12)



<a name="1.3.6"></a>
## [1.3.6](https://github.com/db-migrate/cockroachdb/compare/v1.3.5...v1.3.6) (2017-08-12)



<a name="1.3.5"></a>
## [1.3.5](https://github.com/db-migrate/cockroachdb/compare/v1.3.4...v1.3.5) (2017-08-12)



<a name="1.3.4"></a>
## [1.3.4](https://github.com/db-migrate/cockroachdb/compare/v1.3.3...v1.3.4) (2017-08-12)



<a name="1.3.3"></a>
## [1.3.3](https://github.com/db-migrate/cockroachdb/compare/v1.3.2...v1.3.3) (2017-06-25)



<a name="1.3.2"></a>
## [1.3.2](https://github.com/db-migrate/cockroachdb/compare/v1.3.1...v1.3.2) (2017-06-25)



<a name="1.3.1"></a>
## [1.3.1](https://github.com/db-migrate/cockroachdb/compare/v1.3.0...v1.3.1) (2017-06-25)



<a name="1.3.0"></a>
# [1.3.0](https://github.com/db-migrate/cockroachdb/compare/v1.2.2...v1.3.0) (2017-06-25)



<a name="1.2.2"></a>
## [1.2.2](https://github.com/db-migrate/cockroachdb/compare/v1.2.1...v1.2.2) (2017-06-25)



<a name="1.2.1"></a>
## [1.2.1](https://github.com/db-migrate/cockroachdb/compare/v1.2.0...v1.2.1) (2017-06-25)



<a name="1.2.0"></a>
# [1.2.0](https://github.com/db-migrate/cockroachdb/compare/v1.1.0...v1.2.0) (2017-06-25)



<a name="1.1.0"></a>
# [1.1.0](https://github.com/db-migrate/cockroachdb/compare/v1.0.2...v1.1.0) (2017-06-25)



<a name="1.0.2"></a>
## [1.0.2](https://github.com/db-migrate/cockroachdb/compare/v1.0.1...v1.0.2) (2017-06-25)



<a name="1.0.1"></a>
## 1.0.1 (2017-06-25)



<a name="1.3.8"></a>
## [1.3.8](https://github.com/db-migrate/cockroachdb/compare/v1.3.7...v1.3.8) (2018-02-12)



<a name="1.3.7"></a>
## [1.3.7](https://github.com/db-migrate/cockroachdb/compare/v1.3.6...v1.3.7) (2017-08-12)



<a name="1.3.8"></a>
## [1.3.8](https://github.com/db-migrate/cockroachdb/compare/v1.3.7...v1.3.8) (2018-02-12)



<a name="1.3.7"></a>

## [1.3.7](https://github.com/db-migrate/cockroachdb/compare/v1.3.6...v1.3.7) (2017-08-12)

<a name="1.3.6"></a>

## [1.3.6](https://github.com/db-migrate/cockroachdb/compare/v1.3.5...v1.3.6) (2017-08-12)

<a name="1.3.5"></a>

## [1.3.5](https://github.com/db-migrate/cockroachdb/compare/v1.3.4...v1.3.5) (2017-08-12)

<a name="1.3.4"></a>

## [1.3.4](https://github.com/db-migrate/cockroachdb/compare/v1.3.3...v1.3.4) (2017-08-12)

<a name="1.3.3"></a>

## [1.3.3](https://github.com/db-migrate/cockroachdb/compare/v1.3.2...v1.3.3) (2017-06-25)

<a name="1.3.2"></a>

## [1.3.2](https://github.com/db-migrate/cockroachdb/compare/v1.3.1...v1.3.2) (2017-06-25)

<a name="1.3.1"></a>

## [1.3.1](https://github.com/db-migrate/cockroachdb/compare/v1.3.0...v1.3.1) (2017-06-25)

<a name="1.3.0"></a>

# [1.3.0](https://github.com/db-migrate/cockroachdb/compare/v1.2.2...v1.3.0) (2017-06-25)

<a name="1.2.2"></a>

## [1.2.2](https://github.com/db-migrate/cockroachdb/compare/v1.2.1...v1.2.2) (2017-06-25)

<a name="1.2.1"></a>

## [1.2.1](https://github.com/db-migrate/cockroachdb/compare/v1.2.0...v1.2.1) (2017-06-25)

<a name="1.2.0"></a>

# [1.2.0](https://github.com/db-migrate/cockroachdb/compare/v1.1.0...v1.2.0) (2017-06-25)

<a name="1.1.0"></a>

# [1.1.0](https://github.com/db-migrate/cockroachdb/compare/v1.0.2...v1.1.0) (2017-06-25)

<a name="1.0.2"></a>

## [1.0.2](https://github.com/db-migrate/cockroachdb/compare/v1.0.1...v1.0.2) (2017-06-25)

<a name="1.0.1"></a>

## 1.0.1 (2017-06-25)
