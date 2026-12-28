---
title: "Versioning"
description: "What a version number of slowquery-detective promises, what may change before 1.0, and which Pythons work."
section: reference
order: 7
---

## Before 1.0

- Before 1.0 a minor release may break the public API. Each break is listed under `Breaking` in the
  [changelog](../changelog.md). A patch release only fixes.
- The public API is every name in the [API reference](api.md), the settings, the routes and the two JSON Schemas.
- Pin `>=0.3,<0.4`.

## From 1.0

- A name that will go warns at runtime, with `warnings.deprecated`, for at least one minor release and three months. The
  changelog names it before it is removed.
- 1.0 waits until 0.3 has run for one full release cycle in real services.

## Python

Every CPython release that has not reached its end of life is supported. One that has is dropped within one release
cycle. Today that means 3.12, 3.13 and 3.14.

## Stored data

- A newer release upgrades the store when it starts. See [the store schema](store-schema.md).
- Fingerprint ids change only with a new scheme, and the changelog says so. See
  [fingerprints](../concepts/fingerprints.md).
