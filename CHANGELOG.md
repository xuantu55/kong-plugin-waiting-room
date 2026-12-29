# Changelog

All notable changes to the waiting-room plugin are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

- The log says what a call to Redis was waiting for when its time ran out. When
  the DNS does not answer, it now names the connection, not only a timeout.

## [2.0.0-rc.2] - 2026-12-29

- The worker that keeps a node in step with Redis no longer holds on to memory:
  it grew by about 1 MB for each queue in 6 minutes and then gave it back.

## [2.0.0-rc.1] - 2026-12-29

A new plugin under the same name. The configuration, the client API and the
keys in Redis have nothing in common with 1.0.0-rc.1, and nothing is migrated.
It lets people in at a rate; 1.0.0-rc.1 limited how many requests run at once,
which is now the task of
[kong-plugin-backend-guard](https://github.com/xuantu55/kong-plugin-backend-guard).

- A queue in front of an API: guests take a number, ask for their turn, and get
  a signed pass that the API route checks without Redis.
- One queue across all Kong nodes, through Redis (standalone, Sentinel or Redis
  Cluster).

## [1.0.0-rc.1] - 2026-12-16

The old design. Do not use it: when many people in a row take a place and
leave, the queue can stand still for minutes, until their places expire. It
gets no more fixes. Its files and its changelog are at the tag.

[2.0.0-rc.2]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.2
[2.0.0-rc.1]: https://github.com/xuantu55/kong-plugin-waiting-room/releases/tag/v2.0.0-rc.1
[1.0.0-rc.1]: https://github.com/xuantu55/kong-plugin-waiting-room/tree/v1.0.0-rc.1
